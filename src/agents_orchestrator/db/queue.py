"""SQL of the three queue tables: messages, commands and checks (D2, D4, D23, D24).

Every status change is a guarded UPDATE (`WHERE status = <expected>`) and reports whether it
won. Every time comparison and every timestamp write uses the database clock (`now()`, D23),
except delivered_at: the wrapper's own time of the ACK, or the start of the turn found.

Transactions: each function runs in `conn.transaction()`. On an idle connection that is its own
transaction, committed on return; inside a caller's open transaction it is a savepoint and the
caller controls the commit.
"""

from __future__ import annotations

import contextlib
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from agents_common import frames
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from agents_orchestrator.db.eligibility import (
    AUTH_FAILED,
    ELIGIBLE,
    HANDOVER_TRIGGER,
    NOT_STOPPING,
    NOTICE_PENDING,
)
from agents_orchestrator.db.pool import notify as pg_notify
from agents_orchestrator.db.status import Timestamp

COMMAND_KINDS = frozenset({"interrupt", "compact", "restart", "rebootstrap", "clear"})
COMMAND_FINAL = frozenset({"done", "failed", "cancelled"})
CHECK_FINAL = frozenset({"passed", "failed", "cancelled"})

# First key of the two-int advisory lock, so the per-session claim lock cannot collide with
# other advisory locks (the singleton lock) taken with a different namespace.
_CLAIM_LOCK_NAMESPACE = 0x6F726331  # "orc1"
_SCAN_BATCH = 100


class SessionBeingDeleted(Exception):
    """The session is being deleted and takes no more edits or messages."""


@dataclass(frozen=True)
class Claim:
    message_id: int
    session_id: uuid.UUID
    text: str
    attempts: int
    target_agent_id: uuid.UUID | None
    agent_id: uuid.UUID
    agent_url: str | None
    wrapper_session_id: str
    free_since: datetime
    dispatched_at: datetime
    previous_dispatched_at: datetime | None
    sender_slug: str | None
    lane: str = "regular"
    channel: str = "session"
    sender_agent_id: uuid.UUID | None = None
    attachments: tuple[StoredAttachment, ...] = ()  # filled by the dispatcher after the claim


@dataclass(frozen=True)
class Pick:
    agent_id: uuid.UUID
    url: str | None
    wrapper_session_id: str
    free_since: datetime
    last_dispatched_at: datetime | None


@dataclass(frozen=True)
class Verifying:
    message_id: int
    session_id: uuid.UUID
    text: str
    attempts: int
    error: str | None
    agent_id: uuid.UUID | None
    agent_url: str | None
    wrapper_session_id: str | None
    dispatched_at: datetime | None
    ambiguous_at: datetime
    age_seconds: float
    delivered_at: datetime | None


@dataclass(frozen=True)
class Command:
    id: int
    agent_id: uuid.UUID
    kind: str
    status: str
    created_at: datetime
    started_at: datetime
    session_id: uuid.UUID
    agent_url: str | None
    wrapper_session_id: str | None
    issued_by_session: uuid.UUID | None = None


@dataclass(frozen=True)
class Check:
    id: int
    session_id: uuid.UUID
    command: str
    status: str
    job_name: str | None
    created_at: datetime
    started_at: datetime


async def _one(conn: psycopg.AsyncConnection, query: str, params: Any = ()) -> dict | None:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchone()


async def _all(conn: psycopg.AsyncConnection, query: str, params: Any = ()) -> list[dict]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def _status(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> None:
    await pg_notify(conn, "status", {"session_id": str(session_id)})


async def _transition(
    conn: psycopg.AsyncConnection,
    query: str,
    params: dict[str, Any],
    clear_attachments: bool = False,
) -> dict | None:
    """Run one guarded UPDATE ... RETURNING session_id, NOTIFY status when it won.

    `clear_attachments` (message ends sent or cancelled) also drops the attachment bytes in
    the same transaction; the metadata rows stay for the views. Failed keeps them: Retry
    re-queues the message and the dispatcher re-reads them.
    """
    async with conn.transaction():
        row = await _one(conn, query, params)
        if row is not None:
            if clear_attachments:
                await conn.execute(
                    "UPDATE message_attachments SET data = NULL WHERE message_id = %s",
                    (params["id"],),
                )
            await _status(conn, row["session_id"])
        return row


async def _fail(conn: psycopg.AsyncConnection, query: str, params: dict[str, Any]) -> dict | None:
    """`_transition` for an update that may fail a message: a failed hive member message tells
    its sender in the same transaction."""
    async with conn.transaction():
        row = await _transition(conn, query, params)
        if row is not None and row.get("status", "failed") == "failed":
            await _tell_agent_failed(conn, params["id"])
        return row


# ---------------------------------------------------------------- messages: api side


@dataclass(frozen=True)
class StoredAttachment:
    name: str
    mime: str
    data: bytes


async def message_attachments(
    conn: psycopg.AsyncConnection, message_id: int
) -> list[StoredAttachment]:
    """The attachments of a message in the order they were sent.

    Rows whose bytes were cleared (message sent or cancelled) are skipped; a queued or
    retried message never has cleared bytes, so the dispatcher always gets them all.
    """
    rows = await _all(
        conn,
        "SELECT name, mime, data FROM message_attachments"
        " WHERE message_id = %s AND data IS NOT NULL ORDER BY position",
        (message_id,),
    )
    return [StoredAttachment(r["name"], r["mime"], bytes(r["data"])) for r in rows]


async def enqueue_message(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    text: str,
    target_agent_id: uuid.UUID | None = None,
    *,
    sender_session_id: uuid.UUID | None = None,
    sender_slug: str | None = None,
    hop: int = 0,
    lane: str = "regular",
    carries_start_prompt: bool = False,
    held: bool = False,
    notice: str | None = None,
    attachments: Sequence[StoredAttachment] = (),
    project_post_id: int | None = None,
    origin_service: str | None = None,
    channel: str = "session",
    sender_agent_id: uuid.UUID | None = None,
    notify: str | None = None,
    envelope_ref: str | None = None,
) -> int:
    """Queue a message; a session message carries its sender and hop (D8), an orchestrator
    notice its kind (`notice`, e.g. `inactivity_reminder`), a project room fan-out row its post
    (`project_post_id`).

    A `held` message is not deliverable until `release_note` clears its `not_before` (the hold
    is a day, so a note whose commands never finish still expires).

    `origin_service` is the service that posted the message (null for a user or an internal
    caller).

    `attachments` are stored in order in the same transaction as the message.

    `target_agent_id` is stored as given; this function does not clear it when a sender is set
    (a None target leaves the claim to route the message to the session's leader). Raises
    `SessionBeingDeleted` when the session exists but is no longer desired `active`.
    """
    async with conn.transaction():
        # Share-lock the session row: the idle discard holds it FOR UPDATE while it re-checks, so
        # a message either lands before that check (and cancels the discard) or is refused.
        locked = await _one(
            conn, "SELECT desired FROM sessions WHERE id = %s FOR SHARE", (session_id,)
        )
        if locked is not None and locked["desired"] != "active":
            raise SessionBeingDeleted(str(session_id))
        row = await _one(
            conn,
            "INSERT INTO messages (session_id, text, target_agent_id, sender_session_id,"
            " sender_slug, hop, lane, carries_start_prompt, not_before, notice, project_post_id,"
            " origin_service, channel, sender_agent_id, notify, envelope_ref)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s,"
            " CASE WHEN %s THEN now() + interval '1 day' END, %s, %s, %s, %s, %s, %s, %s)"
            " RETURNING id",
            (
                session_id,
                text,
                target_agent_id,
                sender_session_id,
                sender_slug,
                hop,
                lane,
                carries_start_prompt,
                held,
                notice,
                project_post_id,
                origin_service,
                channel,
                sender_agent_id,
                notify,
                envelope_ref,
            ),
        )
        assert row is not None
        for position, att in enumerate(attachments):
            await conn.execute(
                "INSERT INTO message_attachments (message_id, position, name, mime, size, data)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (row["id"], position, att.name, att.mime, len(att.data), att.data),
            )
        await pg_notify(conn, "message_queued", {"session_id": str(session_id)})
        await _status(conn, session_id)
        return row["id"]


async def _count(conn: psycopg.AsyncConnection, query: str, params: Any) -> int:
    row = await _one(conn, query, params)
    assert row is not None
    return row["n"]


async def _hop_of_turn(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, turn_id: str | None
) -> int | None:
    row = await _one(
        conn,
        "SELECT max(m.hop) AS hop FROM agents a JOIN messages m ON m.session_id = a.session_id"
        " WHERE a.id = %s AND m.turn_id = %s"
        " AND (m.channel = 'agent' OR m.sender_session_id IS NOT NULL)",
        (agent_id, turn_id),
    )
    return row["hop"] if row is not None else None


async def turn_hop_for(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, turn_id: str) -> int:
    """Hop of the session or hive member message that started or was typed into the given turn
    of the agent; 0 when that turn delivered no message with a sender."""
    return await _hop_of_turn(conn, agent_id, turn_id) or 0


async def turn_hop(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> int | None:
    """Hop of the session message the agent's current turn delivered, or None when the current
    turn (`agent_status.current_turn_id`) delivered no message with a sender (D10)."""
    row = await _one(
        conn, "SELECT current_turn_id FROM agent_status WHERE agent_id = %s", (agent_id,)
    )
    if row is None:
        return None
    return await _hop_of_turn(conn, agent_id, row["current_turn_id"])


async def count_sent_by(
    conn: psycopg.AsyncConnection, sender_session_id: uuid.UUID, seconds: float
) -> int:
    """Session messages of any status the sender session sent in the last `seconds`, room
    fan-out rows excluded (a post counts once, through `project_posts.count_posts_by`)."""
    return await _count(
        conn,
        "SELECT count(*) AS n FROM messages WHERE sender_session_id = %s"
        " AND channel = 'session' AND project_post_id IS NULL"
        " AND created_at > now() - make_interval(secs => %s::float8)",
        (sender_session_id, seconds),
    )


async def count_between(
    conn: psycopg.AsyncConnection, a: uuid.UUID, b: uuid.UUID, seconds: float
) -> int:
    """Session messages exchanged between sessions `a` and `b`, both directions, in the last
    `seconds`, room fan-out rows excluded."""
    return await _count(
        conn,
        "SELECT count(*) AS n FROM messages WHERE project_post_id IS NULL AND channel = 'session'"
        " AND ((sender_session_id = %(a)s AND session_id = %(b)s)"
        " OR (sender_session_id = %(b)s AND session_id = %(a)s))"
        " AND created_at > now() - make_interval(secs => %(secs)s::float8)",
        {"a": a, "b": b, "secs": seconds},
    )


async def count_queued_session_messages(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID
) -> int:
    """Queued messages with a sender waiting in the session."""
    return await _count(
        conn,
        "SELECT count(*) AS n FROM messages WHERE session_id = %s AND status = 'queued'"
        " AND sender_session_id IS NOT NULL AND channel = 'session'",
        (session_id,),
    )


async def count_agent_sent_by(
    conn: psycopg.AsyncConnection, sender_agent_id: uuid.UUID, seconds: float
) -> int:
    """Hive member messages of any status the sender agent sent in the last `seconds`."""
    return await _count(
        conn,
        "SELECT count(*) AS n FROM messages WHERE sender_agent_id = %s AND channel = 'agent'"
        " AND created_at > now() - make_interval(secs => %s::float8)",
        (sender_agent_id, seconds),
    )


async def count_queued_agent_messages(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, target_agent_id: uuid.UUID | None
) -> int:
    """Queued hive member messages waiting for `target_agent_id` (None: for the leader)."""
    return await _count(
        conn,
        "SELECT count(*) AS n FROM messages WHERE session_id = %s AND status = 'queued'"
        " AND channel = 'agent' AND target_agent_id IS NOT DISTINCT FROM %s",
        (session_id, target_agent_id),
    )


async def _tell_agent_failed(conn: psycopg.AsyncConnection, message_id: int) -> None:
    """A failed hive member message (`channel = 'agent'`) queues a failed notice to its sending
    agent, in the transaction of the failure. Notices are not agent rows, so they never notify;
    a gone sender or a closing session is told nothing."""
    row = await _one(
        conn,
        "SELECT m.id, m.session_id, m.error, m.envelope_ref, m.sender_agent_id,"
        " coalesce(t.pod_name, d.pod_name, c.slug) AS sender"
        " FROM messages m JOIN sessions c ON c.id = m.session_id"
        " JOIN agents s ON s.id = m.sender_agent_id AND s.gone_at IS NULL"
        " LEFT JOIN agents t ON t.id = m.target_agent_id"
        " LEFT JOIN agents d ON d.id = m.agent_id"
        " WHERE m.id = %s AND m.channel = 'agent' AND m.status = 'failed'",
        (message_id,),
    )
    if row is None:
        return
    text = frames.notice(
        row["sender"], row["envelope_ref"] or f"m{row['id']}", "failed", row["error"] or "failed"
    )
    with contextlib.suppress(SessionBeingDeleted):
        await enqueue_message(conn, row["session_id"], text, row["sender_agent_id"])


async def notify_idle(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, turn_id: str) -> int:
    """At the end of the agent's turn `turn_id`: an idle notice, on the idle lane, to the sender
    of every hive member message with `notify = 'idle'` the turn handled, once per message
    (`notified_at` guard). Returns the number of notices queued."""
    async with conn.transaction():
        rows = await _all(
            conn,
            "UPDATE messages m SET notified_at = now() FROM agents a"
            " WHERE a.id = m.agent_id AND m.agent_id = %s AND m.turn_id = %s"
            " AND m.channel = 'agent' AND m.notify = 'idle' AND m.status = 'sent'"
            " AND m.notified_at IS NULL AND m.sender_agent_id IS NOT NULL"
            " RETURNING m.id, m.session_id, m.sender_agent_id, m.envelope_ref, a.pod_name",
            (agent_id, turn_id),
        )
        told = 0
        for r in rows:
            text = frames.notice(r["pod_name"], r["envelope_ref"] or f"m{r['id']}", "idle")
            try:
                await enqueue_message(
                    conn, r["session_id"], text, r["sender_agent_id"], lane="idle"
                )
            except SessionBeingDeleted:
                continue
            told += 1
        return told


async def cancel_message(
    conn: psycopg.AsyncConnection, id: int, session_id: uuid.UUID | None = None
) -> bool:
    """Cancel a queued message; with `session_id` only when it belongs to that session (the
    guard is in the UPDATE, so a slug can never reach another session's message)."""
    row = await _transition(
        conn,
        "UPDATE messages SET status = 'cancelled' WHERE id = %(id)s AND status = 'queued'"
        " AND (%(session_id)s::uuid IS NULL OR session_id = %(session_id)s)"
        " RETURNING session_id",
        {"id": id, "session_id": session_id},
        clear_attachments=True,
    )
    return row is not None


async def _release_reservation(conn: psycopg.AsyncConnection, row: dict) -> None:
    """Clear the agent's reservation, only while it is still this message's."""
    if row.get("agent_id") is not None and row.get("dispatched_at") is not None:
        await conn.execute(
            "UPDATE agents SET last_dispatched_at = NULL WHERE id = %s AND last_dispatched_at = %s",
            (row["agent_id"], row["dispatched_at"]),
        )


# Back to queued: the re-send waits for an ACK of its own (an earlier attempt's delivered_at,
# and the turn its ACK named, never carry over).
_FRESH_ACK = "delivered_at = NULL, turn_id = NULL"


async def retry_message(conn: psycopg.AsyncConnection, id: int) -> bool:
    """The user's explicit Retry of a failed message (or the handoff watchdog's, for a failed
    handover notice): a fresh attempt budget."""
    async with conn.transaction():
        row = await _transition(
            conn,
            "UPDATE messages SET status = 'queued', attempts = 0, error = NULL,"
            " not_before = NULL, ambiguous_at = NULL, heartbeat_at = NULL,"
            f" {_FRESH_ACK}"
            " WHERE id = %(id)s AND status = 'failed'"
            " RETURNING session_id, agent_id, dispatched_at",
            {"id": id},
        )
        if row is None:
            return False
        await _release_reservation(conn, row)
        await pg_notify(conn, "message_queued", {"session_id": str(row["session_id"])})
        return True


# ---------------------------------------------------------------- messages: the claim

# A deleting session is excluded: its history is being exported and its pods torn down (D15),
# so a turn started now would miss the discard-hook export. Its messages stay queued. A session
# parked by the runaway guard (T-224) is held the same way until resume, its notice included.
_CANDIDATES = """
SELECT m.session_id, min(m.id) AS head
FROM messages m JOIN sessions c ON c.id = m.session_id
WHERE m.status = 'queued' AND c.desired = 'active' AND c.parked_at IS NULL
GROUP BY m.session_id
ORDER BY head
"""

# No lane waits for agent_free (D2): any ready agent of the session, an idle one first, then the
# least recently dispatched (round-robin). The wrapper takes the message mid-turn (`idle` at the
# next tool boundary) and answers 409 booting, dead, busy or dialog_open itself.
_PICK = f"""
SELECT a.id AS agent_id, a.url, a.wrapper_session_id, s.free_since, a.last_dispatched_at
FROM agents a JOIN agent_status s ON s.agent_id = a.id
WHERE a.session_id = %(session_id)s
  AND a.ready
  AND a.gone_at IS NULL
  AND a.wrapper_session_id IS NOT NULL
  AND {NOT_STOPPING}
  AND NOT {AUTH_FAILED}
  AND s.state IN ('idle', 'busy')
  AND (%(target)s::uuid IS NULL OR a.id = %(target)s::uuid)
ORDER BY (s.state = 'idle') DESC, coalesce(a.last_dispatched_at, '-infinity'::timestamptz),
         s.free_since ASC, a.id
LIMIT 1
FOR UPDATE OF a SKIP LOCKED
"""


async def _pick_agent(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    target_agent_id: uuid.UUID | None,
) -> Pick | None:
    """A ready agent of the session, an idle one first (longest free), locked."""
    row = await _one(conn, _PICK, {"session_id": session_id, "target": target_agent_id})
    return Pick(**row) if row is not None else None


async def _lock_queued(conn: psycopg.AsyncConnection, message_id: int) -> bool:
    row = await _one(
        conn,
        "SELECT id FROM messages WHERE id = %s AND status = 'queued' FOR UPDATE SKIP LOCKED",
        (message_id,),
    )
    return row is not None


async def _target_gone(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, target_agent_id: uuid.UUID
) -> bool:
    row = await _one(
        conn,
        "SELECT gone_at FROM agents WHERE id = %s AND session_id = %s",
        (target_agent_id, session_id),
    )
    return row is None or row["gone_at"] is not None


# Untargeted messages are held while a leader's handover is pending (its pod is leaving) and an
# agent that could take over exists: the pass's pick predicate (`ELIGIBLE`), so the hold never
# outlives a possible move; or while the new leader's handover notice is not queued yet
# (`NOTICE_PENDING`, bounded to 60 s). Outside the subquery `a` is the leader's agent, `l` its
# row and `c` the session (the trigger's aliases); inside it `a` is the candidate peer.
_HANDOVER_PENDING = f"""
SELECT ({HANDOVER_TRIGGER}
        AND EXISTS (SELECT 1 FROM agents a WHERE a.session_id = l.session_id AND {ELIGIBLE}
                    AND a.id <> l.agent_id))
       OR {NOTICE_PENDING} AS pending
FROM session_leaders l
JOIN agents a ON a.id = l.agent_id
JOIN sessions c ON c.id = l.session_id
WHERE l.session_id = %s
"""


async def _handover_pending(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> bool:
    row = await _one(conn, _HANDOVER_PENDING, (session_id,))
    return bool(row and row["pending"])


async def _claim_notice(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Claim | None:
    """The oldest queued handover notice of the session, ahead of its other messages."""
    row = await _one(
        conn,
        "SELECT id, target_agent_id, lane FROM messages"
        " WHERE session_id = %s AND status = 'queued' AND notice = 'handover'"
        " AND (not_before IS NULL OR not_before <= now()) ORDER BY id LIMIT 1",
        (session_id,),
    )
    if row is None or row["target_agent_id"] is None:
        return None
    if await _target_gone(conn, session_id, row["target_agent_id"]):
        return None  # the scan fails it as target_gone
    if not await _lock_queued(conn, row["id"]):
        return None
    pick = await _pick_agent(conn, session_id, row["target_agent_id"])
    return await _dispatch(conn, row["id"], pick) if pick is not None else None


# The agent's open handoff row (graceful handover, T-256), read at claim time: the dispatcher's
# handoff pass runs at most every few seconds, so the claim guards the rules it cannot wait for.
# `reset`: the agent's context was compacted or cleared since the row opened.
_HANDOFF_ROW = """
SELECT h.phase, h.return_message_id, h.discuss_since IS NULL AS solo,
    h.trigger = 'shutdown' AS shutdown,
    EXISTS (SELECT 1 FROM events e WHERE e.agent_id = h.agent_id
        AND e.type IN ('compacted', 'session_cleared') AND e.created_at >= h.created_at) AS reset
FROM agent_handoffs h
WHERE h.agent_id = %s
  AND h.phase IN ('pressuring', 'submitted', 'moving', 'handed', 'discussing', 'clearing',
                  'returning')
"""
# Removed kinds (the countdown's notice and request, T-423): never sent, cancelled at the claim.
_HANDOFF_REMOVED = ("handoff_notice", "handoff_request")
_HANDOFF_SOLO_HOLD = ("clearing", "returning")
# A shutdown row holds the agent's other messages on its next pod until its clear (and, solo,
# its return) ran: the fresh context reads nothing before them.
_HANDOFF_SHUTDOWN_HOLD = ("handed", "clearing", "returning")


async def _handoff_gate(
    conn: psycopg.AsyncConnection,
    rows: dict[uuid.UUID, dict | None],
    message_id: int,
    notice: str | None,
    agent_id: uuid.UUID,
    lane: str,
) -> str:
    """`send`, `hold` or `cancel` for a message about to go to `agent_id` (`rows` caches the
    agent's open handoff row for one scan).

    A `handoff_nudge` goes out only while its row is `pressuring` and the context was not reset
    since the row opened, so none ever reaches a compacted or cleared context or an agent that
    already submitted; otherwise it is cancelled, as is any `handoff_notice` or
    `handoff_request` (removed kinds). Messages flow while a row is `pressuring`, `submitted`,
    `moving` or `discussing`; only while a solo row is `clearing`/`returning`, or a shutdown row
    waits for its clear, every other message for the agent waits, so the clear and the return run
    with nothing in between.
    """
    if notice in _HANDOFF_REMOVED:
        return "cancel"
    if agent_id not in rows:
        rows[agent_id] = await _one(conn, _HANDOFF_ROW, (agent_id,))
    row = rows[agent_id]
    if notice == "handoff_nudge":
        if row is None or row["reset"] or row["phase"] != "pressuring":
            return "cancel"
        return "send"
    if row is None or message_id == row["return_message_id"]:
        return "send"
    if (row["solo"] and row["phase"] in _HANDOFF_SOLO_HOLD) or (
        row["shutdown"] and row["phase"] in _HANDOFF_SHUTDOWN_HOLD
    ):
        return "hold"
    return "send"


async def _start_prompt_gate(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> dict | None:
    """The session's live start prompt message (queued, dispatching or verifying), if any.

    While it exists nothing else of the session is claimed (T-63): the start prompt is turn 1.
    """
    return await _one(
        conn,
        "SELECT id, status FROM messages WHERE session_id = %s AND carries_start_prompt"
        " AND status IN ('queued', 'dispatching', 'verifying') ORDER BY id LIMIT 1",
        (session_id,),
    )


async def _claim_in_session(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Claim | None:  # noqa: C901, PLR0912, PLR0915
    """Claim the pending start prompt alone, else a queued handover notice, else scan the queued
    messages in id order.

    The caller holds the session lock.
    """
    gate = await _start_prompt_gate(conn, session_id)
    if gate is not None and gate["status"] != "queued":
        return None  # in flight: everything else waits until it is sent, failed or cancelled
    only = gate["id"] if gate is not None else None
    if only is None and (notice := await _claim_notice(conn, session_id)) is not None:
        return notice
    leader = await _one(
        conn, "SELECT agent_id FROM session_leaders WHERE session_id = %s", (session_id,)
    )
    leader_id = leader["agent_id"] if leader is not None else None
    # An untargeted head waits on the leader: later untargeted messages wait
    # too. A leader whose handover is pending and possible holds them from the start (D16): the
    # pass moves it first. `stalled` is the leaderless form: no free agent or a backoff head
    # holds the rest (FIFO, D4).
    pending = leader_id is not None and await _handover_pending(conn, session_id)
    held = pending
    stalled = False
    handoff_rows: dict[uuid.UUID, dict | None] = {}
    after = 0
    while True:
        rows = await _all(
            conn,
            "SELECT id, target_agent_id, lane, notice,"
            " (not_before IS NOT NULL AND not_before > now()) AS waiting"
            " FROM messages WHERE session_id = %s AND status = 'queued' AND id > %s"
            " AND (%s::bigint IS NULL OR id = %s) ORDER BY id LIMIT %s",
            (session_id, after, only, only, _SCAN_BATCH),
        )
        if not rows:
            return None
        for row in rows:
            after = row["id"]
            target = row["target_agent_id"]
            lane = row["lane"]
            if stalled:
                continue
            if target is None:
                if row["waiting"]:
                    continue  # a refused head retries alone, never stalls later ones
                if leader_id is None and held:
                    continue  # an earlier untargeted message waits on a handoff
                if leader_id is not None:
                    # Leader-only routing: an untargeted message is the leader's. A gone leader
                    # does not fail it; it waits for the leadership pass to elect a successor.
                    if held or await _target_gone(conn, session_id, leader_id):
                        held = True
                        continue
                    target = leader_id
            else:
                if row["waiting"]:
                    continue
                if await _target_gone(conn, session_id, target):
                    await _fail(
                        conn,
                        "UPDATE messages SET status = 'failed', error = 'target_gone'"
                        " WHERE id = %(id)s AND status = 'queued' RETURNING session_id",
                        {"id": row["id"]},
                    )
                    continue
            if target is not None:
                gate = await _handoff_gate(
                    conn, handoff_rows, row["id"], row["notice"], target, lane
                )
                if gate == "cancel":
                    await cancel_message(conn, row["id"])
                    continue
                if gate == "hold":
                    if row["target_agent_id"] is None:
                        held = True  # the leader's handoff holds the untargeted FIFO
                    continue
            if not await _lock_queued(conn, row["id"]):
                continue
            pick = await _pick_agent(conn, session_id, target)
            if pick is None:
                if row["target_agent_id"] is None:
                    if leader_id is None:
                        stalled = True  # no free agent in this session: leave it queued
                    else:
                        held = True  # the leader is busy: the untargeted FIFO holds
                    continue
                continue  # a busy or booting target does not block later messages (D23 d)
            if (
                target is None
                and await _handoff_gate(
                    conn, handoff_rows, row["id"], row["notice"], pick.agent_id, lane
                )
                != "send"
            ):
                held = True  # the picked (solo) agent is mid-handoff: untargeted wait
                continue
            return await _dispatch(conn, row["id"], pick)


async def _dispatch(conn: psycopg.AsyncConnection, message_id: int, pick: Pick) -> Claim:
    await conn.execute(
        "UPDATE agents SET last_dispatched_at = now() WHERE id = %s", (pick.agent_id,)
    )
    msg = await _one(
        conn,
        "UPDATE messages SET status = 'dispatching', agent_id = %s, dispatched_at = now(),"
        " heartbeat_at = now() WHERE id = %s AND status = 'queued'"
        " RETURNING id, session_id, text, attempts, target_agent_id, dispatched_at, sender_slug,"
        " lane, channel, sender_agent_id",
        (pick.agent_id, message_id),
    )
    assert msg is not None  # the row is locked and was queued
    await _status(conn, msg["session_id"])
    return Claim(
        message_id=msg["id"],
        session_id=msg["session_id"],
        text=msg["text"],
        attempts=msg["attempts"],
        target_agent_id=msg["target_agent_id"],
        agent_id=pick.agent_id,
        agent_url=pick.url,
        wrapper_session_id=pick.wrapper_session_id,
        free_since=pick.free_since,
        dispatched_at=msg["dispatched_at"],
        previous_dispatched_at=pick.last_dispatched_at,
        sender_slug=msg["sender_slug"],
        lane=msg["lane"],
        channel=msg["channel"],
        sender_agent_id=msg["sender_agent_id"],
    )


async def claim_and_pick(conn: psycopg.AsyncConnection) -> Claim | None:
    """Claim the next dispatchable message and reserve the agent free the longest for it.

    One transaction, one clock. Sessions are tried in the order of their oldest queued
    message, each under a transaction-level advisory lock that a concurrent dispatcher skips,
    so per-session FIFO holds with several dispatchers (D23 e). A session with no free agent is
    left queued and the next session is tried.
    """
    async with conn.transaction():
        for cand in await _all(conn, _CANDIDATES):
            lock = await _one(
                conn,
                "SELECT pg_try_advisory_xact_lock(%s, hashtext(%s::text)) AS got",
                (_CLAIM_LOCK_NAMESPACE, cand["session_id"]),
            )
            if not (lock and lock["got"]):
                continue
            claim = await _claim_in_session(conn, cand["session_id"])
            if claim is not None:
                return claim
    return None


async def release_agent(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    previous_dispatched_at: datetime | None,
    *,
    claimed_at: datetime | None = None,
) -> bool:
    """Undo the claim's reservation after an outcome where no turn was accepted (D23 a).

    With `claimed_at` (the claim's `dispatched_at`) the restore happens only while the
    reservation is still that claim's, so a late release never undoes a newer claim.
    """
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE agents SET last_dispatched_at = %s WHERE id = %s"
            " AND (%s::timestamptz IS NULL OR last_dispatched_at = %s::timestamptz)",
            (previous_dispatched_at, agent_id, claimed_at, claimed_at),
        )
        return cur.rowcount == 1


# ---------------------------------------------------------------- messages: outcomes


async def heartbeat_dispatching(conn: psycopg.AsyncConnection, id: int) -> bool:
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE messages SET heartbeat_at = now() WHERE id = %s AND status = 'dispatching'",
            (id,),
        )
        return cur.rowcount == 1


ORCH_MESSAGE_ID = re.compile(r"^orch-(\d+)$")


def orch_message_id(id: int) -> str:
    """The wrapper-side message id of message `id`: names its attachment dir and comes back in
    the wrapper's prompt_delivered (the delivery ACK)."""
    return f"orch-{id}"


def parse_orch_message_id(value: object) -> int | None:
    """The message id inside an `orch_message_id`, None for any other value."""
    match = ORCH_MESSAGE_ID.match(str(value))
    return int(match[1]) if match else None


async def mark_sent(
    conn: psycopg.AsyncConnection, id: int, turn_id: str, *, delivered: bool = False
) -> bool:
    """The wrapper accepted the message (202). `delivered` is true for a fresh turn typed into
    an idle claude; a text typed into a running turn (queued) waits for prompt_delivered."""
    row = await _transition(
        conn,
        # keep what the prompt_delivered event already set (it can be ingested before the 202
        # commits this update): its delivered_at, and the turn claude ran the text as
        "UPDATE messages SET status = 'sent', turn_id = COALESCE(turn_id, %(turn_id)s),"
        " error = NULL, delivered_at = CASE WHEN %(delivered)s THEN COALESCE(delivered_at, now())"
        " ELSE delivered_at END"
        " WHERE id = %(id)s AND status = 'dispatching' RETURNING session_id",
        {"id": id, "turn_id": turn_id, "delivered": delivered},
        clear_attachments=True,
    )
    return row is not None


async def mark_delivered(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    agent_id: uuid.UUID,
    message_id: int,
    at: Timestamp,
    *,
    turn_id: str | None = None,
    new_turn: bool = False,
) -> bool:
    """The wrapper's prompt_delivered: the prompt reached the model at `at`, in turn `turn_id`.

    The first ACK wins, and only an in-flight message of this session dispatched to this agent
    takes it (a late event of an earlier attempt on another agent or pod never does). A text
    claude ran as a turn of its own (`new_turn`) belongs to that turn; otherwise the turn the
    text was typed into fills a turn_id not known yet (a verifying send).
    """
    row = await _one(
        conn,
        "UPDATE messages SET delivered_at = %(at)s, turn_id = CASE WHEN %(new_turn)s"
        " THEN COALESCE(%(turn_id)s, turn_id) ELSE COALESCE(turn_id, %(turn_id)s) END"
        " WHERE id = %(id)s AND session_id = %(session_id)s AND agent_id = %(agent_id)s"
        " AND delivered_at IS NULL AND status IN ('dispatching', 'verifying', 'sent')"
        " RETURNING id",
        {
            "at": at,
            "turn_id": turn_id,
            "new_turn": new_turn,
            "id": message_id,
            "session_id": session_id,
            "agent_id": agent_id,
        },
    )
    return row is not None


async def requeue(conn: psycopg.AsyncConnection, id: int, delay: float = 0.0) -> bool:
    """409 busy/booting/dialog_open: back to queued, no attempt counted.

    No lane is gated by agent_free, so the message waits a short fixed `delay` (no growth: the
    wrapper takes it as soon as it can) and cannot be re-claimed in a hot loop.
    """
    row = await _transition(
        conn,
        f"UPDATE messages SET status = 'queued', heartbeat_at = NULL, {_FRESH_ACK},"
        " not_before = CASE WHEN %(delay)s <= 0 THEN NULL ELSE now() +"
        " make_interval(secs => %(delay)s) END"
        " WHERE id = %(id)s AND status = 'dispatching' RETURNING session_id",
        {"id": id, "delay": delay},
    )
    return row is not None


async def fail_message(conn: psycopg.AsyncConnection, id: int, error: str) -> bool:
    """A permanent non-accept (rejected, config_error): failed at once, no retry (D24)."""
    row = await _fail(
        conn,
        "UPDATE messages SET status = 'failed', error = %(error)s"
        " WHERE id = %(id)s AND status = 'dispatching' RETURNING session_id",
        {"id": id, "error": error},
    )
    return row is not None


_COUNT_FAILURE = f"""
UPDATE messages SET
    attempts = attempts + 1,
    error = %(error)s,
    heartbeat_at = NULL,
    status = CASE WHEN attempts + 1 >= %(max_attempts)s THEN 'failed' ELSE 'queued' END,
    not_before = CASE WHEN attempts + 1 >= %(max_attempts)s THEN not_before
        ELSE now() + make_interval(secs => least(
            %(base)s::float8 * power(2::float8, attempts), %(cap)s::float8))
        END,
    {_FRESH_ACK}
WHERE id = %(id)s AND status = %(expected)s
RETURNING session_id, status, agent_id, dispatched_at
"""


async def _count_failure(
    conn: psycopg.AsyncConnection,
    id: int,
    expected: str,
    error: str,
    max_attempts: int,
    backoff_base: float,
    backoff_max: float,
) -> dict | None:
    # In SET, `attempts` is the old value, so 2^attempts is 2^(new attempts - 1).
    return await _fail(
        conn,
        _COUNT_FAILURE,
        {
            "id": id,
            "expected": expected,
            "error": error,
            "max_attempts": max_attempts,
            "base": backoff_base,
            "cap": backoff_max,
        },
    )


async def record_failure(
    conn: psycopg.AsyncConnection,
    id: int,
    error: str,
    max_attempts: int,
    backoff_base: float,
    backoff_max: float,
) -> str | None:
    """A definite non-accept: count an attempt, requeue with backoff or fail at max.

    Returns the new status, or None when the message was no longer dispatching.
    """
    row = await _count_failure(
        conn, id, "dispatching", error, max_attempts, backoff_base, backoff_max
    )
    return row["status"] if row is not None else None


# ---------------------------------------------------------------- messages: ambiguous (D24)


async def mark_verifying(conn: psycopg.AsyncConnection, id: int, reason: str) -> bool:
    """An ambiguous send (or a lost dispatcher): the verifier decides; the agent stays reserved."""
    row = await _transition(
        conn,
        "UPDATE messages SET status = 'verifying', ambiguous_at = now(), error = %(reason)s"
        " WHERE id = %(id)s AND status = 'dispatching' RETURNING session_id",
        {"id": id, "reason": reason},
    )
    return row is not None


async def list_verifying(conn: psycopg.AsyncConnection, limit: int) -> list[Verifying]:
    rows = await _all(
        conn,
        "SELECT m.id AS message_id, m.session_id, m.text, m.attempts, m.error, m.agent_id,"
        " a.url AS agent_url, a.wrapper_session_id, m.dispatched_at, m.ambiguous_at,"
        " m.delivered_at, extract(epoch from now() - m.ambiguous_at)::float8 AS age_seconds"
        " FROM messages m LEFT JOIN agents a ON a.id = m.agent_id"
        " WHERE m.status = 'verifying' ORDER BY m.ambiguous_at, m.id LIMIT %s",
        (limit,),
    )
    return [Verifying(**r) for r in rows]


async def resolve_started(
    conn: psycopg.AsyncConnection, id: int, turn_id: str, started_at: Timestamp
) -> bool:
    """The verifier found the turn carrying the message: sent, delivered when that turn started
    (now() when the wrapper gave no start)."""
    row = await _transition(
        conn,
        "UPDATE messages SET status = 'sent', turn_id = %(turn_id)s, error = NULL,"
        " delivered_at = COALESCE(delivered_at, %(started_at)s::timestamptz, now())"
        " WHERE id = %(id)s AND status = 'verifying' RETURNING session_id",
        {"id": id, "turn_id": turn_id, "started_at": started_at},
        clear_attachments=True,
    )
    return row is not None


async def resolve_delivered(conn: psycopg.AsyncConnection, id: int) -> bool:
    """A verifying message the wrapper ACKed (prompt_delivered) reached the model: sent, with
    the turn its ACK named, never requeued for a second send."""
    row = await _transition(
        conn,
        "UPDATE messages SET status = 'sent', error = NULL"
        " WHERE id = %(id)s AND status = 'verifying' AND delivered_at IS NOT NULL"
        " RETURNING session_id",
        {"id": id},
        clear_attachments=True,
    )
    return row is not None


async def resolve_not_started(
    conn: psycopg.AsyncConnection,
    id: int,
    max_attempts: int,
    backoff_base: float,
    backoff_max: float,
) -> str | None:
    """A verified not-started send: count the attempt, requeue with backoff or fail at max.

    A message the wrapper ACKed meanwhile did reach the model: 'sent' instead. The reservation
    is cleared only while it is still this message's. Returns the new status, or None when the
    message was no longer verifying.
    """
    async with conn.transaction():
        if await resolve_delivered(conn, id):
            return "sent"
        row = await _count_failure(
            conn, id, "verifying", "ambiguous_not_started", max_attempts, backoff_base, backoff_max
        )
        if row is None:
            return None
        await _release_reservation(conn, row)
        return row["status"]


async def fail_ambiguous(conn: psycopg.AsyncConnection, id: int) -> bool:
    """No definite answer by the deadline: failed as ambiguous; only Retry re-sends it."""
    async with conn.transaction():
        row = await _fail(
            conn,
            "UPDATE messages SET status = 'failed', error = 'ambiguous'"
            " WHERE id = %(id)s AND status = 'verifying'"
            " RETURNING session_id, agent_id, dispatched_at",
            {"id": id},
        )
        if row is None:
            return False
        await _release_reservation(conn, row)
        return True


async def verify_stale_dispatching(conn: psycopg.AsyncConnection, older_than_seconds: float) -> int:
    """Hand stale dispatching rows to the verifier; never re-send them blindly (D24)."""
    async with conn.transaction():
        rows = await _all(
            conn,
            "UPDATE messages SET status = 'verifying', ambiguous_at = now(),"
            " error = 'dispatcher_lost'"
            " WHERE status = 'dispatching'"
            " AND coalesce(heartbeat_at, dispatched_at)"
            " < now() - make_interval(secs => %s::float8)"
            " RETURNING session_id",
            (older_than_seconds,),
        )
        for session_id in sorted({r["session_id"] for r in rows}):
            await _status(conn, session_id)
        return len(rows)


# ---------------------------------------------------------------- commands


async def enqueue_command(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    kind: str,
    *,
    issued_by_session: uuid.UUID | None = None,
    note_message_id: int | None = None,
) -> int:
    if kind not in COMMAND_KINDS:
        raise ValueError(f"unknown command kind {kind!r}")
    async with conn.transaction():
        row = await _one(
            conn,
            "INSERT INTO commands (agent_id, kind, issued_by_session, note_message_id)"
            " VALUES (%s, %s, %s, %s) RETURNING id",
            (agent_id, kind, issued_by_session, note_message_id),
        )
        assert row is not None
        return row["id"]


async def claim_command(conn: psycopg.AsyncConnection, kinds: Sequence[str]) -> Command | None:
    async with conn.transaction():
        row = await _one(
            conn,
            "WITH c AS ("
            " UPDATE commands SET status = 'running', started_at = now()"
            " WHERE id = (SELECT id FROM commands WHERE status = 'queued' AND kind = ANY(%s)"
            "  ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)"
            " AND status = 'queued'"
            " RETURNING id, agent_id, kind, status, created_at, started_at, issued_by_session)"
            " SELECT c.*, a.session_id, a.url AS agent_url, a.wrapper_session_id"
            " FROM c JOIN agents a ON a.id = c.agent_id",
            (list(kinds),),
        )
        return Command(**row) if row is not None else None


async def fail_running_commands(
    conn: psycopg.AsyncConnection, kinds: Sequence[str], result: Any
) -> int:
    """Fail every `running` command of these kinds (status-guarded). Only the single reconciler
    claims them, so at its start none is really in flight: each was cut short by a shutdown."""
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE commands SET status = 'failed', result = %s, finished_at = now()"
            " WHERE status = 'running' AND kind = ANY(%s)",
            (Jsonb(result), list(kinds)),
        )
        return cur.rowcount


async def complete_command(
    conn: psycopg.AsyncConnection, id: int, status: str, result: Any
) -> bool:
    if status not in COMMAND_FINAL:
        raise ValueError(f"not a final command status: {status!r}")
    async with conn.transaction():
        row = await _one(
            conn,
            "UPDATE commands SET status = %s, result = %s, finished_at = now()"
            " WHERE id = %s AND status = 'running' RETURNING id",
            (status, Jsonb(result) if result is not None else None, id),
        )
        return row is not None


async def cancel_queued_command(conn: psycopg.AsyncConnection, id: int) -> bool:
    """Cancel a command still `queued` (status-guarded: one already claimed runs on); True when
    it was cancelled."""
    cur = await conn.execute(
        "UPDATE commands SET status = 'cancelled', finished_at = now()"
        " WHERE id = %s AND status = 'queued'",
        (id,),
    )
    return cur.rowcount == 1


async def fail_unfinished_command(conn: psycopg.AsyncConnection, id: int, result: Any) -> bool:
    """Fail a command still `queued` or `running` (status-guarded), so it never runs after this
    and a late completion of a running one changes nothing; True when it changed."""
    cur = await conn.execute(
        "UPDATE commands SET status = 'failed', result = %s, finished_at = now()"
        " WHERE id = %s AND status IN ('queued', 'running')",
        (Jsonb(result), id),
    )
    return cur.rowcount == 1


async def release_ready_notes(conn: psycopg.AsyncConnection) -> None:
    """Release each held self-restart note whose restarted agents are all back up.

    A restart command is `done` when its pod is deleted, which is before the replacement
    exists, so completion releases nothing. A note is released once, for every restart command
    naming it, the command ended without replacing a pod (failed, cancelled), its agent is gone,
    or the agent is ready with a wrapper session created or resumed after the command finished
    (the old pod, still terminating, has neither).
    """
    rows = await _all(
        conn,
        "UPDATE messages m SET not_before = NULL"
        " WHERE m.status = 'queued' AND m.not_before > now()"
        " AND EXISTS (SELECT 1 FROM commands c WHERE c.note_message_id = m.id)"
        " AND NOT EXISTS (SELECT 1 FROM commands c JOIN agents a ON a.id = c.agent_id"
        "  WHERE c.note_message_id = m.id AND (c.status IN ('queued', 'running')"
        "   OR (c.status = 'done' AND a.gone_at IS NULL AND NOT (a.ready AND"
        "    (coalesce(a.wrapper_session_created_at > c.finished_at, false)"
        "     OR coalesce(a.wrapper_resumed_at > c.finished_at, false))))))"
        " RETURNING m.session_id",
        {},
    )
    for row in rows:
        await _status(conn, row["session_id"])
        await pg_notify(conn, "message_queued", {"session_id": str(row["session_id"])})


# ---------------------------------------------------------------- checks


async def enqueue_check(conn: psycopg.AsyncConnection, session_id: uuid.UUID, command: str) -> int:
    async with conn.transaction():
        row = await _one(
            conn,
            "INSERT INTO checks (session_id, command) VALUES (%s, %s) RETURNING id",
            (session_id, command),
        )
        assert row is not None
        await _status(conn, session_id)
        return row["id"]


async def claim_check(conn: psycopg.AsyncConnection) -> Check | None:
    async with conn.transaction():
        row = await _one(
            conn,
            "UPDATE checks SET status = 'running', started_at = now()"
            " WHERE id = (SELECT id FROM checks WHERE status = 'queued'"
            "  ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)"
            " AND status = 'queued'"
            " RETURNING id, session_id, command, status, job_name, created_at, started_at",
        )
        if row is None:
            return None
        await _status(conn, row["session_id"])
        return Check(**row)


async def list_running_checks(conn: psycopg.AsyncConnection) -> list[Check]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT id, session_id, command, status, job_name, created_at, started_at"
            " FROM checks WHERE status = 'running' ORDER BY id"
        )
        return [Check(**r) for r in await cur.fetchall()]


async def set_check_job(conn: psycopg.AsyncConnection, id: int, job_name: str) -> bool:
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE checks SET job_name = %s WHERE id = %s AND status = 'running'",
            (job_name, id),
        )
        return cur.rowcount == 1


async def complete_check(
    conn: psycopg.AsyncConnection,
    id: int,
    status: str,
    exit_code: int | None,
    log_tail: str | None,
) -> bool:
    if status not in CHECK_FINAL:
        raise ValueError(f"not a final check status: {status!r}")
    row = await _transition(
        conn,
        "UPDATE checks SET status = %(status)s, exit_code = %(exit_code)s,"
        " log_tail = %(log_tail)s, finished_at = now()"
        " WHERE id = %(id)s AND status = 'running' RETURNING session_id",
        {"id": id, "status": status, "exit_code": exit_code, "log_tail": log_tail},
    )
    return row is not None


async def cancel_checks(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> int:
    """Cancel a session's queued checks (a discard); running ones end with their Job."""
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE checks SET status = 'cancelled', finished_at = now()"
            " WHERE session_id = %s AND status = 'queued'",
            (session_id,),
        )
        if cur.rowcount:
            await _status(conn, session_id)
        return cur.rowcount
