"""Relay marks on session messages: the chat relay's notice rows, the recent-send lookup and the
unhandled inbound messages a closing session leaves unanswered.

Kept apart from `db/queue.py`; the queue transitions stay there.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from dataclasses import dataclass

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.db import queue

log = logging.getLogger(__name__)

NOTICE_SESSION_CLOSED = "session_closed"


@dataclass(frozen=True)
class RelayMark:
    send_id: str
    room_id: str


async def sent_to_within(
    conn: psycopg.AsyncConnection, *, sender: uuid.UUID, receiver: uuid.UUID, seconds: float
) -> bool:
    """True when `sender` sent `receiver` a message of any status in the last `seconds`."""
    if seconds <= 0:
        return False
    row = await queue._one(
        conn,
        "SELECT EXISTS (SELECT 1 FROM messages WHERE sender_session_id = %s AND session_id = %s"
        " AND channel = 'session'"
        " AND created_at > now() - make_interval(secs => %s::float8)) AS sent",
        (sender, receiver, seconds),
    )
    assert row is not None
    return bool(row["sent"])


async def enqueue_relay_notice(
    conn: psycopg.AsyncConnection,
    occupier_id: uuid.UUID,
    text: str,
    *,
    sender_session_id: uuid.UUID,
    sender_slug: str,
    hop: int,
    send_id: str,
    room_id: str,
) -> int:
    """Queue a session message to the occupier and mark it as a relay notice in one transaction.

    The NOTIFY lands at commit, so no claim sees an unmarked row. Raises
    `queue.SessionBeingDeleted` like `queue.enqueue_message`.
    """
    async with conn.transaction():
        message_id = await queue.enqueue_message(
            conn,
            occupier_id,
            text,
            sender_session_id=sender_session_id,
            sender_slug=sender_slug,
            hop=hop,
            lane="regular",
        )
        await conn.execute(
            "UPDATE messages SET chat_relay_send = %s, chat_relay_room = %s WHERE id = %s",
            (send_id, room_id, message_id),
        )
        return message_id


async def relay_mark(conn: psycopg.AsyncConnection, message_id: int) -> RelayMark | None:
    row = await queue._one(
        conn,
        "SELECT chat_relay_send, chat_relay_room FROM messages"
        " WHERE id = %s AND chat_relay_send IS NOT NULL",
        (message_id,),
    )
    if row is None:
        return None
    return RelayMark(row["chat_relay_send"], row["chat_relay_room"])


async def mark_handled(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, ids: Sequence[int]
) -> list[int]:
    """Mark incoming session messages of `session_id` as handled by its leader.

    Only an unhandled message that another session sent (not a notice) is marked; any other id
    is ignored. Returns the newly marked ids, ascending.
    """
    if not ids:
        return []
    async with conn.cursor() as cur:
        await cur.execute(
            "UPDATE messages SET handled_at = now() WHERE session_id = %s AND id = ANY(%s)"
            " AND sender_session_id IS NOT NULL AND channel = 'session' AND notice IS NULL"
            " AND handled_at IS NULL"
            " RETURNING id",
            (session_id, list(ids)),
        )
        return sorted(row[0] for row in await cur.fetchall())


@dataclass(frozen=True)
class Unhandled:
    id: int
    from_slug: str
    from_session: uuid.UUID


async def unhandled_inbound(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID
) -> list[Unhandled]:
    """The unhandled incoming session messages `session_id` received, oldest first: the self_close
    guard's set and the close notices' set, narrower than the leader state's list.

    Only messages that reached the agent (`sent`, or with a delivery ACK) count; one still queued,
    dispatching or failed was never seen. Project room fan-out rows are left out (a broadcast
    nobody is expected to answer), and so are messages whose sender session is gone or being
    discarded (a session send to it is refused, so its `handled` mark could never be sent) and
    messages a queued or sending session envelope of this session already marks `handled`.
    `from_slug` falls back to the sender's current slug when the row has none."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT m.id, coalesce(m.sender_slug, s.slug) AS from_slug, m.sender_session_id"
            " FROM messages m JOIN sessions s ON s.id = m.sender_session_id"
            " WHERE m.session_id = %(id)s AND m.channel = 'session' AND m.notice IS NULL"
            " AND m.handled_at IS NULL AND m.project_post_id IS NULL AND s.desired = 'active'"
            " AND (m.status = 'sent' OR (m.status <> 'cancelled' AND m.delivered_at IS NOT NULL))"
            " AND NOT EXISTS (SELECT 1 FROM envelope_outbox o WHERE o.session_id = %(id)s"
            " AND o.kind = 'session' AND o.status IN ('queued', 'sending')"
            " AND m.id = ANY(o.handled))"
            " ORDER BY m.id",
            {"id": session_id},
        )
        rows = await cur.fetchall()
    return [Unhandled(r["id"], r["from_slug"], r["sender_session_id"]) for r in rows]


async def not_inbound(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, ids: Sequence[int]
) -> list[int]:
    """The ids among `ids` that are not incoming session messages of `session_id`, ascending."""
    if not ids:
        return []
    async with conn.cursor() as cur:
        await cur.execute(
            "SELECT id FROM messages WHERE session_id = %s AND id = ANY(%s)"
            " AND sender_session_id IS NOT NULL AND channel = 'session' AND notice IS NULL",
            (session_id, list(ids)),
        )
        own = {row[0] for row in await cur.fetchall()}
    return sorted(set(ids) - own)


# The live superleader sessions (`spec.session_messaging`) besides `%s`. A superleader's scope is
# every project (`api/scope.scope_of`), so each covers any session or task.
_SUPERLEADERS = """
SELECT c.id FROM sessions c
WHERE c.desired = 'active' AND c.id <> ALL(%s)
  AND COALESCE((c.spec->>'session_messaging')::boolean, false)
  AND EXISTS (SELECT 1 FROM agents a WHERE a.session_id = c.id AND a.gone_at IS NULL)
ORDER BY c.id
"""


async def live_superleaders(
    conn: psycopg.AsyncConnection, *, exclude: Sequence[uuid.UUID | None] = ()
) -> list[uuid.UUID]:
    """The audience of every orchestrator notice to superleaders: live sessions with
    `session_messaging` and a live agent, except `exclude`."""
    async with conn.cursor() as cur:
        await cur.execute(_SUPERLEADERS, ([i for i in exclude if i is not None],))
        return [row[0] for row in await cur.fetchall()]


async def notify_superleaders(
    conn: psycopg.AsyncConnection,
    text: str,
    *,
    notice: str,
    exclude: Sequence[uuid.UUID | None] = (),
) -> None:
    """Queue `text` as a `notice` message into every live superleader but `exclude`; a failure
    for one (it is being deleted) is logged and never stops the others."""
    for target in await live_superleaders(conn, exclude=exclude):
        try:
            await queue.enqueue_message(conn, target, text, lane="regular", notice=notice)
        except Exception:
            log.warning("%s notice to superleader %s not queued", notice, target, exc_info=True)


async def notify_closed(conn: psycopg.AsyncConnection, requester: uuid.UUID, text: str) -> None:
    """Queue a `session_closed` notice to `requester`; a requester closing itself is skipped."""
    try:
        await queue.enqueue_message(
            conn, requester, text, lane="regular", notice=NOTICE_SESSION_CLOSED
        )
    except queue.SessionBeingDeleted:
        log.info("session_closed notice: requester %s is closing; not told", requester)


async def handled_senders(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, ids: Sequence[int]
) -> set[uuid.UUID]:
    """The active sender sessions of the messages `ids` received by `session_id`."""
    if not ids:
        return set()
    async with conn.cursor() as cur:
        await cur.execute(
            "SELECT DISTINCT m.sender_session_id FROM messages m"
            " JOIN sessions s ON s.id = m.sender_session_id"
            " WHERE m.session_id = %s AND m.id = ANY(%s) AND s.desired = 'active'",
            (session_id, list(ids)),
        )
        return {row[0] for row in await cur.fetchall()}


async def notify_unanswered(
    conn: psycopg.AsyncConnection, slug: str, pending: Sequence[Unhandled]
) -> None:
    """Decision 1027: one notice per sender session of the messages `slug` closed without
    answering."""
    by_sender: dict[uuid.UUID, list[int]] = {}
    for m in pending:
        by_sender.setdefault(m.from_session, []).append(m.id)
    for sender, ids in by_sender.items():
        listed = ", ".join(map(str, ids))
        try:
            await notify_closed(
                conn, sender, f"{slug} closed without answering your message(s) {listed}"
            )
        except Exception:
            log.exception("session_closed notice to %s about %s failed", sender, slug)
