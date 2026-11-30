"""Repository for `agent_status` and `turns`. The ingester is the only writer.

One clock (D23): `free_since` is always the database `now()` at the moment a transition into
idle is recorded, and it moves on no other write. Wrapper timestamps (`idle_since`,
`data.since`) are stored in `wrapper_idle_since` for display and never compared.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from agents_orchestrator.db.pool import notify

STATUS_CHANNEL = "status"
AGENT_FREE_CHANNEL = "agent_free"
STATES = ("unknown", "booting", "idle", "busy", "dead")
_CONTEXT_KEYS = ("used_tokens", "window_tokens", "used_percentage")
BOOTSTRAP_MESSAGE_MAX = 240  # the wrapper already redacts and caps at 200; this is the backstop
_BOOTSTRAP_KEYS = ("step", "status", "message", "started_at", "finished_at")

Timestamp = datetime | str | None

# turn origins that start a new task window (a delivered message); every other origin
# (agent, hook, ...) continues the running window
DELIVERED_ORIGINS = frozenset({"client", "initial", "peer"})
BILLABLE_KEYS = ("input_tokens", "output_tokens", "cache_creation_input_tokens")


@dataclass(frozen=True)
class StateChange:
    old: str | None
    new: str

    @property
    def changed(self) -> bool:
        return self.old != self.new

    @property
    def became_idle(self) -> bool:
        return self.new == "idle" and self.old != "idle"


def _check_state(state: str) -> None:
    if state not in STATES:
        raise ValueError(f"unknown agent state {state!r}")


def bootstrap_step(raw: Mapping[str, Any]) -> dict[str, Any] | None:
    """A wrapper bootstrap step object, reduced to its known keys with the message truncated.

    The wrapper redacts failure messages; they pass through here only truncated.
    """
    if not raw.get("step"):
        return None
    step = {k: raw.get(k) for k in _BOOTSTRAP_KEYS}
    message = step["message"]
    if isinstance(message, str) and len(message) > BOOTSTRAP_MESSAGE_MAX:
        step["message"] = message[: BOOTSTRAP_MESSAGE_MAX - 3] + "..."
    return step


def bootstrap_from_steps(
    steps: list[Mapping[str, Any]],
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """(latest step, first failed step) of a snapshot's `bootstrap.steps`."""
    reduced = [b for b in map(bootstrap_step, steps) if b is not None]
    failed = next((b for b in reduced if b["status"] == "failed"), None)
    return (reduced[-1] if reduced else None), failed


def _context_values(context: Mapping[str, Any] | None) -> tuple[Any, Any, Any]:
    if context is None:
        return (None, None, None)
    used, window, pct = (context.get(k) for k in _CONTEXT_KEYS)
    return (used, window, pct)


async def _lock_state(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> str | None:
    """The stored state, row-locked for this transaction; None when there is no row yet."""
    cur = await conn.execute(
        "SELECT state FROM agent_status WHERE agent_id=%s FOR UPDATE", (agent_id,)
    )
    row = await cur.fetchone()
    return None if row is None else row[0]


async def _ensure_row(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> str | None:
    old = await _lock_state(conn, agent_id)
    if old is None:
        await conn.execute(
            "INSERT INTO agent_status (agent_id) VALUES (%s) ON CONFLICT (agent_id) DO NOTHING",
            (agent_id,),
        )
        await _lock_state(conn, agent_id)
    return old


async def upsert_status(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    *,
    state: str,
    wrapper_idle_since: Timestamp,
    context: Mapping[str, Any] | None,
    current_turn_id: str | None,
    last_seq: int,
    waiting: tuple[str, Timestamp] | None = None,
    bootstrap: tuple[dict[str, Any] | None, dict[str, Any] | None] = (None, None),
    permission_mode: tuple[str | None, str | None] = (None, None),
    auth: tuple[str | None, str | None] = (None, None),
    outstanding_subagents: int = 0,
) -> StateChange:
    """Seed the row from a wrapper snapshot on attach.

    Every column comes from the snapshot (a null context clears the gauge; `waiting` is
    (reason, since) or None; `bootstrap` is (latest step, failed step);
    `permission_mode` and `auth` are (state, reason)) except free_since,
    which moves to now() only when the snapshot is idle and the stored state was not.
    A snapshot with no outstanding subagents empties `background_subagents` (a lost stop event
    cannot leave a stale entry); with some, the stored map is kept.
    """
    _check_state(state)
    old = await _ensure_row(conn, agent_id)
    change = StateChange(old, state)
    used, window, pct = _context_values(context)
    await conn.execute(
        "UPDATE agent_status SET state=%s,"
        " free_since = CASE WHEN %s THEN now() ELSE free_since END,"
        " wrapper_idle_since=%s::timestamptz, current_turn_id=%s,"
        " context_used_tokens=%s, context_window_tokens=%s, context_pct=%s,"
        " last_seq=%s, waiting_reason=%s, waiting_since=%s::timestamptz,"
        " bootstrap_step=%s, bootstrap_failure=%s,"
        " permission_mode_state=%s, permission_mode_reason=%s,"
        " auth_state=%s, auth_reason=%s,"
        " auth_failed_at = CASE WHEN %s::text IS NULL THEN NULL"
        " ELSE coalesce(auth_failed_at, now()) END,"
        " background_subagents = CASE WHEN %s THEN '{}'::jsonb ELSE background_subagents END,"
        " updated_at=now() WHERE agent_id=%s",
        (
            state,
            change.became_idle,
            wrapper_idle_since if state == "idle" else None,
            current_turn_id,
            used,
            window,
            pct,
            last_seq,
            waiting[0] if waiting else None,
            waiting[1] if waiting else None,
            _jsonb(bootstrap[0]),
            _jsonb(bootstrap[1]),
            permission_mode[0],
            permission_mode[1],
            auth[0],
            auth[1],
            auth[0],
            outstanding_subagents == 0,
            agent_id,
        ),
    )
    return change


def _jsonb(value: Mapping[str, Any] | None) -> Jsonb | None:
    return None if value is None else Jsonb(dict(value))


async def set_state(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    state: str,
    *,
    since: Timestamp = None,
) -> StateChange:
    """Record a session_state. A transition into idle sets free_since=now() and stores `since`
    as wrapper_idle_since; a repeated idle changes neither. Leaving idle clears
    wrapper_idle_since; idle and dead clear current_turn_id."""
    _check_state(state)
    old = await _ensure_row(conn, agent_id)
    change = StateChange(old, state)
    if state == "idle" and not change.became_idle:
        await conn.execute(
            "UPDATE agent_status SET current_turn_id=NULL, updated_at=now() WHERE agent_id=%s",
            (agent_id,),
        )
        return change
    await conn.execute(
        "UPDATE agent_status SET state=%s,"
        " free_since = CASE WHEN %s THEN now() ELSE free_since END,"
        " wrapper_idle_since=%s::timestamptz,"
        " current_turn_id = CASE WHEN %s THEN NULL ELSE current_turn_id END,"
        " waiting_reason = CASE WHEN %s THEN NULL ELSE waiting_reason END,"
        " waiting_since = CASE WHEN %s THEN NULL ELSE waiting_since END,"
        " updated_at=now() WHERE agent_id=%s",
        (
            state,
            change.became_idle,
            since if state == "idle" else None,
            state in ("idle", "dead"),
            state == "dead",
            state == "dead",
            agent_id,
        ),
    )
    return change


async def set_waiting(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, reason: str, since: Timestamp
) -> None:
    """The wrapper is waiting on a person (waiting_started). Does not touch `state`."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET waiting_reason=%s, waiting_since=COALESCE(%s::timestamptz, now()),"
        " updated_at=now() WHERE agent_id=%s",
        (reason, since, agent_id),
    )


async def set_permission_mode_unavailable(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, reason: str | None
) -> None:
    """The wrapper reported `permission_mode_unavailable`: the requested mode cannot be used."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET permission_mode_state='unavailable', permission_mode_reason=%s,"
        " updated_at=now() WHERE agent_id=%s",
        (reason, agent_id),
    )


async def set_auth_failed(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, reason: str | None
) -> None:
    """The wrapper reported `auth_failed`: claude shows a re-login screen. The first time stays."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET auth_state='failed', auth_reason=%s,"
        " auth_failed_at=coalesce(auth_failed_at, now()), updated_at=now() WHERE agent_id=%s",
        (reason, agent_id),
    )


async def any_auth_failed(conn: psycopg.AsyncConnection) -> bool:
    """Whether any live (not gone) agent reports a failed auth."""
    cur = await conn.execute(
        "SELECT EXISTS (SELECT 1 FROM agent_status s JOIN agents a ON a.id = s.agent_id"
        " WHERE a.gone_at IS NULL AND s.auth_state = 'failed')"
    )
    row = await cur.fetchone()
    return bool(row and row[0])


async def clear_waiting(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, reason: str | None
) -> bool:
    """waiting_ended: clear only when `reason` is the stored one (None clears any).

    A reason change is ended(old) then started(new), so a late end of an old reason must not
    clear the new one. Returns whether a row was cleared.
    """
    await _ensure_row(conn, agent_id)
    cur = await conn.execute(
        "UPDATE agent_status SET waiting_reason=NULL, waiting_since=NULL, updated_at=now()"
        " WHERE agent_id=%s AND waiting_reason IS NOT NULL"
        " AND (%s::text IS NULL OR waiting_reason=%s)",
        (agent_id, reason, reason),
    )
    return cur.rowcount > 0


async def apply_bootstrap_step(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, raw: Mapping[str, Any]
) -> None:
    """A bootstrap_step event: it is the latest step; a failed one is also kept as the failure,
    and the same step later succeeding clears that failure."""
    step = bootstrap_step(raw)
    if step is None:
        return
    await _ensure_row(conn, agent_id)
    cur = await conn.execute(
        "SELECT bootstrap_failure FROM agent_status WHERE agent_id=%s", (agent_id,)
    )
    failure = (await cur.fetchone())[0]
    if step["status"] == "failed":
        failure = step
    elif failure is not None and failure.get("step") == step["step"]:
        failure = None
    await conn.execute(
        "UPDATE agent_status SET bootstrap_step=%s, bootstrap_failure=%s, updated_at=now()"
        " WHERE agent_id=%s",
        (_jsonb(step), _jsonb(failure), agent_id),
    )


async def set_context(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, context: Mapping[str, Any] | None
) -> None:
    """Set the gauge columns from a wrapper context object; None (or null values) clears them."""
    await _ensure_row(conn, agent_id)
    used, window, pct = _context_values(context)
    await conn.execute(
        "UPDATE agent_status SET context_used_tokens=%s, context_window_tokens=%s,"
        " context_pct=%s, updated_at=now() WHERE agent_id=%s",
        (used, window, pct, agent_id),
    )


async def clear_background(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> bool:
    """Empty the background map (claude restarted: its subagents died with the process).
    True when something was cleared."""
    cur = await conn.execute(
        "UPDATE agent_status SET background_subagents = '{}'::jsonb, updated_at=now()"
        " WHERE agent_id=%s AND background_subagents <> '{}'::jsonb",
        (agent_id,),
    )
    return cur.rowcount > 0


# A map entry this young may belong to a subagent started after the inventory was read (its
# start event ingested before the prune), so it is kept. Both stamps are database time.
PRUNE_MARGIN_SECONDS = 60


async def prune_background(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    live_ids: list[str],
    read_at: datetime,
) -> bool:
    """Drop the background map's entries the wrapper no longer runs (`live_ids`: its in-flight
    inventory's subagent ids, the same hook agent ids the map is keyed by, read at `read_at`, the
    database clock like the map's ingest stamps),
    so a lost `subagent_stopped` or an abandoned subagent cannot hold the agent busy (decision
    1025). An entry started less than PRUNE_MARGIN_SECONDS before the read is kept: the
    inventory may predate it. True when something was dropped."""
    keep = (
        "k = ANY(%(live)s) OR v::timestamptz >= %(read_at)s::timestamptz"
        " - make_interval(secs => %(margin)s)"
    )
    cur = await conn.execute(
        "UPDATE agent_status SET background_subagents = coalesce((SELECT jsonb_object_agg(k, v)"
        f"  FROM jsonb_each_text(background_subagents) e(k, v) WHERE {keep}), '{{}}'::jsonb),"
        " updated_at=now() WHERE agent_id=%(agent)s AND EXISTS (SELECT 1"
        f"  FROM jsonb_each_text(background_subagents) e(k, v) WHERE NOT ({keep}))",
        {"live": live_ids, "agent": agent_id, "read_at": read_at, "margin": PRUNE_MARGIN_SECONDS},
    )
    return cur.rowcount > 0


async def set_background(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, subagent_id: str, *, running: bool
) -> None:
    """A background subagent started (`running`) or stopped. The map is id -> start time, the
    database clock at ingest (never the wrapper's event time, so the resync's age margin is
    judged on one clock); the eligibility fragment ignores entries older than
    BACKGROUND_STALE_SECONDS."""
    await _ensure_row(conn, agent_id)
    if not running:
        await conn.execute(
            "UPDATE agent_status SET background_subagents = background_subagents - %s::text,"
            " updated_at=now() WHERE agent_id=%s",
            (subagent_id, agent_id),
        )
        return
    await conn.execute(
        "UPDATE agent_status SET"
        " background_subagents ="
        " jsonb_set(background_subagents, ARRAY[%s::text], to_jsonb(now()::text)),"
        " updated_at=now() WHERE agent_id=%s",
        (subagent_id, agent_id),
    )


async def mark_activity(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, at: Timestamp) -> None:
    """Record tool or subagent activity reported at `at` (the event's wrapper time). The stamp
    only moves forward, so a late or replayed event never moves it back; the inactivity quiet
    clock reads it."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET activity_at=GREATEST(activity_at, %s::timestamptz),"
        " updated_at=now() WHERE agent_id=%s",
        (at, agent_id),
    )


async def set_compaction(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, at: Timestamp) -> None:
    """Record a compaction reported at `at` (the event's own wrapper time, never the ingest
    time). compaction_at only moves forward, so a late or replayed event keeps its old time."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET compaction_at=GREATEST(compaction_at, %s::timestamptz),"
        " updated_at=now() WHERE agent_id=%s",
        (at, agent_id),
    )


def peer_members(view: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The member list of a wrapper GET /v1/peers view; empty when the mesh is disabled."""
    if not view.get("enabled"):
        return []
    return [dict(m) for m in view.get("members") or []]


def peer_count(view: Mapping[str, Any]) -> int:
    return len(peer_members(view))


async def set_peers(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, view: Mapping[str, Any]
) -> int:
    """Store the peers view's member list (as returned) in agent_status.peers.

    `peers` is a JSON array, so the peer count is its length: len(members), and 0 when the
    view says enabled false. Returns that count.
    """
    await _ensure_row(conn, agent_id)
    members = peer_members(view)
    await conn.execute(
        "UPDATE agent_status SET peers=%s, updated_at=now() WHERE agent_id=%s",
        (Jsonb(members), agent_id),
    )
    return len(members)


async def set_current_turn(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, turn_id: str | None
) -> None:
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET current_turn_id=%s, updated_at=now() WHERE agent_id=%s",
        (turn_id, agent_id),
    )


async def clear_current_turn(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, turn_id: str
) -> None:
    """Clear current_turn_id only if it still names this turn."""
    await conn.execute(
        "UPDATE agent_status SET current_turn_id=NULL, updated_at=now()"
        " WHERE agent_id=%s AND current_turn_id=%s",
        (agent_id, turn_id),
    )


async def set_last_seq(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, seq: int) -> None:
    await conn.execute(
        "UPDATE agent_status SET last_seq=GREATEST(COALESCE(last_seq, 0), %s), updated_at=now()"
        " WHERE agent_id=%s",
        (seq, agent_id),
    )


async def set_stopping(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> None:
    """The wrapper started its shutdown routine (`shutdown_started`): `stopping_since` takes the
    database clock (a later attach compares it with `agents.wrapper_resumed_at`). Each SIGTERM
    sets it anew. The claim takes nothing for a stopping agent."""
    await _ensure_row(conn, agent_id)
    await conn.execute(
        "UPDATE agent_status SET stopping_since=now(), updated_at=now() WHERE agent_id=%s",
        (agent_id,),
    )


async def clear_stopping(conn: psycopg.AsyncConnection, agent_id: uuid.UUID) -> bool:
    """The agent's stream attached to its next pod; True when a mark was cleared."""
    cur = await conn.execute(
        "UPDATE agent_status SET stopping_since=NULL, updated_at=now()"
        " WHERE agent_id=%s AND stopping_since IS NOT NULL",
        (agent_id,),
    )
    return cur.rowcount == 1


async def stopping_over(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    resumed_at: datetime | None,
    grace_seconds: int,
) -> bool:
    """The agent is marked stopping but its pod cannot be the one that set the mark: a resume
    was recorded after it (`resumed_at`, the database clock), or it is older than the pod grace
    (Kubernetes has killed that pod by then)."""
    cur = await conn.execute(
        "SELECT stopping_since < %s::timestamptz"
        " OR stopping_since <= now() - make_interval(secs => %s)"
        " FROM agent_status WHERE agent_id=%s AND stopping_since IS NOT NULL",
        (resumed_at, grace_seconds, agent_id),
    )
    row = await cur.fetchone()
    return bool(row and row[0])


async def upsert_turn(
    conn: psycopg.AsyncConnection,
    agent_id: uuid.UUID,
    turn_id: str,
    *,
    origin: str | None = None,
    started_at: Timestamp = None,
    completed_at: Timestamp = None,
    status: str | None = None,
    final_text: str | None = None,
    usage: Mapping[str, Any] | None = None,
) -> None:
    """Insert or merge a turn row; a None argument keeps what is stored.

    started_at is written once, by the first event seen for the turn (normally turn_started).
    """
    await conn.execute(
        "INSERT INTO turns (turn_id, agent_id, origin, started_at, completed_at, status,"
        " final_text, usage)"
        " VALUES (%s,%s,%s,COALESCE(%s::timestamptz, now()),%s::timestamptz,%s,%s,%s)"
        " ON CONFLICT (turn_id) DO UPDATE SET"
        " origin=COALESCE(EXCLUDED.origin, turns.origin),"
        " completed_at=COALESCE(EXCLUDED.completed_at, turns.completed_at),"
        " status=COALESCE(EXCLUDED.status, turns.status),"
        " final_text=COALESCE(EXCLUDED.final_text, turns.final_text),"
        " usage=COALESCE(EXCLUDED.usage, turns.usage)",
        (
            turn_id,
            agent_id,
            origin,
            started_at,
            completed_at,
            status,
            final_text,
            Jsonb(dict(usage)) if usage is not None else None,
        ),
    )


async def notify_status(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    await notify(conn, STATUS_CHANNEL, {"session_id": str(session_id), "agent_id": str(agent_id)})


async def notify_agent_free(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    await notify(
        conn, AGENT_FREE_CHANNEL, {"session_id": str(session_id), "agent_id": str(agent_id)}
    )


def billable_tokens(data: Mapping[str, Any]) -> int:
    """Input, output and cache-creation tokens of a usage event; cache reads never count and a
    non-int or negative value counts 0."""
    total = 0
    for key in BILLABLE_KEYS:
        value = data.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            total += value
    return total


_STALE = (
    "(st.guard_window_at IS NULL OR st.guard_window_at < coalesce(s.guard_reset_at, '-infinity'))"
)


# The event time a window (re)starts at: never before the session's reset, so a wrapper clock
# behind the api clock cannot leave the window stale forever.
_AT = "greatest(%(at)s::timestamptz, coalesce(s.guard_reset_at, %(at)s::timestamptz))"


def _when(cond: str, column: str, restart: str) -> str:
    """SET fragment: `column` takes `restart` when `cond` holds, else keeps its value."""
    return f"{column} = CASE WHEN {cond} THEN {restart} ELSE st.{column} END"


async def _guard_update(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, sets: list[str], params: dict[str, Any]
) -> None:
    await _ensure_row(conn, agent_id)
    await conn.execute(
        f"UPDATE agent_status st SET {', '.join(sets)}, updated_at = now()"  # noqa: S608
        " FROM agents a JOIN sessions s ON s.id = a.session_id"
        " WHERE st.agent_id = a.id AND a.id = %(agent)s",
        {**params, "agent": agent_id},
    )


async def guard_turn_started(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, origin: str | None, at: Timestamp
) -> None:
    """Count a started turn in the agent's task window. A delivered message (or a window cleared
    by a resume) restarts the window at `at`."""
    restart = f"(%(delivered)s OR {_STALE})"
    await _guard_update(
        conn,
        agent_id,
        [
            f"guard_turns = CASE WHEN {restart} THEN 1 ELSE st.guard_turns + 1 END",
            _when(restart, "guard_tokens", "0"),
            _when(restart, "guard_stop_loop_at", "NULL"),
            _when(restart, "guard_window_at", _AT),
        ],
        {"delivered": origin in DELIVERED_ORIGINS, "at": at},
    )


async def guard_add_tokens(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, tokens: int, at: Timestamp
) -> None:
    """Add billable tokens to the window; a window cleared by a resume restarts at `at`."""
    await _guard_update(
        conn,
        agent_id,
        [
            _when(_STALE, "guard_turns", "0"),
            f"guard_tokens = CASE WHEN {_STALE} THEN %(n)s ELSE st.guard_tokens + %(n)s END",
            _when(_STALE, "guard_stop_loop_at", "NULL"),
            _when(_STALE, "guard_window_at", _AT),
        ],
        {"n": tokens, "at": at},
    )


async def guard_mark_stop_loop(
    conn: psycopg.AsyncConnection, agent_id: uuid.UUID, at: Timestamp
) -> None:
    """Record the wrapper's stop_loop trip; a stale window restarts empty at `at` first."""
    await _guard_update(
        conn,
        agent_id,
        [
            _when(_STALE, "guard_turns", "0"),
            _when(_STALE, "guard_tokens", "0"),
            _when(_STALE, "guard_window_at", _AT),
            f"guard_stop_loop_at = {_AT}",
        ],
        {"at": at},
    )
