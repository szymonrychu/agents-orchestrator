"""Weekly usage limits of sessions (S-101): status-guarded `usage_state` transitions with one
notice each, and the hard close armed from the agent's ACK of the hard notice.

A session at the hard limit gets an asked close of kind 'usage' with no deadline. The deadline is
armed later, from `messages.delivered_at` of the hard notice (the prompt reached the model, not
the enqueue or the wrapper's acceptance), so the handoff window is counted from what the agent has
actually read. A notice that failed or was cancelled, or no ACK within the ack timeout, arms the
deadline at once. `delivered_at` is the wrapper event time of `prompt_delivered`; the arithmetic
runs in DB now() and caps the ACK at now(), so a fast pod clock cannot lengthen the window.
Keep session is refused at the hard limit (`sessions.cancel_close`).

Enforcement is level-triggered: every pass re-asks the usage close of a hard session that has
none (an ask cleared or replaced in between), without a second notice; an ACK deadline already
past then arms a full handoff window from now. Usage only grows inside a window, so each session
stores the highest reading of its window, and a lower reading (another replica's stale cache)
never moves it down.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.api import usage_gate
from agents_orchestrator.db import sessions
from agents_orchestrator.db.pool import notify
from agents_orchestrator.db.queue import enqueue_message
from agents_orchestrator.spec import UsageQuota, UsageState
from agents_orchestrator.usage_texts import (
    NOTICE_HARD,
    NOTICE_LIFTED,
    NOTICE_SOFT,
    Level,
    window_of,
)

log = logging.getLogger(__name__)

# Weekly only (Q5): the five-hour window never moves a session's usage state.
WEEKLY = "seven_day"
# Readings of one window carry resets_at a few seconds apart (agents-usage groups them by the
# minute); a weekly window moves by days, so an hour apart is still the same window.
SAME_WINDOW = timedelta(hours=1)


@dataclass(frozen=True)
class StateNotice:
    notice: str
    lane: str
    level: Level | None  # the owner's taskboard notice level; None for ok


NOTICES: dict[UsageState, StateNotice] = {
    "ok": StateNotice(NOTICE_LIFTED, "idle", None),
    "soft": StateNotice(NOTICE_SOFT, "idle", "soft"),
    "hard": StateNotice(NOTICE_HARD, "interrupt", "hard"),
}


@dataclass(frozen=True)
class Active:
    """What the sweep reads of an active session: its usage state, the reading that last moved it
    (or the higher one since, in the same window) and its limits."""

    id: uuid.UUID
    usage_state: UsageState
    usage_percent: float | None
    usage_resets_at: datetime | None
    quota: UsageQuota | None
    session_messaging: bool


@dataclass(frozen=True)
class Transition:
    session_id: uuid.UUID
    from_state: UsageState
    to_state: UsageState
    resets_at: datetime  # the weekly window of the reading it was judged on


# The notice text of a transition: the breach it moved to (None: the limits lifted) and the
# weekly window's reset.
Compose = Callable[[Active, usage_gate.Breach | None, datetime], str]

_ACTIVE = (
    "SELECT id, usage_state, usage_percent, usage_resets_at, spec->'usage_quota' AS quota,"
    " COALESCE((spec->>'session_messaging')::boolean, false) AS session_messaging"
    " FROM sessions WHERE desired = 'active' ORDER BY id"
)


async def _list_active(conn: psycopg.AsyncConnection) -> list[Active]:
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_ACTIVE)
        rows = await cur.fetchall()
    return [
        Active(
            id=row["id"],
            usage_state=row["usage_state"],
            usage_percent=row["usage_percent"],
            usage_resets_at=row["usage_resets_at"],
            quota=None if row["quota"] is None else UsageQuota.model_validate(row["quota"]),
            session_messaging=row["session_messaging"],
        )
        for row in rows
    ]


async def pending_notices(conn: psycopg.AsyncConnection) -> list[tuple[Level, datetime]]:
    """The owner notice tasks still to post, oldest window first; those of a window that has
    reset are marked expired (status-guarded) and left out. `window_at` is the reset truncated
    to the minute, so the window has reset once that minute has ended."""
    async with conn.transaction():
        await conn.execute(
            "UPDATE usage_notices SET status = 'expired'"
            " WHERE status = 'pending' AND window_at + interval '1 minute' <= now()"
        )
        cur = await conn.execute(
            "SELECT level, window_at FROM usage_notices WHERE status = 'pending'"
            " ORDER BY window_at, level"
        )
        return await cur.fetchall()


async def mark_notice_sent(
    conn: psycopg.AsyncConnection, level: Level, window_at: datetime
) -> None:
    async with conn.transaction():
        await conn.execute(
            "UPDATE usage_notices SET status = 'sent'"
            " WHERE level = %s AND window_at = %s AND status = 'pending'",
            (level, window_at),
        )


def _same_window(session: Active, window: usage_gate.UsageWindow, now: datetime) -> bool:
    resets_at = session.usage_resets_at
    return (
        session.usage_percent is not None
        and resets_at is not None
        and resets_at > now
        and abs(window.resets_at - resets_at) <= SAME_WINDOW
    )


def _reading(
    session: Active, window: usage_gate.UsageWindow, now: datetime
) -> usage_gate.UsageWindow:
    """The weekly reading to judge `session` on: within the unreset window of its stored
    reading, the higher of the two (a lower one is stale); otherwise the new reading."""
    if (
        _same_window(session, window, now)
        and session.usage_percent is not None
        and session.usage_resets_at is not None
        and window.percent < session.usage_percent
    ):
        return usage_gate.UsageWindow(session.usage_percent, session.usage_resets_at, window.stale)
    return window


def _higher(session: Active, reading: usage_gate.UsageWindow, now: datetime) -> bool:
    """Whether `reading` is a new high-water mark to store: a new window, or higher in the same
    one."""
    if not _same_window(session, reading, now):
        return True
    return session.usage_percent is not None and reading.percent > session.usage_percent


async def apply_states(
    conn: psycopg.AsyncConnection,
    windows: dict[str, usage_gate.UsageWindow] | None,
    default_pct: int,
    now: datetime,
    compose: Compose,
) -> None:
    """Move each active session to the usage state of the weekly window against its quota; no
    weekly window (usage unknown) changes nothing. The sessions are read in a transaction of
    their own, then each session is written in its own transaction, committed before the next:
    a status-guarded write recording the reading and, only when it won, the notice
    `compose(session, breach, resets_at)`: usage_soft (idle lane), usage_hard (interrupt lane,
    plus the usage close replacing a pending inactivity or autoclose ask; a self-close keeps
    running) or usage_lifted (idle lane). Leaving hard clears the usage close. A session that
    stays in its state still stores a higher reading (the high-water mark of the window), so a
    limit change judged on another replica's stale lower reading cannot move it down. A session
    that fails is logged and retried next pass; the others still move."""
    window = windows.get(WEEKLY) if windows else None
    if window is None:
        return
    for session in await _list_active(conn):
        reading = _reading(session, window, now)
        breach = usage_gate.gate({WEEKLY: reading}, session.quota, default_pct, now)
        target = usage_gate.state_of(breach)
        try:
            if target == session.usage_state:
                # a reading of a window that has already reset is not stored: it would rewrite
                # every session each pass until agents-usage reports the new window
                if reading.resets_at > now and _higher(session, reading, now):
                    await _record(conn, session, reading)
                continue
            await _move(conn, session, target, reading, compose(session, breach, reading.resets_at))
        except Exception:
            log.exception("usage state of session %s not moved; retrying next poll", session.id)


# Guards a stored reading against a lower one written concurrently (another replica's stale
# cache): only a new window or a higher percent replaces it.
_HIGHER = (
    " AND (usage_percent IS NULL OR usage_resets_at IS NULL OR usage_resets_at <= now()"
    " OR usage_percent < %(percent)s"
    " OR abs(extract(epoch FROM usage_resets_at - %(resets_at)s)) > %(window)s)"
)


async def _record(
    conn: psycopg.AsyncConnection, session: Active, reading: usage_gate.UsageWindow
) -> None:
    async with conn.transaction():
        await conn.execute(
            "UPDATE sessions SET usage_percent = %(percent)s, usage_resets_at = %(resets_at)s"
            " WHERE id = %(id)s AND usage_state = %(state)s AND desired = 'active'" + _HIGHER,
            {
                "percent": reading.percent,
                "resets_at": reading.resets_at,
                "window": SAME_WINDOW.total_seconds(),
                "state": session.usage_state,
                "id": session.id,
            },
        )


async def _move(
    conn: psycopg.AsyncConnection,
    session: Active,
    target: UsageState,
    reading: usage_gate.UsageWindow,
    text: str,
) -> bool:
    async with conn.transaction():
        cur = await conn.execute(
            "UPDATE sessions SET usage_state = %(to)s, usage_percent = %(percent)s,"
            " usage_resets_at = %(resets_at)s"
            " WHERE id = %(id)s AND usage_state = %(from)s AND desired = 'active'",
            {
                "to": target,
                "percent": reading.percent,
                "resets_at": reading.resets_at,
                "from": session.usage_state,
                "id": session.id,
            },
        )
        if cur.rowcount == 0:
            return False
        await _close_for(conn, session.id, session.usage_state, target)
        notice = NOTICES[target]
        await enqueue_message(conn, session.id, text, lane=notice.lane, notice=notice.notice)
        await notify(conn, sessions.CHANNEL, {"session_id": str(session.id)})
        if notice.level is not None:
            await _record_notice(conn, notice.level, window_of(reading.resets_at))
    return True


async def _record_notice(conn: psycopg.AsyncConnection, level: Level, window_at: datetime) -> None:
    """One owner notice per level and window, whichever session crosses first. Readings of one
    window carry resets_at seconds apart, so their minutes can differ: a row of the level within
    SAME_WINDOW already stands for the window. The lock serialises concurrent moves of a level."""
    await conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"usage_notices:{level}",))
    await conn.execute(
        "INSERT INTO usage_notices (level, window_at) SELECT %(level)s, %(at)s WHERE NOT EXISTS"
        " (SELECT 1 FROM usage_notices WHERE level = %(level)s"
        " AND abs(extract(epoch FROM window_at - %(at)s)) <= %(window)s)",
        {"level": level, "at": window_at, "window": SAME_WINDOW.total_seconds()},
    )


# The usage close of a hard session: replaces a pending inactivity or autoclose ask, never a
# self-close (already forceful).
_ASK = (
    "close_kind = 'usage', close_reason = 'usage_hard', close_deadline_at = NULL"
    " WHERE {where} AND desired = 'active'"
    " AND close_kind IS DISTINCT FROM 'self' AND close_kind IS DISTINCT FROM 'usage'"
)


async def _close_for(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    from_state: UsageState,
    to_state: UsageState,
) -> None:
    if to_state == "hard":
        cur = await conn.execute(
            "UPDATE sessions SET close_requested_at = now(), " + _ASK.format(where="id = %s"),
            (session_id,),
        )
        if cur.rowcount:
            sessions.log_close(session_id, close_kind="usage", reason="usage_hard", step="ask")
    elif from_state == "hard":
        cur = await conn.execute(
            f"UPDATE sessions SET {sessions.CLEAR_CLOSE}"
            " WHERE id = %s AND desired = 'active' AND close_kind = 'usage'",
            (session_id,),
        )
        if cur.rowcount:
            sessions.log_close(session_id, close_kind="usage", reason="lifted", step="cancel")


# Re-asked at the time of the newest hard notice (now() without one), so the ack timeout keeps
# counting from the notice the agent was sent; `arm_deadlines` then arms it from that notice.
_REASK = (
    "UPDATE sessions s SET close_requested_at = COALESCE((SELECT created_at FROM messages"
    " WHERE session_id = s.id AND notice = 'usage_hard' ORDER BY id DESC LIMIT 1), now()), "
    + _ASK.format(where="s.usage_state = 'hard'")
    + " RETURNING s.id"
)


async def reassert_closes(conn: psycopg.AsyncConnection) -> list[uuid.UUID]:
    """Re-ask the usage close of every hard session that has none (or an inactivity or
    autoclose ask), with no new notice: a session at the hard limit never runs on. The
    re-asked sessions."""
    async with conn.transaction():
        cur = await conn.execute(_REASK)
        asked = [row[0] for row in await cur.fetchall()]
        for session_id in asked:
            await notify(conn, sessions.CHANNEL, {"session_id": str(session_id)})
    for session_id in asked:
        sessions.log_close(session_id, close_kind="usage", reason="usage_hard", step="ask")
    return asked


# The newest hard notice of each unarmed usage close, and the deadline it gives: its ACK (capped
# at now()) plus the handoff window when it reached the model (status 'sent': a re-queued row may
# carry a stale delivered_at), now() when it failed or was cancelled or no ACK came within the
# ack timeout. An ACK deadline already past (a close re-asked after the window it was ACKed in)
# arms a full handoff window from now(), never an instant discard.
_ARM = """
UPDATE sessions s SET close_deadline_at = CASE
        WHEN m.status = 'sent' AND m.delivered_at IS NOT NULL
            THEN CASE WHEN m.delivered_at + make_interval(secs => %(handoff)s) > now()
                      THEN LEAST(m.delivered_at, now()) + make_interval(secs => %(handoff)s)
                      ELSE now() + make_interval(secs => %(handoff)s) END
        ELSE now() END
FROM sessions o LEFT JOIN LATERAL (
    SELECT status, delivered_at FROM messages
    WHERE session_id = o.id AND notice = 'usage_hard' ORDER BY id DESC LIMIT 1) m ON true
WHERE o.id = s.id AND s.close_kind = 'usage' AND s.close_deadline_at IS NULL
  AND s.desired = 'active'
  AND ((m.status = 'sent' AND m.delivered_at IS NOT NULL)
       OR m.status IN ('failed', 'cancelled')
       OR s.close_requested_at + make_interval(secs => %(ack)s) <= now())
RETURNING s.id
"""


async def arm_deadlines(
    conn: psycopg.AsyncConnection, handoff_seconds: int, ack_timeout_seconds: int
) -> list[uuid.UUID]:
    """Arm the deadline of each usage close whose hard notice was ACKed, failed or timed out;
    guarded on `close_kind = 'usage' AND close_deadline_at IS NULL`. The armed sessions."""
    async with conn.transaction():
        cur = await conn.execute(_ARM, {"handoff": handoff_seconds, "ack": ack_timeout_seconds})
        armed = [row[0] for row in await cur.fetchall()]
        for session_id in armed:
            await notify(conn, sessions.CHANNEL, {"session_id": str(session_id)})
    for session_id in armed:
        sessions.log_close(session_id, close_kind="usage", reason="usage_hard", step="arm")
    return armed
