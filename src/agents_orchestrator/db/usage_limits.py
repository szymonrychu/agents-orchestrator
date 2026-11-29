"""Weekly usage limits of sessions (S-101): status-guarded `usage_state` transitions with one
notice each, and the hard close armed from the agent's ACK of the hard notice.

A session at the hard limit gets an asked close of kind 'usage' with no deadline. The deadline is
armed later, from `messages.delivered_at` of the hard notice (the prompt reached the model, not
the enqueue or the wrapper's acceptance), so the handoff window is counted from what the agent has
actually read. A notice that failed or was cancelled, or no ACK within the ack timeout, arms the
deadline at once. The deadline arithmetic runs in DB now(); `delivered_at` is DB now() or the
wrapper event time of `prompt_delivered`, so pod clock skew shifts the deadline by that skew only.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import psycopg

from agents_orchestrator.api import usage_gate
from agents_orchestrator.db import sessions
from agents_orchestrator.db.pool import notify
from agents_orchestrator.db.queue import enqueue_message
from agents_orchestrator.usage_texts import NOTICE_HARD, NOTICE_LIFTED, NOTICE_SOFT

# Weekly only (Q5): the five-hour window never moves a session's usage state.
WEEKLY = "seven_day"
_NOTICES = {
    "soft": (NOTICE_SOFT, "idle"),
    "hard": (NOTICE_HARD, "interrupt"),
    "ok": (NOTICE_LIFTED, "idle"),
}


@dataclass(frozen=True)
class Transition:
    session_id: uuid.UUID
    from_state: str
    to_state: str


Compose = Callable[[sessions.Session, str, usage_gate.Breach | None], str]


async def apply_states(
    conn: psycopg.AsyncConnection,
    windows: dict[str, usage_gate.UsageWindow] | None,
    default_pct: int,
    now: datetime,
    compose: Compose,
) -> list[Transition]:
    """Move each active session to the usage state of the weekly window against its quota; no
    weekly window (usage unknown) changes nothing. Per session, in its own transaction, a
    status-guarded write and, only when it won, the notice `compose(session, to_state, breach)`:
    usage_soft (idle lane), usage_hard (interrupt lane, plus the usage close replacing a pending
    inactivity or autoclose ask; a self-close keeps running) or usage_lifted (idle lane). Leaving
    hard clears the usage close."""
    weekly = {WEEKLY: windows[WEEKLY]} if windows and WEEKLY in windows else None
    if weekly is None:
        return []
    done: list[Transition] = []
    for session in await sessions.list_sessions(conn):
        quota = session.spec.usage_quota
        target = usage_gate.usage_state(weekly, quota, default_pct, now)
        if session.desired != "active" or target is None or target == session.usage_state:
            continue
        async with conn.transaction():
            cur = await conn.execute(
                "UPDATE sessions SET usage_state = %(to)s"
                " WHERE id = %(id)s AND usage_state = %(from)s AND desired = 'active'",
                {"to": target, "from": session.usage_state, "id": session.id},
            )
            if cur.rowcount == 0:
                continue
            await _close_for(conn, session.id, session.usage_state, target)
            notice, lane = _NOTICES[target]
            text = compose(session, target, usage_gate.gate(weekly, quota, default_pct, now))
            await enqueue_message(conn, session.id, text, lane=lane, notice=notice)
            await notify(conn, sessions.CHANNEL, {"session_id": str(session.id)})
        done.append(Transition(session.id, session.usage_state, target))
    return done


async def _close_for(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, from_state: str, to_state: str
) -> None:
    if to_state == "hard":
        cur = await conn.execute(
            "UPDATE sessions SET close_requested_at = now(), close_kind = 'usage',"
            " close_reason = 'usage_hard', close_deadline_at = NULL"
            " WHERE id = %s AND desired = 'active' AND close_kind IS DISTINCT FROM 'self'",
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


# The newest hard notice of each unarmed usage close, and the deadline it gives: its ACK plus the
# handoff window when it reached the model (status 'sent': a re-queued row may carry a stale
# delivered_at), now() when it failed or was cancelled or no ACK came within the ack timeout.
_ARM = """
UPDATE sessions s SET close_deadline_at = CASE
        WHEN m.status = 'sent' AND m.delivered_at IS NOT NULL
            THEN m.delivered_at + make_interval(secs => %(handoff)s)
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
