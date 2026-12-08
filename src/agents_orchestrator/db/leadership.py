"""Leadership queue and the leadership pass (D7, D19, D21, D27).

Besides elections, queued requests and the lost-leader fallback, the pass hands a leader over
by itself when its pod is about to be removed by a scale-down (`scale_down`, at once). A
compaction is only an advisory: a compacted leader keeps leading. A queued `rollout` handover is
likewise applied only at the leader's turn boundary; mid-turn it stays queued. Every handover
has a deadline (`PassPolicy`): past it background work no longer holds it, and a voluntary one
the leader's turn still holds is rejected `expired`. Every pick is restricted to agents that
stay (`ordinal < spec.replicas`). A dead agent (`agent_status.state`) never leads: it is not
eligible, and a leader whose agent is dead is a lost leader (D4).

The api and the reconciler only insert `leadership_requests` rows (status `queued`) and read the
leader record: the api the agents' handovers and the user overrides, the reconciler one
`handover` with reason `rollout` from an idle leader whose pod a rollout replaces next
(`reconciler/rollout.py`). The one exception is `withdraw_handovers`: the api rejects a still
queued voluntary `handover` (never a `rollout` one) with reason `withdrawn`, through the
same status-guarded update the pass decides with, so a request is decided exactly once by
whichever commits first.
`session_leaders` and every other request decision belong to the dispatcher, through
`leadership_pass`, which runs under the per-session claim lock of `db/queue.py` so a leader
change and a message claim never interleave. A voluntary handover (an agent `handover` other
than `rollout` and `limit`) opens a `discussing` row for the ex-leader in the same transaction
and a strong row moves to `discussing` (`handoffs.on_leader_moved`); the handoff pass clears the
ex-leader after the discussion window (m890, Q13), never the apply. The forced `limit` request is
like `rollout`: never expires, never withdrawn into a clear. Forced moves and user overrides
close a strong row still before its discussion `not_leader`. A queued `limit` request whose own
handoff row is not `moving` is rejected `superseded` before anything else (row-116 class: a
compaction or clear closed the row while the request waited for the leader's boundary).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.db import handoffs
from agents_orchestrator.db.eligibility import (
    AUTH_FAILED,
    BACKGROUND_BUSY,
    DEAD,
    ELIGIBLE,
    GAUGE_STALE,
    HANDOVER_TRIGGER,
    LEAVING,
    NOT_STOPPING,
    READY_STAYS,
    SUCCESSOR_ORDER,
)
from agents_orchestrator.db.pool import notify
from agents_orchestrator.db.queue import _CLAIM_LOCK_NAMESPACE
from agents_orchestrator.handoff_texts import NO_HOLD
from agents_orchestrator.pressure_levels import Levels, levels_of, successor_has_room

if TYPE_CHECKING:
    from agents_orchestrator.settings import Settings

CHANNEL = "leadership_requested"
LEADER_CHANGED_CHANNEL = "leader_changed"
# A leader not ready for longer than this is replaced (D14, a module constant by design).
LEADER_GRACE_SECONDS = 30


@dataclass(frozen=True)
class Leader:
    agent_id: uuid.UUID
    pod_name: str
    epoch: int


async def insert_request(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    kind: str,
    from_agent_id: uuid.UUID | None,
    to_agent_id: uuid.UUID | None,
    reason: str,
    epoch: int | None,
) -> int:
    """Queue a request and NOTIFY `leadership_requested {session_id}`; returns its id."""
    async with conn.transaction():
        cur = await conn.execute(
            "INSERT INTO leadership_requests"
            " (session_id, kind, from_agent_id, to_agent_id, reason, epoch)"
            " VALUES (%s, %s, %s, %s, %s, %s) RETURNING id",
            (session_id, kind, from_agent_id, to_agent_id, reason, epoch),
        )
        row = await cur.fetchone()
        assert row is not None
        await notify(conn, CHANNEL, {"session_id": str(session_id)})
        return row[0]


async def withdraw_handovers(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, request_id: int | None = None
) -> list[int]:
    """Reject the session's still queued voluntary `handover` requests (only `request_id` when
    given) with reason `withdrawn`; the ids withdrawn, ascending. The reconciler's `rollout`
    request is never withdrawn: a re-queue would restart its cap, so a leader could defer the
    rollout forever. Status-guarded like the pass's decisions, so a request the pass decided
    first is left alone."""
    cur = await conn.execute(
        "UPDATE leadership_requests SET status = 'rejected', reject_reason = 'withdrawn',"
        " decided_at = now() WHERE session_id = %s AND kind = 'handover' AND status = 'queued'"
        " AND reason IS DISTINCT FROM 'rollout' AND (%s::bigint IS NULL OR id = %s) RETURNING id",
        (session_id, request_id, request_id),
    )
    return sorted(r[0] for r in await cur.fetchall())


async def handover_reason(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, request_id: int
) -> str | None:
    """The reason of the session's `handover` request with this id, whatever its status; None
    when there is no such request."""
    cur = await conn.execute(
        "SELECT reason FROM leadership_requests WHERE id = %s AND session_id = %s"
        " AND kind = 'handover'",
        (request_id, session_id),
    )
    row = await cur.fetchone()
    return None if row is None else row[0]


async def reset_start_context(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, agent_id: uuid.UUID
) -> None:
    """The leader's context was cleared while it kept the lead (a handoff's solo order): its
    weak baseline is unknown again, so the push loop records it from the first fresh gauge."""
    await conn.execute(
        "UPDATE session_leaders SET start_context_tokens = NULL"
        " WHERE session_id = %s AND agent_id = %s",
        (session_id, agent_id),
    )


async def leads(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, agent_id: uuid.UUID, *, alone: bool
) -> bool:
    """The only agent of an alone session leads it; a hive has its leader row."""
    if alone:
        return True
    leader = await current_leader(conn, session_id)
    return leader is not None and leader.agent_id == agent_id


async def current_leader(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Leader | None:
    cur = await conn.execute(
        "SELECT l.agent_id, a.pod_name, l.epoch FROM session_leaders l"
        " JOIN agents a ON a.id = l.agent_id WHERE l.session_id = %s",
        (session_id,),
    )
    row = await cur.fetchone()
    return Leader(agent_id=row[0], pod_name=row[1], epoch=row[2]) if row else None


# ---------------------------------------------------------------- the pass (dispatcher side)


@dataclass(frozen=True)
class LeaderChange:
    session_id: uuid.UUID
    agent_id: uuid.UUID
    epoch: int
    reason: str
    previous_agent_id: uuid.UUID | None


@dataclass(frozen=True)
class PassPolicy:
    """The settings the pass reads: the pods' default compaction point (for a spec without
    `auto_compact_pct`), the deadlines of queued handovers (the rollout deferral cap for the
    reconciler's `rollout` request, the limit cap for the context-pressure `limit` one, the max
    wait for any other) and the handover levels a
    successor's headroom is judged by (`successor_has_room`). Defaults equal the Settings'."""

    default_auto_compact_pct: int = 95
    rollout_max_defer_seconds: int = 14400
    limit_background_defer_seconds: int = 600
    handover_max_wait_seconds: int = 1800
    strong_margin_pct: int = 10
    strong_headroom_tokens: int = 60000
    critical_margin_pct: int = 5
    critical_headroom_tokens: int = 25000
    budget_tokens: int = 150000
    successor_margin_tokens: int = 30000

    @classmethod
    def from_settings(cls, settings: Settings) -> PassPolicy:
        return cls(
            default_auto_compact_pct=settings.default_auto_compact_pct,
            rollout_max_defer_seconds=settings.rollout_max_defer_seconds,
            limit_background_defer_seconds=settings.limit_background_defer_seconds,
            handover_max_wait_seconds=settings.handover_max_wait_seconds,
            strong_margin_pct=settings.handover_strong_margin_pct,
            strong_headroom_tokens=settings.handover_strong_headroom_tokens,
            critical_margin_pct=settings.handover_critical_margin_pct,
            critical_headroom_tokens=settings.handover_critical_headroom_tokens,
            budget_tokens=settings.handover_budget_tokens,
            successor_margin_tokens=settings.handover_successor_margin_tokens,
        )

    def levels(self, spec: dict[str, Any]) -> Levels:
        """A candidate's levels for its session spec (L2 does not depend on a tenure start)."""
        compact = spec.get("auto_compact_pct")
        return levels_of(
            self.default_auto_compact_pct if compact is None else compact,
            None,
            strong_margin_pct=self.strong_margin_pct,
            strong_headroom_tokens=self.strong_headroom_tokens,
            budget_tokens=self.budget_tokens,
            critical_margin_pct=self.critical_margin_pct,
            critical_headroom_tokens=self.critical_headroom_tokens,
        )

    def has_room(self, candidate: dict[str, Any]) -> bool:
        """`successor_has_room` for a `_GAUGES` row (a stale gauge is no reading)."""
        if candidate["gauge_stale"]:
            return True
        return successor_has_room(
            self.levels(candidate["spec"] or {}),
            candidate["context_used_tokens"],
            candidate["context_window_tokens"],
            candidate["context_pct"],
            self.successor_margin_tokens,
        )


DEFAULT_POLICY = PassPolicy()


HIVE = "coalesce(c.spec->>'max_replicas', c.spec->>'replicas')::int > 1"
# A session that is not a hive (neither field set counts as one agent).
SOLO = "coalesce(coalesce(c.spec->>'max_replicas', c.spec->>'replicas')::int, 1) <= 1"
# More than one live agent: only then is a leader under context pressure (one live agent compacts).
MULTI = "(SELECT count(*) FROM agents x WHERE x.session_id = c.id AND x.gone_at IS NULL) > 1"

# Hive sessions whose leadership needs a pass: queued requests, no leader row while an agent
# could lead, a leader that is gone, not ready, dead, auth-failed or stopping, an unready mark
# to clear, or a leader whose ordinal a scale-down removes.
_CANDIDATES = f"""
SELECT c.id FROM sessions c
LEFT JOIN session_leaders l ON l.session_id = c.id
LEFT JOIN agents a ON a.id = l.agent_id
WHERE c.desired = 'active' AND {HIVE} AND (
    EXISTS (SELECT 1 FROM leadership_requests r
            WHERE r.session_id = c.id AND r.status = 'queued')
    OR (l.session_id IS NULL AND EXISTS (
        SELECT 1 FROM agents a WHERE a.session_id = c.id AND {ELIGIBLE}))
    OR a.gone_at IS NOT NULL OR NOT a.ready OR {DEAD} OR {AUTH_FAILED}
    OR l.unready_since IS NOT NULL
    OR NOT {NOT_STOPPING}
    OR {HANDOVER_TRIGGER}
)
ORDER BY c.id
"""

# An agent's gauge and session spec, what `PassPolicy.has_room` judges. Aliases as below.
_GAUGES = f"""
SELECT a.id, c.spec, s.context_used_tokens, s.context_window_tokens, s.context_pct,
    {GAUGE_STALE} AS gauge_stale
FROM agents a LEFT JOIN agent_status s ON s.agent_id = a.id
JOIN sessions c ON c.id = a.session_id
"""
# Every pick that names nobody chooses among these, in eligibility.SUCCESSOR_ORDER: agents with
# headroom (`successor_has_room`) first (`successor`). Any idle state is acceptable: a hive whose
# other members are all busy still gets a leader.
_CANDIDATES_FOR_SUCCESSION = f"""{_GAUGES}
WHERE a.session_id = %(session)s AND {ELIGIBLE} AND a.id <> %(other)s
ORDER BY {SUCCESSOR_ORDER}
"""


async def _one(conn: psycopg.AsyncConnection, query: str, params: Any = ()) -> dict | None:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchone()


async def _all(conn: psycopg.AsyncConnection, query: str, params: Any = ()) -> list[dict]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def leadership_candidates(conn: psycopg.AsyncConnection) -> list[uuid.UUID]:
    """Hive sessions the dispatcher runs `leadership_pass` for on this wake (one query)."""
    return [r["id"] for r in await _all(conn, _CANDIDATES)]


async def hive_sessions(conn: psycopg.AsyncConnection) -> list[dict]:
    """Active hive sessions that have a leader row: id, slug, spec, status and the pins (the
    push loop's set)."""
    return await _all(
        conn,
        "SELECT c.id, c.slug, c.spec, c.status, c.secret_versions FROM sessions c"
        " JOIN session_leaders l ON l.session_id = c.id"
        f" WHERE c.desired = 'active' AND {HIVE} ORDER BY c.id",
    )


async def _leader(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, *, lock: bool = True
) -> dict | None:
    """The session's leader with its boundary facts; `lock` takes its row FOR UPDATE (the pass)."""
    return await _one(
        conn,
        "SELECT l.agent_id, l.epoch, l.unready_since,"
        " EXISTS (SELECT 1 FROM agent_status s WHERE s.agent_id = l.agent_id"
        "   AND s.state = 'idle')"
        " AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.agent_id = l.agent_id"
        "   AND m.status IN ('dispatching', 'verifying')) AS at_boundary,"
        f" {BACKGROUND_BUSY} AS background_busy,"
        " l.unready_since IS NOT NULL AND l.unready_since"
        "   < now() - make_interval(secs => %s) AS grace_over,"
        " a.ready, a.gone_at IS NOT NULL AS gone,"
        f" ({DEAD} OR {AUTH_FAILED}) AS dead,"
        f" NOT {NOT_STOPPING} AS stopping,"
        f" {LEAVING} AS leaving"
        " FROM session_leaders l JOIN agents a ON a.id = l.agent_id"
        " JOIN sessions c ON c.id = l.session_id"
        " LEFT JOIN agent_status s ON s.agent_id = l.agent_id"
        " WHERE l.session_id = %s" + (" FOR UPDATE OF l" if lock else ""),
        (LEADER_GRACE_SECONDS, session_id),
    )


async def successor(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    other_than: uuid.UUID,
    policy: PassPolicy,
    *,
    require_room: bool = False,
) -> uuid.UUID | None:
    """The first eligible peer with headroom; without one, None when `require_room` (a `limit`
    move), else the first eligible peer (any other pick still needs a leader)."""
    candidates = await _all(
        conn, _CANDIDATES_FOR_SUCCESSION, {"session": session_id, "other": other_than}
    )
    for candidate in candidates:
        if policy.has_room(candidate):
            return candidate["id"]
    if require_room or not candidates:
        return None
    return candidates[0]["id"]


async def has_room(conn: psycopg.AsyncConnection, agent_id: uuid.UUID, policy: PassPolicy) -> bool:
    """The agent has headroom to take over (`successor_has_room`)."""
    row = await _one(conn, f"{_GAUGES} WHERE a.id = %(agent)s", {"agent": agent_id})
    return row is not None and policy.has_room(row)


async def _target_ready(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, agent_id: uuid.UUID | None
) -> bool:
    if agent_id is None:
        return False
    row = await _one(
        conn,
        f"SELECT 1 AS ok FROM agents a WHERE a.id = %s AND a.session_id = %s AND {READY_STAYS}",
        (agent_id, session_id),
    )
    return row is not None


async def _set_leader(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    agent_id: uuid.UUID,
    reason: str,
    previous: uuid.UUID | None,
) -> LeaderChange:
    """Insert the first leader row (epoch 1) or move the existing one to `epoch + 1`.

    `previous` is the leader being replaced (None for `initial`), kept in `previous_agent_id`.
    Every change NOTIFYs `leader_changed`.
    """
    row = await _one(
        conn,
        "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason,"
        " previous_agent_id, start_context_tokens) VALUES (%(c)s, %(a)s, 1, now(), %(r)s, %(p)s,"
        "  (SELECT context_used_tokens FROM agent_status WHERE agent_id = %(a)s))"
        " ON CONFLICT (session_id) DO UPDATE SET agent_id = EXCLUDED.agent_id,"
        "  epoch = session_leaders.epoch + 1, since = now(), reason = EXCLUDED.reason,"
        "  unready_since = NULL, previous_agent_id = EXCLUDED.previous_agent_id,"
        "  previous_since = session_leaders.since,"
        "  start_context_tokens = EXCLUDED.start_context_tokens"
        " RETURNING epoch",
        {"c": session_id, "a": agent_id, "r": reason, "p": previous},
    )
    assert row is not None
    change = LeaderChange(session_id, agent_id, row["epoch"], reason, previous)
    await notify(
        conn,
        LEADER_CHANGED_CHANNEL,
        {
            "session_id": str(session_id),
            "agent_id": str(agent_id),
            "epoch": change.epoch,
            "reason": reason,
        },
    )
    return change


async def _decide(
    conn: psycopg.AsyncConnection, request_id: int, reject_reason: str | None
) -> bool:
    """Decide one queued request (status-guarded); False when it was no longer queued."""
    cur = await conn.execute(
        "UPDATE leadership_requests SET status = %s, reject_reason = %s, decided_at = now()"
        " WHERE id = %s AND status = 'queued'",
        ("rejected" if reject_reason else "applied", reject_reason, request_id),
    )
    return cur.rowcount == 1


async def supersede_request(conn: psycopg.AsyncConnection, request_id: int) -> bool:
    """Reject a still-queued request `superseded` (status-guarded): a `limit` request whose
    handoff row left `moving` (closed by a compaction, a clear or the agent's shutdown) must
    never move the lead later with a stale handoff (row-116 class). Called by
    `handoffs` in the transaction that moves the row; False when it was no longer queued."""
    return await _decide(conn, request_id, "superseded")


# A queued `limit` request is live only while its own handoff row is `moving` (the handoff pass
# queued it for an accepted, gate-clear submit); any other is a leftover (row-116 class).
_LIMIT_LIVE = (
    "EXISTS (SELECT 1 FROM agent_handoffs h WHERE h.leadership_request_id = %s"
    " AND h.phase = 'moving')"
)


async def _judge(  # noqa: PLR0911
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    req: dict,
    leader: dict | None,
    policy: PassPolicy,
) -> tuple[str | None, uuid.UUID | None, str]:
    """(reject reason or None, new leader or None for no change, change reason)."""
    current = leader["agent_id"] if leader else None
    if req["kind"] == "user":
        # Q10 override: no epoch fence, a target that already leads is applied unchanged.
        if not await _target_ready(conn, session_id, req["to_agent_id"]):
            return "target_not_ready", None, ""
        target = req["to_agent_id"]
        return None, (None if target == current else target), "user"
    if leader is None or req["from_agent_id"] != current:
        return "not_leader", None, ""
    if req["epoch"] != leader["epoch"]:
        return "stale_epoch", None, ""
    reason = f"handover: {req['reason']}"
    # a `limit` move only goes to a peer with headroom; with none the leader clears itself
    limit = req["reason"] == handoffs.LIMIT_REASON
    if req["to_agent_id"] is not None:
        target = req["to_agent_id"]
        if target == current or not await _target_ready(conn, session_id, target):
            return "target_not_ready", None, ""
        if limit and not await has_room(conn, target, policy):
            return "no_headroom", None, ""
        return None, target, reason
    picked = await successor(conn, session_id, current, policy, require_room=limit)
    if picked is None:
        if limit and await successor(conn, session_id, current, policy) is not None:
            return "no_headroom", None, ""
        return "no_peers", None, ""
    return None, picked, reason


def _waits_for_boundary(req: dict, leader: dict | None) -> bool:
    """A `handover` from the current leader at the current epoch waits for the leader's turn to
    end, and for its background subagents (the projected map) until past its deadline
    (`overdue`: the deferral cap for `rollout`, the short limit cap for `limit`, the max wait for
    a voluntary one). A `user` request never waits."""
    if not (
        req["kind"] == "handover"
        and leader is not None
        and req["from_agent_id"] == leader["agent_id"]
        and req["epoch"] == leader["epoch"]
    ):
        return False
    if not leader["at_boundary"]:
        return True
    return bool(leader["background_busy"]) and not req["overdue"]


# A request with its `overdue` flag: past its deadline (_waits_for_boundary) by reason.
_REQUESTS = (
    "SELECT id, session_id, kind, from_agent_id, to_agent_id, reason, epoch, status,"
    " reject_reason, created_at < now() - make_interval(secs => CASE reason"
    "  WHEN %(rollout)s THEN %(rollout_cap)s WHEN %(limit)s THEN %(limit_cap)s"
    "  ELSE %(max_wait)s END) AS overdue"
    " FROM leadership_requests WHERE "
)


def _request_params(policy: PassPolicy, key: Any) -> dict[str, Any]:
    return {
        "rollout": handoffs.ROLLOUT_REASON,
        "rollout_cap": policy.rollout_max_defer_seconds,
        "limit": handoffs.LIMIT_REASON,
        "limit_cap": policy.limit_background_defer_seconds,
        "max_wait": policy.handover_max_wait_seconds,
        "key": key,
    }


async def hold_reason(
    conn: psycopg.AsyncConnection, request_id: int, policy: PassPolicy = DEFAULT_POLICY
) -> str:
    """Why the leadership pass has not applied the request, judged as the pass judges it:
    `not_at_boundary` (the leader's turn), `background_busy` (its background subagents, within
    the request's cap), `rejected:<reason>` (decided so, or the next pass would), NO_HOLD when
    the next pass would apply it (or it is gone or applied). Reads only, without locks: a pass
    running meanwhile may change the answer, so a caller acting on it recomputes it there."""
    req = await _one(conn, _REQUESTS + "id = %(key)s", _request_params(policy, request_id))
    if req is None or req["status"] == "applied":
        return NO_HOLD
    if req["status"] == "rejected":
        return f"rejected:{req['reject_reason']}"
    leader = await _leader(conn, req["session_id"], lock=False)
    if leader is not None and _waits_for_boundary(req, leader):
        if _expired(req):
            return "rejected:expired"
        return "background_busy" if leader["at_boundary"] else "not_at_boundary"
    reject, _, _ = await _judge(conn, req["session_id"], req, leader, policy)
    return NO_HOLD if reject is None else f"rejected:{reject}"


def _expired(req: dict) -> bool:
    """A voluntary handover still waiting past its deadline (only the leader's turn can hold it
    then) is rejected `expired`. The forced `rollout` and `limit` requests never expire: they wait
    for the turn, which no deadline interrupts."""
    return _voluntary(req) and req["overdue"]


def _voluntary(req: dict) -> bool:
    """The leader chose to hand over: a `handover` other than the forced `rollout` (the
    reconciler's) and `limit` (the context-pressure handoff's)."""
    return req["kind"] == "handover" and req["reason"] not in handoffs.FORCED_REASONS


async def leadership_pass(  # noqa: C901, PLR0912, PLR0915
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, policy: PassPolicy = DEFAULT_POLICY
) -> LeaderChange | None:
    """Elect, apply queued requests, hand over (scale-down, lost): one lock.

    Returns the last change of this pass, or None when nothing changed, the session is not a
    hive, or another dispatcher holds the session's claim lock (the pass is skipped).
    """
    async with conn.transaction():
        lock = await _one(
            conn,
            "SELECT pg_try_advisory_xact_lock(%s, hashtext(%s::text)) AS got",
            (_CLAIM_LOCK_NAMESPACE, session_id),
        )
        if not (lock and lock["got"]):
            return None
        hive = await _one(
            conn, f"SELECT {HIVE} AS hive FROM sessions c WHERE c.id = %s", (session_id,)
        )
        if not (hive and hive["hive"]):
            return None
        change: LeaderChange | None = None

        # 1. Initial leader (Q2): the lowest-ordinal ready agent with a session.
        leader = await _leader(conn, session_id)
        if leader is None:
            first = await _one(
                conn,
                f"SELECT a.id FROM agents a WHERE a.session_id = %s AND {ELIGIBLE}"
                " ORDER BY a.ordinal LIMIT 1",
                (session_id,),
            )
            if first is not None:
                change = await _set_leader(conn, session_id, first["id"], "initial", None)
                leader = await _leader(conn, session_id)

        # 2. Queued requests in id order, each re-checked against the leader as it is now. A
        # `handover` from the current leader waits for the leader's true boundary (see
        # _waits_for_boundary): until then it stays queued for a later pass, and a voluntary
        # one past its deadline is rejected `expired` instead (_expired).
        for req in await _all(
            conn,
            _REQUESTS + "session_id = %(key)s AND status = 'queued' ORDER BY id FOR UPDATE",
            _request_params(policy, session_id),
        ):
            if req["kind"] == "handover" and req["reason"] == handoffs.LIMIT_REASON:
                live = await _one(conn, f"SELECT {_LIMIT_LIVE} AS live", (req["id"],))
                if not (live and live["live"]):
                    await _decide(conn, req["id"], "superseded")
                    continue
            if _waits_for_boundary(req, leader):
                if _expired(req):
                    await _decide(conn, req["id"], "expired")
                continue
            reject, target, reason = await _judge(conn, session_id, req, leader, policy)
            if not await _decide(conn, req["id"], reject):
                continue
            if target is not None:
                previous = leader["agent_id"] if leader else None
                change = await _set_leader(conn, session_id, target, reason, previous)
                leader = await _leader(conn, session_id)
                if previous is not None:
                    # m890: no clear here; the ex-leader gets a discussion window first.
                    await handoffs.on_leader_moved(conn, session_id, previous, target, req)

        # 3. Scale-down: a leader whose ordinal a scale-down removes moves at once (no turn
        # boundary: a leaving agent is already out of routing), to the successor among the
        # staying agents. A leaving leader the reconciler already marked unready but not gone is
        # handled here, before step 4 can see it, so its reason is `scale_down`. With no
        # staying agent the leader stays and the next pass retries.
        if leader is not None and leader["leaving"] and not leader["gone"]:
            picked = await successor(conn, session_id, leader["agent_id"], policy)
            if picked is not None:
                change = await _set_leader(
                    conn, session_id, picked, "scale_down", leader["agent_id"]
                )
                await handoffs.on_leader_moved(
                    conn, session_id, leader["agent_id"], picked, {"kind": "scale_down"}
                )
                leader = await _leader(conn, session_id)

        # 3b. Stopping leader (T-256): its wrapper runs the SIGTERM shutdown routine, so the pod
        # is going away and the claim no longer hands it anything. It moves at once, like a
        # scale-down: its pod stays Ready through the routine and the next pod can be Ready
        # again inside LEADER_GRACE_SECONDS, so waiting for the unready grace would leave the
        # move to chance. The successor's notice waits for the shutdown handoff text
        # (handover._SHUTDOWN_HOLD). With no other agent to lead it keeps the lead (L3).
        if leader is not None and leader["stopping"] and not leader["gone"]:
            picked = await successor(conn, session_id, leader["agent_id"], policy)
            if picked is not None:
                change = await _set_leader(
                    conn, session_id, picked, "leader_lost", leader["agent_id"]
                )
                await handoffs.on_leader_moved(
                    conn, session_id, leader["agent_id"], picked, {"kind": "leader_lost"}
                )
                leader = await _leader(conn, session_id)

        # 4. Lost leader: gone, or not ready, dead or auth-failed past the grace (unready_since
        # set on first sight and cleared once live again, so separate short windows never add up).
        if leader is not None:
            if leader["ready"] and not leader["gone"] and not leader["dead"]:
                if leader["unready_since"] is not None:
                    await conn.execute(
                        "UPDATE session_leaders SET unready_since = NULL WHERE session_id = %s",
                        (session_id,),
                    )
            elif leader["gone"] or leader["grace_over"]:
                picked = await successor(conn, session_id, leader["agent_id"], policy)
                if picked is not None:
                    change = await _set_leader(
                        conn, session_id, picked, "leader_lost", leader["agent_id"]
                    )
                    await handoffs.on_leader_moved(
                        conn, session_id, leader["agent_id"], picked, {"kind": "leader_lost"}
                    )
                    leader = await _leader(conn, session_id)
            elif leader["unready_since"] is None:
                await conn.execute(
                    "UPDATE session_leaders SET unready_since = now() WHERE session_id = %s",
                    (session_id,),
                )

        return change
