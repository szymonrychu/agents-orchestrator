"""sessions table repository. The api writes; the reconciler uses set_status and purge."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from agents_orchestrator.db import hooks, leadership, session_messaging
from agents_orchestrator.db.eligibility import ELIGIBLE, background_busy
from agents_orchestrator.db.pool import notify
from agents_orchestrator.db.projects import DEFAULT, UnknownProject
from agents_orchestrator.db.queue import SessionBeingDeleted, enqueue_command, enqueue_message
from agents_orchestrator.db.start_state import start_reason, start_state
from agents_orchestrator.inactivity import (
    NOTICE_AUTOCLOSE,
    NOTICE_CLOSE,
    NOTICE_REMINDER,
    autoclose_reason,
    close_reason,
)
from agents_orchestrator.runaway import NOTICE_PARKED, AgentWindow, Breach
from agents_orchestrator.spec import (
    SessionSpec,
    UsageState,
    load_stored_spec,
    validate_slug,
    without_legacy_backup,
)

CHANNEL = "session_changed"

log = logging.getLogger(__name__)


class SessionExists(Exception):
    """A session with this slug already has a row."""


class SessionNotFound(Exception):
    pass


class UsageHardLimit(Exception):
    """Keep session refused: the session is at the weekly hard limit."""


class ScaleRefused(Exception):
    """A replica change was refused; `code` is one of session_deleting, not_leader,
    static_session, out_of_range, leader_would_leave (the leader would leave and no ready
    agent that stays can take over)."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(message or code)
        self.code = code


@dataclass(frozen=True)
class ScaleOutcome:
    session_id: uuid.UUID
    replicas: int
    previous_replicas: int
    max_replicas: int


@dataclass(frozen=True)
class Session:
    id: uuid.UUID
    slug: str
    spec: SessionSpec
    generation: int
    observed_generation: int
    desired: str
    status: dict[str, Any]
    created_at: datetime
    preset_id: uuid.UUID | None = None
    preset_name: str | None = None
    created_by_service: str | None = None
    # the vault pins by env name, taken at create: {secret, key, version} or {value}; a session
    # created before migration 0041 may still hold legacy pins, a ps-* Secret name (str)
    secret_versions: dict[str, Any] = field(default_factory=dict)
    # the superleader session that created it through the admin routes
    created_by_session: uuid.UUID | None = None
    # a pending self-close request from the session's leader (hive-self-close); the api sets and
    # clears it, the autoclose sweeper acts on it once the session is idle
    close_requested_at: datetime | None = None
    close_reason: str | None = None
    labels: list[str] = field(default_factory=list)
    # inactivity limits: the api-written quiet-clock stamp, when the reminder went out, who asked
    # for the close ('self' or 'inactivity') and when an inactivity close is forced
    last_update_at: datetime | None = None
    # the user-authored message clock (written only by the api); null = never
    last_user_message_at: datetime | None = None
    inactivity_reminded_at: datetime | None = None
    close_kind: str | None = None
    close_deadline_at: datetime | None = None
    # when the autoclose lifetime was last asked; a kept session gets a full lifetime from it
    autoclose_asked_at: datetime | None = None
    # set by a forced discard (DELETE ...?force=true): owed pre-discard hooks are abandoned
    discard_forced_at: datetime | None = None
    # the project it belongs to (projects.slug); moved by set_project, never by a spec change
    project: str = DEFAULT
    # the other projects it fully belongs to (T-120), sorted; set by set_extra_projects, read
    # live per request like `project`
    extra_projects: tuple[str, ...] = ()
    # the runaway guard's park (T-224): when and why the session was parked, whether the owner
    # notice task was posted for this park, and when a resume last reset the guard windows
    parked_at: datetime | None = None
    parked_reason: str | None = None
    parked_detail: dict[str, Any] | None = None
    park_notified_at: datetime | None = None
    guard_reset_at: datetime | None = None
    # where the session stands against the weekly usage limits: ok, soft or hard
    usage_state: UsageState = "ok"
    # the create-time origin of each overridden spec field, {field: {value, origin}} (S-128);
    # never rewritten by a live spec edit; null = no overrides
    overrides: dict[str, Any] | None = None

    @property
    def projects(self) -> tuple[str, ...]:
        """Every project of the session, its home project first."""
        return (self.project, *self.extra_projects)


@dataclass(frozen=True)
class CloseOutcome:
    session: Session
    already: bool  # a request was already pending: it is returned unchanged


def _from_row(row: dict[str, Any]) -> Session:
    return Session(
        id=row["id"],
        slug=row["slug"],
        spec=load_stored_spec(row["spec"], row["secret_versions"]),
        generation=row["generation"],
        observed_generation=row["observed_generation"],
        desired=row["desired"],
        status=row["status"],
        created_at=row["created_at"],
        preset_id=row["preset_id"],
        preset_name=row["preset_name"],
        created_by_service=row["created_by_service"],
        secret_versions=row["secret_versions"] or {},
        created_by_session=row["created_by_session"],
        close_requested_at=row["close_requested_at"],
        close_reason=row["close_reason"],
        labels=row["labels"],
        last_update_at=row["last_update_at"],
        last_user_message_at=row["last_user_message_at"],
        inactivity_reminded_at=row["inactivity_reminded_at"],
        close_kind=row["close_kind"],
        close_deadline_at=row["close_deadline_at"],
        autoclose_asked_at=row["autoclose_asked_at"],
        discard_forced_at=row["discard_forced_at"],
        project=row["project"],
        extra_projects=tuple(row["extra_projects"]),
        parked_at=row["parked_at"],
        parked_reason=row["parked_reason"],
        parked_detail=row["parked_detail"],
        park_notified_at=row["park_notified_at"],
        guard_reset_at=row["guard_reset_at"],
        usage_state=row["usage_state"],
        overrides=row["overrides"],
    )


def _dump(spec: SessionSpec) -> Jsonb:
    return Jsonb(spec.model_dump(mode="json", exclude_none=True))


async def _fetch(conn: psycopg.AsyncConnection, query: str, params: tuple) -> list[Session]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return [_from_row(r) for r in await cur.fetchall()]


async def _notify(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> None:
    await notify(conn, CHANNEL, {"session_id": str(session_id)})


async def create(
    conn: psycopg.AsyncConnection,
    slug: str,
    spec: SessionSpec,
    preset_id: uuid.UUID | None = None,
    preset_name: str | None = None,
    created_by_service: str | None = None,
    secret_versions: dict[str, Any] | None = None,
    created_by_session: uuid.UUID | None = None,
    labels: list[str] | None = None,
    project: str = DEFAULT,
    session_id: uuid.UUID | None = None,
    extra_projects: list[str] | None = None,
    overrides: dict[str, Any] | None = None,
) -> Session:
    validate_slug(slug)
    try:
        async with conn.transaction():
            rows = await _fetch(
                conn,
                "INSERT INTO sessions (id, slug, spec, preset_id, preset_name, created_by_service,"
                " secret_versions, created_by_session, labels, project, extra_projects,"
                " overrides) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING *",
                (
                    session_id or uuid.uuid4(),
                    slug,
                    _dump(spec),
                    preset_id,
                    preset_name,
                    created_by_service,
                    Jsonb(secret_versions) if secret_versions else None,
                    created_by_session,
                    labels or [],
                    project,
                    sorted(set(extra_projects or [])),
                    Jsonb(overrides) if overrides else None,
                ),
            )
            await _notify(conn, rows[0].id)
    except psycopg.errors.UniqueViolation:
        raise SessionExists(slug) from None
    return rows[0]


async def get(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session | None:
    rows = await _fetch(conn, "SELECT * FROM sessions WHERE id = %s", (session_id,))
    return rows[0] if rows else None


async def get_for_update(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session | None:
    """The session row locked in the caller's transaction (the reconciler's status write).

    FOR NO KEY UPDATE: the write only changes non-key columns, so rows referencing the session
    (agents, events) can still be inserted meanwhile.
    """
    rows = await _fetch(
        conn, "SELECT * FROM sessions WHERE id = %s FOR NO KEY UPDATE", (session_id,)
    )
    return rows[0] if rows else None


async def get_stored(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID
) -> tuple[Session, dict[str, Any]] | None:
    """The session and its spec JSONB as stored, without the removed `backup` key (the `expected`
    of `replace_spec`, which compares the same way)."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM sessions WHERE id = %s", (session_id,))
        row = await cur.fetchone()
    return None if row is None else (_from_row(row), without_legacy_backup(row["spec"]))


async def get_by_slug(
    conn: psycopg.AsyncConnection, slug: str, *, lock: bool = False
) -> Session | None:
    """With `lock`, the row FOR UPDATE inside the caller's transaction."""
    tail = " FOR UPDATE" if lock else ""
    rows = await _fetch(conn, f"SELECT * FROM sessions WHERE slug = %s{tail}", (slug,))
    return rows[0] if rows else None


async def has_work(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> bool:
    """True while the session runs work or is still starting: a live agent is busy, in a turn,
    has a fresh background subagent or is not ready yet without a recorded start failure, no
    agent was ever observed (just created), a message is queued, dispatching or verifying, or its
    init runs. An idle session, or a finished one (agents seen, none live left), has none."""
    async with conn.cursor() as cur:
        await cur.execute(
            f"""SELECT EXISTS (
                    SELECT 1 FROM agents a JOIN agent_status st ON st.agent_id = a.id
                    WHERE a.session_id = %(id)s AND a.gone_at IS NULL
                      AND (st.state = 'busy' OR st.current_turn_id IS NOT NULL
                           OR {background_busy("st")}))
                OR EXISTS (
                    SELECT 1 FROM agents a
                    WHERE a.session_id = %(id)s AND a.gone_at IS NULL AND NOT a.ready
                      AND a.start_failure IS NULL)
                OR NOT EXISTS (SELECT 1 FROM agents a WHERE a.session_id = %(id)s)
                OR EXISTS (
                    SELECT 1 FROM messages m
                    WHERE m.session_id = %(id)s
                      AND m.status IN ('queued', 'dispatching', 'verifying'))
                OR EXISTS (
                    SELECT 1 FROM sessions s
                    WHERE s.id = %(id)s AND s.status->'init'->>'state' = 'running')""",
            {"id": session_id},
        )
        row = await cur.fetchone()
    return bool(row and row[0])


@dataclass(frozen=True)
class SelfRestartClaim:
    claimed: bool
    retry_after: int  # whole seconds until the next claim can win; 0 when claimed


async def claim_self_restart(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, cooldown_seconds: int
) -> SelfRestartClaim:
    """Claim the session's self-restart slot: exactly one concurrent caller wins, and none
    again until `cooldown_seconds` have passed since the last winner."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "UPDATE sessions SET last_self_restart_at = now() WHERE id = %(id)s"
            " AND (last_self_restart_at IS NULL"
            "      OR last_self_restart_at <= now() - make_interval(secs => %(cd)s))"
            " RETURNING id",
            {"id": session_id, "cd": cooldown_seconds},
        )
        if await cur.fetchone() is not None:
            return SelfRestartClaim(True, 0)
        await cur.execute(
            "SELECT ceil(extract(epoch FROM last_self_restart_at + make_interval(secs => %(cd)s)"
            " - now())) AS wait FROM sessions WHERE id = %(id)s",
            {"id": session_id, "cd": cooldown_seconds},
        )
        row = await cur.fetchone()
    if row is None:
        raise SessionNotFound(str(session_id))
    return SelfRestartClaim(False, max(1, int(row["wait"])))


_SUPERLEADER = "COALESCE((spec->>'session_messaging')::boolean, false)"


async def list_sessions(
    conn: psycopg.AsyncConnection,
    *,
    labels: list[str] | None = None,
    project: str | None = None,
    slug: str | None = None,
    superleaders: bool = False,
    projects: tuple[str, ...] | None = None,
) -> list[Session]:
    """Every session, narrowed by each filter given (they combine): `labels` keeps live (not
    being deleted) sessions sharing any; `project` keeps that project's sessions, plus every
    superleader session with `superleaders`; `slug` is an exact match; `projects` keeps the
    sessions that belong (home or extra) to any of them."""
    where: list[str] = []
    params: list[Any] = []
    if projects is not None:
        where.append("(project = ANY(%s) OR extra_projects && %s::text[])")
        params.extend([list(projects), list(projects)])
    if labels:
        where.append("labels && %s::text[] AND desired = 'active'")
        params.append(labels)
    if project is not None:
        where.append(f"(project = %s OR {_SUPERLEADER})" if superleaders else "project = %s")
        params.append(project)
    if slug is not None:
        where.append("slug = %s")
        params.append(slug)
    clause = " WHERE " + " AND ".join(where) if where else ""
    return await _fetch(
        conn, f"SELECT * FROM sessions{clause} ORDER BY created_at, slug", tuple(params)
    )


async def set_labels(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, labels: list[str]
) -> Session:
    """Replace the session's labels. They are not part of the spec: no generation bump."""
    rows = await _fetch(
        conn, "UPDATE sessions SET labels = %s WHERE id = %s RETURNING *", (labels, session_id)
    )
    if not rows:
        raise SessionNotFound(str(session_id))
    return rows[0]


async def set_project(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, project: str
) -> Session:
    """Move the session to another project. Not part of the spec: no generation bump and no
    NOTIFY (nothing in the pod changes; scope is read live per request). Raises
    SessionNotFound, SessionBeingDeleted, or UnknownProject for a slug with no row."""
    try:
        async with conn.transaction():
            await _lock_row(conn, session_id)
            rows = await _fetch(
                conn,
                "UPDATE sessions SET project = %s,"
                " extra_projects = array_remove(extra_projects, %s) WHERE id = %s RETURNING *",
                (project, project, session_id),
            )
    except psycopg.errors.ForeignKeyViolation:
        raise UnknownProject(project) from None
    return rows[0]


async def set_extra_projects(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, projects: list[str]
) -> Session:
    """Replace the session's extra projects (stored sorted and distinct). Like `set_project`:
    no generation bump and no NOTIFY, scope is read live per request. The caller validates the
    slugs (`api.project_grants`). Raises SessionNotFound or SessionBeingDeleted."""
    async with conn.transaction():
        await _lock_row(conn, session_id)
        rows = await _fetch(
            conn,
            "UPDATE sessions SET extra_projects = %s WHERE id = %s RETURNING *",
            (sorted(set(projects)), session_id),
        )
    return rows[0]


@dataclass(frozen=True)
class MessagingPeer:
    slug: str
    preset_name: str | None
    superleader: bool
    leader_present: bool
    start_state: str
    start_reason: str | None


# Active sessions other than the caller's, with whether a not-gone agent holds the leader row
# and whether any not-gone agent exists; the hive rule picks which one is "leader present".
_PEERS = """
SELECT c.*,
       EXISTS (SELECT 1 FROM session_leaders l JOIN agents a ON a.id = l.agent_id
               WHERE l.session_id = c.id AND a.gone_at IS NULL) AS live_leader,
       EXISTS (SELECT 1 FROM agents a
               WHERE a.session_id = c.id AND a.gone_at IS NULL) AS live_agent,
       (SELECT count(*) FROM agents a
         WHERE a.session_id = c.id AND a.gone_at IS NULL AND a.ready) AS ready_agents,
       coalesce((SELECT jsonb_agg(jsonb_build_object('pod', a.pod_name) || a.start_failure
                                  ORDER BY a.ordinal)
                 FROM agents a WHERE a.session_id = c.id AND a.gone_at IS NULL
                   AND a.start_failure IS NOT NULL), '[]'::jsonb) AS start_failures
FROM sessions c
WHERE c.desired = 'active' AND c.id <> %(caller)s
  AND (%(projects)s::text[] IS NULL OR c.project = ANY(%(projects)s)
       OR c.extra_projects && %(projects)s::text[]
       OR COALESCE((c.spec->>'session_messaging')::boolean, false))
ORDER BY c.slug
"""


async def list_messaging_peers(
    conn: psycopg.AsyncConnection,
    caller_session_id: uuid.UUID,
    *,
    projects: tuple[str, ...] | None,
) -> list[MessagingPeer]:
    """The sessions the caller may message (D6, D7, projects Q5 C, T-120 Q5), ordered by slug:
    every other active session with `projects` None (a superleader caller), else the other
    active sessions that belong (home or extra) to any of `projects`, plus every active
    superleader session."""
    params = {"caller": caller_session_id, "projects": None if projects is None else list(projects)}
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_PEERS, params)
        rows = await cur.fetchall()
    out = []
    for row in rows:
        spec = _from_row(row).spec
        superleader = bool(spec.session_messaging)
        failures = row["start_failures"]
        state = start_state(row["ready_agents"], failures)
        out.append(
            MessagingPeer(
                start_state=state,
                start_reason=start_reason(
                    state, failures, str(_from_row(row).status.get("message") or "")
                ),
                slug=row["slug"],
                preset_name=row["preset_name"],
                superleader=superleader,
                leader_present=row["live_leader"] if spec.hive else row["live_agent"],
            )
        )
    return out


async def count_active(conn: psycopg.AsyncConnection) -> int:
    cur = await conn.execute("SELECT count(*) FROM sessions")
    return (await cur.fetchone())[0]


async def request_delete(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, *, force: bool = False
) -> tuple[Session, list[session_messaging.Unhandled]]:
    """Flip the session to deleting (a no-op when it already is). `force` also stamps
    `discard_forced_at` (kept once set), on an active session and on one already deleting, so
    the reconciler abandons the owed pre-discard hooks instead of retrying them.
    Returns the session and, on the flip from active only, its unanswered inbound session
    messages (`unhandled_inbound`, read in the flip's transaction). The caller queues their
    `session_closed` notices (`session_messaging.notify_unanswered`, decision 1027) strictly
    after its outermost transaction commits: the flip holds this row FOR UPDATE and a notice
    share-locks the requester's row, so two sessions flipping toward each other would
    deadlock."""
    stamp = "discard_forced_at = coalesce(discard_forced_at, now())"
    async with conn.transaction():
        rows = await _fetch(
            conn,
            "UPDATE sessions SET desired = 'deleting', generation = generation + 1"
            f"{', ' + stamp if force else ''} WHERE id = %s AND desired = 'active' RETURNING *",
            (session_id,),
        )
        unanswered = await session_messaging.unhandled_inbound(conn, session_id) if rows else []
        if not rows and force:
            rows = await _fetch(
                conn, f"UPDATE sessions SET {stamp} WHERE id = %s RETURNING *", (session_id,)
            )
        if rows:
            await _notify(conn, session_id)
    if rows:
        return rows[0], unanswered
    existing = await get(conn, session_id)
    if existing is None:
        raise SessionNotFound(str(session_id))
    return existing, []


async def _lock_row(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> dict[str, Any]:
    """Lock the session row FOR UPDATE inside the caller's transaction; the row must exist and
    be active. Returns the row as stored."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
        row = await cur.fetchone()
    if row is None:
        raise SessionNotFound(str(session_id))
    if row["desired"] != "active":
        raise SessionBeingDeleted(str(session_id))
    return row


async def _lock_active(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session:
    return _from_row(await _lock_row(conn, session_id))


async def lock_active(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session:
    """The session row FOR UPDATE in the caller's transaction (a grant apply or revoke); raises
    SessionNotFound or SessionBeingDeleted."""
    return await _lock_active(conn, session_id)


def log_close(session_id: uuid.UUID, *, close_kind: str, reason: str | None, step: str) -> None:
    """The one structured line of every close step: `step` is ask, arm, request, cancel or
    discard."""
    log.info(
        "session close: %s close_kind=%s step=%s reason=%s",
        session_id,
        close_kind,
        step,
        reason,
        extra={
            "fields": {
                "event": "session_close",
                "session_id": str(session_id),
                "close_kind": close_kind,
                "close_reason": reason,
                "step": step,
            }
        },
    )


CLOSE_KINDS = ("self", "inactivity", "autoclose", "usage")
# Closes the orchestrator asks for: the agent answers with a self-close. The inactivity and
# autoclose fallback discards only once the answer window passed and the session is idle; a usage
# close (the weekly hard limit) is forceful once its deadline, armed from the notice ACK, passed.
ASKED_CLOSE_KINDS = ("inactivity", "autoclose", "usage")


async def request_close(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, reason: str, *, kind: str = "self"
) -> CloseOutcome:
    """Record a request to close the session once idle, by its leader (`kind` 'self') or the
    orchestrator ('inactivity', 'autoclose', 'usage'). The first request wins: a pending one is
    returned unchanged (`already`) and its clock is not reset, except that a self-close answers a
    pending orchestrator ask: it converts it to 'self' (the agent's reason, no deadline) and is not
    `already`. Raises ValueError for any other `kind`."""
    if kind not in CLOSE_KINDS:
        raise ValueError(f"unknown close kind {kind!r}, expected one of {CLOSE_KINDS}")
    async with conn.transaction():
        existing = await _lock_active(conn, session_id)
        if existing.close_requested_at is not None:
            if kind != "self" or existing.close_kind not in ASKED_CLOSE_KINDS:
                return CloseOutcome(existing, True)
            rows = await _fetch(
                conn,
                "UPDATE sessions SET close_kind = 'self', close_reason = %s,"
                " close_deadline_at = NULL WHERE id = %s AND desired = 'active'"
                " AND close_kind IN ('inactivity', 'autoclose', 'usage') RETURNING *",
                (reason, session_id),
            )
        else:
            rows = await _fetch(
                conn,
                "UPDATE sessions SET close_requested_at = now(), close_reason = %s,"
                " close_kind = %s WHERE id = %s AND desired = 'active'"
                " AND close_requested_at IS NULL RETURNING *",
                (reason, kind, session_id),
            )
        await _notify(conn, session_id)
        log_close(session_id, close_kind=kind, reason=reason, step="request")
        return CloseOutcome(rows[0], False)


# Clears a pending close of any kind and restarts the quiet clock, so an inactivity close
# does not refire on the next poll.
CLEAR_CLOSE = (
    "close_requested_at = NULL, close_reason = NULL, close_kind = NULL,"
    " close_deadline_at = NULL, last_update_at = now()"
)


async def cancel_close(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session:
    """Clear a pending close request (the user's "Keep session") and restart the quiet clock;
    idempotent when none is pending (no write). Raises UsageHardLimit for a session at the weekly
    hard limit (`usage_state` 'hard'), whatever its close: only the usage sweep lifts it."""
    async with conn.transaction():
        existing = await _lock_active(conn, session_id)
        if existing.usage_state == "hard":
            raise UsageHardLimit
        if existing.close_requested_at is None:
            return existing
        rows = await _fetch(
            conn,
            f"UPDATE sessions SET {CLEAR_CLOSE} WHERE id = %s AND desired = 'active' RETURNING *",
            (session_id,),
        )
        await _notify(conn, session_id)
        log_close(
            session_id,
            close_kind=existing.close_kind or "self",
            reason="kept by user",
            step="cancel",
        )
        return rows[0]


# ---------------------------------------------------------------- runaway park (T-224)


@dataclass(frozen=True)
class ParkOutcome:
    parked: bool
    interrupts: int
    message_id: int | None


# Live agents of the session with a turn running: the park interrupts each of them.
_BUSY_AGENTS = """
SELECT a.id FROM agents a JOIN agent_status s ON s.agent_id = a.id
WHERE a.session_id = %s AND a.gone_at IS NULL AND s.current_turn_id IS NOT NULL
ORDER BY a.id
"""


async def park(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    reason: str,
    detail: Mapping[str, Any],
    notice: str,
) -> ParkOutcome:
    """Park an active, unparked session: set the park columns (status-guarded, so a second park
    is a no-op), queue the `runaway_parked` notice (held by the claim until resume) and an
    `interrupt` for every live agent with a running turn."""
    async with conn.transaction():
        rows = await _fetch(
            conn,
            "UPDATE sessions SET parked_at = now(), parked_reason = %s, parked_detail = %s,"
            " park_notified_at = NULL"
            " WHERE id = %s AND desired = 'active' AND parked_at IS NULL RETURNING *",
            (reason, Jsonb(dict(detail)), session_id),
        )
        if not rows:
            return ParkOutcome(False, 0, None)
        message_id = await enqueue_message(
            conn, session_id, notice, lane="regular", notice=NOTICE_PARKED
        )
        async with conn.cursor() as cur:
            await cur.execute(_BUSY_AGENTS, (session_id,))
            agents = [r[0] for r in await cur.fetchall()]
        for agent_id in agents:
            await enqueue_command(conn, agent_id, "interrupt")
        await _notify(conn, session_id)
        return ParkOutcome(True, len(agents), message_id)


async def resume(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> Session:
    """Clear the park and stamp `guard_reset_at` (the guard windows restart from it); idempotent
    when the session is not parked (no write). Raises SessionNotFound, SessionBeingDeleted."""
    async with conn.transaction():
        existing = await _lock_active(conn, session_id)
        if existing.parked_at is None:
            return existing
        rows = await _fetch(
            conn,
            "UPDATE sessions SET parked_at = NULL, parked_reason = NULL, parked_detail = NULL,"
            " park_notified_at = NULL, guard_reset_at = now()"
            " WHERE id = %s AND desired = 'active' RETURNING *",
            (session_id,),
        )
        await _notify(conn, session_id)
        return rows[0]


async def interrupt_parked(conn: psycopg.AsyncConnection) -> list[uuid.UUID]:
    """Queue an `interrupt` for every live agent of a parked active session that runs a turn and
    has none queued or running: `peer` and `agent` origin turns never pass the claim."""
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT a.id FROM agents a"
                " JOIN agent_status s ON s.agent_id = a.id"
                " JOIN sessions c ON c.id = a.session_id"
                " WHERE c.parked_at IS NOT NULL AND c.desired = 'active'"
                " AND a.gone_at IS NULL AND s.current_turn_id IS NOT NULL"
                " AND NOT EXISTS (SELECT 1 FROM commands m WHERE m.agent_id = a.id"
                "  AND m.kind = 'interrupt' AND m.status IN ('queued', 'running'))"
                " ORDER BY a.id"
            )
            agents = [r[0] for r in await cur.fetchall()]
        for agent_id in agents:
            await enqueue_command(conn, agent_id, "interrupt")
        return agents


_GUARD_WINDOWS = """
SELECT a.id, a.pod_name,
  CASE WHEN {valid} THEN st.guard_window_at END AS window_at,
  CASE WHEN {valid} THEN st.guard_turns ELSE 0 END AS turns,
  CASE WHEN {valid} THEN st.guard_tokens ELSE 0 END AS tokens,
  CASE WHEN {valid} AND st.guard_stop_loop_at >= coalesce(s.guard_reset_at, '-infinity')
       THEN st.guard_stop_loop_at END AS stop_loop_at
FROM agents a JOIN sessions s ON s.id = a.session_id
LEFT JOIN agent_status st ON st.agent_id = a.id
WHERE a.session_id = %s AND a.gone_at IS NULL
ORDER BY a.pod_name, a.id
""".format(
    valid="(st.guard_window_at IS NOT NULL"
    " AND st.guard_window_at >= coalesce(s.guard_reset_at, '-infinity'))"
)


async def guard_windows(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> list[AgentWindow]:
    """The task window of every live agent, by pod name. A window older than the session's last
    resume reads as empty (the ingester restarts it lazily); a Stop-loop trip counts only inside
    the live window."""
    async with conn.cursor() as cur:
        await cur.execute(_GUARD_WINDOWS, (session_id,))
        return [AgentWindow(*row) for row in await cur.fetchall()]


async def park_breaching(
    conn: psycopg.AsyncConnection,
    decide: Callable[[Session, list[AgentWindow]], tuple[Breach, str] | None],
) -> list[uuid.UUID]:
    """Park every active, unparked session `decide` flags. Each candidate is decided in its own
    transaction under a row lock, so a concurrent sweep re-reads it parked and skips it."""
    async with conn.cursor() as cur:
        await cur.execute(
            "SELECT id FROM sessions WHERE desired = 'active' AND parked_at IS NULL"
            " ORDER BY created_at, id"
        )
        candidates = [r[0] for r in await cur.fetchall()]
    parked: list[uuid.UUID] = []
    for session_id in candidates:
        async with conn.transaction():
            found = await _fetch(
                conn,
                "SELECT * FROM sessions WHERE id = %s AND desired = 'active'"
                " AND parked_at IS NULL FOR UPDATE",
                (session_id,),
            )
            if not found:
                continue
            decision = decide(found[0], await guard_windows(conn, session_id))
            if decision is None:
                continue
            b, notice = decision
            outcome = await park(conn, session_id, b.reason, b.detail(), notice)
            if outcome.parked:
                parked.append(session_id)
    return parked


async def mark_park_notified(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, parked_at: datetime
) -> bool:
    """Record that the owner notice for this park went out; guarded by `parked_at`, so a notice
    for an older park never marks a newer one."""
    cur = await conn.execute(
        "UPDATE sessions SET park_notified_at = now()"
        " WHERE id = %s AND parked_at = %s AND park_notified_at IS NULL",
        (session_id, parked_at),
    )
    return cur.rowcount == 1


async def unnotified_parks(conn: psycopg.AsyncConnection) -> list[Session]:
    """Parked active sessions whose owner notice has not gone out yet, oldest park first."""
    return await _fetch(
        conn,
        "SELECT * FROM sessions WHERE desired = 'active' AND parked_at IS NOT NULL"
        " AND park_notified_at IS NULL ORDER BY parked_at, id",
        (),
    )


async def touch_update(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> None:
    """Count a user-visible update by an agent (a chat post, a taskboard write): stamp
    `last_update_at`. No NOTIFY and no generation bump: nothing reacts to it. A deleting or
    unknown session is left alone."""
    await conn.execute(
        "UPDATE sessions SET last_update_at = now() WHERE id = %s AND desired = 'active'",
        (session_id,),
    )


async def mark_user_message(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> None:
    """Stamp `last_user_message_at`: the user-authored message clock. Written only by the api, in
    the transaction that enqueues the message (that enqueue already NOTIFYs `status`), so no
    NOTIFY and no generation bump here. A deleting or unknown session is left alone."""
    await conn.execute(
        "UPDATE sessions SET last_user_message_at = now() WHERE id = %s AND desired = 'active'",
        (session_id,),
    )


def quiet_clock_sql(alias: str) -> str:
    """SQL expression for the last user-visible update of session `alias` (spec 3.2): the
    latest of its creation, the api-written `last_update_at`, the newest inbound message that is
    not an orchestrator notice (user, trigger, connector or peer session), the completion of a
    turn that carried such a message, the newest message the session sent to another session,
    the newest tool or subagent event of its agents (`agent_status.activity_at`), and now while
    a live agent has a running background subagent. Turns that carried only a notice do not
    count."""
    inbound = (
        f"qm.session_id = {alias}.id AND qm.notice IS NULL"
        f" AND qm.sender_session_id IS DISTINCT FROM {alias}.id"
    )
    return (
        f"GREATEST({alias}.created_at, {alias}.last_update_at,"
        f" (SELECT max(qm.created_at) FROM messages qm WHERE {inbound}),"
        " (SELECT max(qt.completed_at) FROM messages qm JOIN turns qt ON qt.turn_id = qm.turn_id"
        f"  WHERE {inbound}),"
        f" (SELECT max(qm.created_at) FROM messages qm WHERE qm.sender_session_id = {alias}.id),"
        " (SELECT max(st.activity_at) FROM agents a JOIN agent_status st ON st.agent_id = a.id"
        f"  WHERE a.session_id = {alias}.id),"
        " CASE WHEN EXISTS (SELECT 1 FROM agents a JOIN agent_status st ON st.agent_id = a.id"
        f"  WHERE a.session_id = {alias}.id AND a.gone_at IS NULL AND {background_busy('st')})"
        " THEN now() END)"
    )


# Sessions joined to their quiet clock `q.quiet`.
_QUIET_FROM = f"sessions s CROSS JOIN LATERAL (SELECT {quiet_clock_sql('s')} AS quiet) q"
# Active, not a superleader (exempt, spec 3.1) and no close pending.
_LIMITED = (
    "s.desired = 'active' AND s.close_requested_at IS NULL"
    " AND COALESCE((s.spec->>'session_messaging')::boolean, false) = false"
)
_REMINDER = "COALESCE((s.spec->'inactivity'->>'reminder_seconds')::int, %(reminder_default)s)"
_CLOSE = "COALESCE((s.spec->'inactivity'->>'close_seconds')::int, %(close_default)s)"
_REMIND_PREDICATE = f"""
    {_LIMITED}
    AND {_REMINDER} > 0
    AND q.quiet + make_interval(secs => {_REMINDER}) <= now()
    AND (s.inactivity_reminded_at IS NULL OR s.inactivity_reminded_at < q.quiet)
    AND NOT EXISTS (
        SELECT 1 FROM agents a JOIN agent_status st ON st.agent_id = a.id
        WHERE a.session_id = s.id AND a.gone_at IS NULL AND st.waiting_since IS NOT NULL)
"""
_CLOSE_PREDICATE = f"""
    {_LIMITED}
    AND {_CLOSE} > 0
    AND q.quiet + make_interval(secs => {_CLOSE}) <= now()
"""
# An inactivity close is cancelled by the agent's own user-visible update after the request
# (`last_update_at`), by tool or subagent activity after it (`agent_status.activity_at`, the same
# signal the quiet clock counts) or by an inbound message that is not a notice and came after it:
# created after it, or queued behind its close notice (a message whose transaction began before
# the close and waited on the row lock carries an earlier `created_at`, but a later id than the
# notice inserted under that lock). An autoclose is a lifetime: only Keep session or a self-close
# ends it.
_INACTIVITY_CLOSE_CANCELLED = """
    s.close_kind = 'inactivity' AND (
        s.last_update_at > s.close_requested_at
        OR EXISTS (
            SELECT 1 FROM agents ca JOIN agent_status cst ON cst.agent_id = ca.id
            WHERE ca.session_id = s.id AND cst.activity_at > s.close_requested_at)
        OR EXISTS (
            SELECT 1 FROM messages cm
            WHERE cm.session_id = s.id AND cm.notice IS NULL
              AND cm.sender_session_id IS DISTINCT FROM s.id
              AND (cm.created_at > s.close_requested_at
                   OR cm.id > (SELECT max(n.id) FROM messages n
                               WHERE n.session_id = s.id AND n.notice = 'inactivity_close'))))
"""
_RELEASE_PREDICATE = f"s.desired = 'active' AND {_INACTIVITY_CLOSE_CANCELLED}"
_FLIP = (
    "UPDATE sessions SET desired = 'deleting', generation = generation + 1"
    " WHERE id = %s AND desired = 'active'"
)


async def _sweep_each(
    conn: psycopg.AsyncConnection,
    source: str,
    predicate: str,
    params: dict[str, Any],
    columns: str,
    act: Callable[[uuid.UUID, dict[str, Any]], Awaitable[str | None]],
    committed: Callable[[uuid.UUID], Awaitable[None]] | None = None,
) -> list[uuid.UUID]:
    """Run `act` on every session of `source` matching `predicate`; returns those it ran on.

    Per candidate, in its own transaction: lock the session row first, then re-evaluate the
    predicate in a fresh statement (selecting `columns`) and call `act(id, row)` only when it
    still holds; `act` writes and returns the line logged after the commit ("" when it logged
    the step itself), or None when its
    own status-guarded write matched no row (nothing was done). `enqueue_message`
    takes the same row lock (FOR SHARE) before inserting, so a message committed first is seen
    by the re-check, and one arriving later waits for the commit. `committed(id)` runs right
    after each acted candidate's own commit, outside its row lock."""
    async with conn.transaction():
        cur = await conn.execute(f"SELECT s.id FROM {source} WHERE {predicate}", params)
        candidates = [row[0] for row in await cur.fetchall()]
    done: list[uuid.UUID] = []
    for session_id in candidates:
        line = None
        async with conn.transaction():
            await conn.execute("SELECT 1 FROM sessions WHERE id = %s FOR UPDATE", (session_id,))
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    f"SELECT {columns} FROM {source} WHERE s.id = %(id)s AND {predicate}",
                    {**params, "id": session_id},
                )
                row = await cur.fetchone()
            if row is not None:
                line = await act(session_id, row)
                if line is not None:
                    await _notify(conn, session_id)
        if line is not None:
            if line:
                log.info("%s", line)
            done.append(session_id)
            if committed is not None:
                await committed(session_id)
    return done


async def release_inactive_close(conn: psycopg.AsyncConnection) -> list[uuid.UUID]:
    """Cancel inactivity closes that an inbound message or the agent's own update answered, like
    `cancel_close`: the close fields are cleared and the quiet clock restarts. A self-close and
    an autoclose are never released this way."""

    async def release(session_id: uuid.UUID, _: dict[str, Any]) -> str | None:
        cur = await conn.execute(
            f"UPDATE sessions SET {CLEAR_CLOSE}"
            " WHERE id = %s AND desired = 'active' AND close_kind = 'inactivity'",
            (session_id,),
        )
        if cur.rowcount == 0:
            return None
        log_close(session_id, close_kind="inactivity", reason="answered", step="cancel")
        return ""

    return await _sweep_each(conn, "sessions s", _RELEASE_PREDICATE, {}, "s.id", release)


async def _ask_close(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    *,
    kind: str,
    reason: str,
    handoff_seconds: int,
    extra_set: str = "",
) -> Session | None:
    """Status-guarded write of an orchestrator close ask: the request, the kind, the reason and
    the deadline `handoff_seconds` away (the answer window). None when the session is no longer
    active or already has a close pending. The caller composes the notice from the returned row
    and enqueues it in the same transaction."""
    rows = await _fetch(
        conn,
        "UPDATE sessions SET close_requested_at = now(), close_kind = %s, close_reason = %s,"
        f" close_deadline_at = now() + make_interval(secs => %s){extra_set}"
        " WHERE id = %s AND desired = 'active' AND close_requested_at IS NULL RETURNING *",
        (kind, reason, handoff_seconds, session_id),
    )
    if not rows:
        return None
    log_close(session_id, close_kind=kind, reason=reason, step="ask")
    return rows[0]


# Active, no close pending, and past one full lifetime since creation or the last ask.
_AUTOCLOSE_PREDICATE = """
    s.desired = 'active' AND s.close_requested_at IS NULL
    AND s.spec ? 'autoclose_after_seconds'
    AND GREATEST(s.created_at, s.autoclose_asked_at)
        + make_interval(secs => (s.spec->>'autoclose_after_seconds')::int) <= now()
"""


async def ask_autoclose(
    conn: psycopg.AsyncConnection,
    handoff_seconds: int,
    compose: Callable[[Session, datetime], str],
) -> list[uuid.UUID]:
    """Ask sessions that reached their autoclose lifetime to close themselves: `close_kind`
    'autoclose', the reason, a deadline `handoff_seconds` away (the answer window),
    `autoclose_asked_at` (a kept session gets one more full lifetime from it) and the `autoclose`
    notice `compose(session, deadline)` to the leader, in one transaction. Nothing is flipped
    here: `discard_idle` is the fallback once the window passed and the session is idle."""

    async def ask(session_id: uuid.UUID, row: dict[str, Any]) -> str | None:
        session = await _ask_close(
            conn,
            session_id,
            kind="autoclose",
            reason=autoclose_reason(row["after"]),
            handoff_seconds=handoff_seconds,
            extra_set=", autoclose_asked_at = now()",
        )
        if session is None:
            return None
        assert session.close_deadline_at is not None
        text = compose(session, session.close_deadline_at)
        await enqueue_message(conn, session_id, text, lane="regular", notice=NOTICE_AUTOCLOSE)
        return ""

    columns = "(s.spec->>'autoclose_after_seconds')::int AS after"
    return await _sweep_each(conn, "sessions s", _AUTOCLOSE_PREDICATE, {}, columns, ask)


async def close_inactive(
    conn: psycopg.AsyncConnection,
    close_default: int,
    handoff_seconds: int,
    compose: Callable[[Session, datetime, datetime], str],
) -> list[uuid.UUID]:
    """Ask sessions quiet for their close limit to close themselves (spec 3.4): `close_kind`
    'inactivity', the reason, a deadline `handoff_seconds` away (the answer window), and the
    `inactivity_close` notice `compose(session, last_update, deadline)` to the leader, in one
    transaction. `discard_idle` is the fallback once the window passed and the session is idle."""

    async def close(session_id: uuid.UUID, row: dict[str, Any]) -> str | None:
        session = await _ask_close(
            conn,
            session_id,
            kind="inactivity",
            reason=close_reason(row["quiet_seconds"], row["close_seconds"]),
            handoff_seconds=handoff_seconds,
        )
        if session is None:
            return None
        assert session.close_deadline_at is not None
        text = compose(session, row["quiet"], session.close_deadline_at)
        await enqueue_message(conn, session_id, text, lane="regular", notice=NOTICE_CLOSE)
        return ""

    columns = (
        "q.quiet, floor(extract(epoch FROM now() - q.quiet))::int AS quiet_seconds,"
        f" {_CLOSE} AS close_seconds"
    )
    params = {"close_default": close_default}
    return await _sweep_each(conn, _QUIET_FROM, _CLOSE_PREDICATE, params, columns, close)


async def remind_inactive(
    conn: psycopg.AsyncConnection,
    reminder_default: int,
    compose: Callable[[Session, datetime, int], str],
) -> list[uuid.UUID]:
    """Remind sessions quiet for their reminder limit, once per quiet period (spec 3.3):
    `inactivity_reminded_at` and the `inactivity_reminder` notice
    `compose(session, last_update, live_agent_count)` to the leader, in one transaction. Never
    while an agent waits on a person, or while the reminder is off (0)."""

    async def remind(session_id: uuid.UUID, row: dict[str, Any]) -> str | None:
        rows = await _fetch(
            conn,
            "UPDATE sessions SET inactivity_reminded_at = now()"
            " WHERE id = %s AND desired = 'active' RETURNING *",
            (session_id,),
        )
        if not rows:
            return None
        [session] = rows
        text = compose(session, row["quiet"], row["pods"])
        await enqueue_message(conn, session_id, text, lane="regular", notice=NOTICE_REMINDER)
        return f"inactivity: session {session_id} reminded"

    columns = (
        "q.quiet, (SELECT count(*) FROM agents a"
        " WHERE a.session_id = s.id AND a.gone_at IS NULL)::int AS pods"
    )
    params = {"reminder_default": reminder_default}
    return await _sweep_each(conn, _QUIET_FROM, _REMIND_PREDICATE, params, columns, remind)


# A session is idle when it has at least one live agent, every live agent is idle with no turn
# and no attention, no message is queued, dispatching or verifying, and its init is not running.
# `idle_since` is the latest signal: creation, agent free_since and attention, turn start and
# end, message creation and dispatch, init start and finish, a close request and its deadline.
# The threshold is the `%(grace)s` parameter while a close is requested (self-close, inactivity or
# autoclose); a session with no close request has no threshold and is never discarded.
_IDLE_THRESHOLD = "CASE WHEN s.close_requested_at IS NOT NULL THEN %(grace)s::int END"
_IDLE_PREDICATE = f"""
    s.desired = 'active'
    AND {_IDLE_THRESHOLD} IS NOT NULL
    AND EXISTS (SELECT 1 FROM agents a WHERE a.session_id = s.id AND a.gone_at IS NULL)
    AND NOT EXISTS (
        SELECT 1 FROM agents a LEFT JOIN agent_status st ON st.agent_id = a.id
        WHERE a.session_id = s.id AND a.gone_at IS NULL
          AND (st.state IS DISTINCT FROM 'idle' OR st.current_turn_id IS NOT NULL
               OR st.waiting_since IS NOT NULL OR {background_busy("st")}))
    AND NOT EXISTS (
        SELECT 1 FROM messages m
        WHERE m.session_id = s.id AND m.status IN ('queued', 'dispatching', 'verifying'))
    AND COALESCE(s.status->'init'->>'state', '') <> 'running'
    AND GREATEST(
        s.created_at,
        (SELECT max(GREATEST(st.free_since, st.waiting_since))
           FROM agents a JOIN agent_status st ON st.agent_id = a.id WHERE a.session_id = s.id),
        (SELECT max(GREATEST(t.started_at, t.completed_at))
           FROM agents a JOIN turns t ON t.agent_id = a.id WHERE a.session_id = s.id),
        (SELECT max(GREATEST(m.created_at, m.dispatched_at))
           FROM messages m WHERE m.session_id = s.id),
        NULLIF(s.status->'init'->>'started_at', '')::timestamptz,
        NULLIF(s.status->'init'->>'finished_at', '')::timestamptz,
        s.close_requested_at,
        s.close_deadline_at
    ) + make_interval(secs => {_IDLE_THRESHOLD}) <= now()
"""


async def discard_idle(
    conn: psycopg.AsyncConnection, close_grace_seconds: int, start: hooks.Start | None = None
) -> list[uuid.UUID]:
    """Flip idle sessions to deleting (request_delete write): those with a pending close request
    that have been idle for `close_grace_seconds`. The only flip of every close kind. An asked
    close (inactivity, autoclose) also waits for its answer window (`close_deadline_at`), so a
    busy session is never flipped, however long it stays busy. An inactivity close answered by a
    message or an update is not flipped. A self-close (`close_kind` 'self') is forceful: it flips
    `close_grace_seconds` after the request regardless of activity, agents, messages or init. A
    usage close is forceful too, once its armed `close_deadline_at` passed; unarmed, it never
    flips.
    Locked and re-checked per candidate (`_sweep_each`): a message or a `cancel_close` committed
    first fails the re-check, and a message arriving after the flip is refused.
    The flip reads the unhandled inbound session messages; right after that candidate's commit
    each of their sender sessions gets one `session_closed` notice (decision 1027): outside the
    row lock, so two sessions flipping toward each other cannot deadlock, and before the next
    candidate, so a later candidate's failure cannot drop it. The session_stopped hooks on the
    flipped session fire at the same point (S-215)."""
    asked = (
        f"{_IDLE_PREDICATE} AND (s.close_deadline_at IS NULL OR s.close_deadline_at <= now())"
        f" AND (s.close_kind IS DISTINCT FROM 'inactivity' OR NOT ({_INACTIVITY_CLOSE_CANCELLED}))"
    )
    predicate = (
        "((s.close_kind = 'self' AND s.desired = 'active'"
        " AND s.close_requested_at + make_interval(secs => %(grace)s::int) <= now())"
        " OR (s.close_kind = 'usage' AND s.desired = 'active'"
        " AND s.close_deadline_at IS NOT NULL AND s.close_deadline_at <= now())"
        " OR (s.close_kind IS DISTINCT FROM 'self' AND s.close_kind IS DISTINCT FROM 'usage'"
        f" AND ({asked})))"
    )

    unanswered: dict[uuid.UUID, tuple[str, list[session_messaging.Unhandled]]] = {}
    closing: dict[uuid.UUID, str] = {}

    async def flip(session_id: uuid.UUID, row: dict[str, Any]) -> str:
        await conn.execute(_FLIP, (session_id,))
        log_close(
            session_id, close_kind=row["close_kind"], reason=row["close_reason"], step="discard"
        )
        unanswered[session_id] = (
            row["slug"],
            await session_messaging.unhandled_inbound(conn, session_id),
        )
        if row["close_kind"] != "self":  # a self close told the superleaders at its request
            closing[session_id] = f"{row['slug']} is closing: {row['close_reason']}"
        return ""

    async def tell(session_id: uuid.UUID) -> None:
        slug, pending = unanswered.pop(session_id)
        await session_messaging.notify_unanswered(conn, slug, pending)
        if text := closing.pop(session_id, None):
            await session_messaging.notify_superleaders(
                conn,
                text,
                notice=session_messaging.NOTICE_SESSION_CLOSED,
                exclude=[session_id],
            )
        await hooks.notify_stopped(conn, session_id, slug, start)

    params = {"grace": close_grace_seconds}
    return await _sweep_each(
        conn, "sessions s", predicate, params, "s.close_kind, s.close_reason, s.slug", flip, tell
    )


async def set_init_scripts(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    scripts: list[str],
    *,
    same_project_preset: bool = False,
) -> tuple[Session, bool]:
    """Write the init scripts to the session spec and to its source preset, in one transaction.

    No generation bump: the list is never rendered into pods. Lock order is sessions, then
    presets. With `same_project_preset` (an agent's edit, projects plan 3.3) the preset is
    written only when it is in one of the session's projects (home or extra, T-120), checked
    under the preset row lock, so the edit never reaches a preset that is or just moved to
    another project; then only the session is written. Returns the updated session and whether
    a preset row was written.
    """
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT desired, preset_id, project, extra_projects FROM sessions"
                " WHERE id = %s FOR UPDATE",
                (session_id,),
            )
            locked = await cur.fetchone()
        if locked is None:
            raise SessionNotFound(str(session_id))
        desired, preset_id, project, extra_projects = locked
        if desired == "deleting":
            raise SessionBeingDeleted(str(session_id))
        listed = Jsonb(scripts)
        rows = await _fetch(
            conn,
            "UPDATE sessions SET spec = jsonb_set(spec, '{init_scripts}', %s) WHERE id = %s"
            " RETURNING *",
            (listed, session_id),
        )
        preset_written = False
        if preset_id is not None:
            cur = await conn.execute(
                "SELECT project FROM presets WHERE id = %s FOR UPDATE", (preset_id,)
            )
            preset = await cur.fetchone()
            mine = (project, *extra_projects)
            if preset is not None and (not same_project_preset or preset[0] in mine):
                await conn.execute(
                    "UPDATE presets SET spec = jsonb_set(spec, '{init_scripts}', %s),"
                    " updated_at = now() WHERE id = %s",
                    (listed, preset_id),
                )
                preset_written = True
        await _notify(conn, session_id)
    return rows[0], preset_written


async def set_permission_mode(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, mode: str
) -> tuple[Session, bool]:
    """Write `spec.wrapper.permission_mode` to the session spec and its source preset.

    Same transaction and lock order as `set_init_scripts` (sessions, then presets). Unlike the
    init scripts the value is rendered into the pod config, so a changed value bumps the
    generation and the config hash rolls the pods through the normal Replacer path (idle pods
    restart, busy ones wait); an unchanged value bumps nothing. Returns the updated session and
    whether a preset row was written.
    """
    async with conn.transaction():
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT desired, preset_id FROM sessions WHERE id = %s FOR UPDATE", (session_id,)
            )
            locked = await cur.fetchone()
        if locked is None:
            raise SessionNotFound(str(session_id))
        desired, preset_id = locked
        if desired == "deleting":
            raise SessionBeingDeleted(str(session_id))
        patch = Jsonb({"permission_mode": mode})
        merge = (
            "jsonb_set(spec, '{wrapper}', CASE WHEN jsonb_typeof(spec->'wrapper') = 'object'"
            " THEN spec->'wrapper' ELSE '{}'::jsonb END || %s)"
        )
        rows = await _fetch(
            conn,
            f"UPDATE sessions SET spec = {merge},"
            " generation = generation + CASE WHEN spec #>> '{wrapper,permission_mode}'"
            " IS DISTINCT FROM %s THEN 1 ELSE 0 END WHERE id = %s RETURNING *",
            (patch, mode, session_id),
        )
        preset_written = False
        if preset_id is not None:
            cur = await conn.execute("SELECT 1 FROM presets WHERE id = %s FOR UPDATE", (preset_id,))
            if await cur.fetchone() is not None:
                await conn.execute(
                    f"UPDATE presets SET spec = {merge}, updated_at = now() WHERE id = %s",
                    (patch, preset_id),
                )
                preset_written = True
        await _notify(conn, session_id)
    return rows[0], preset_written


class SpecChanged(Exception):
    """The stored spec is no longer the one the caller validated against."""


@dataclass(frozen=True)
class LockedSession:
    spec: dict[str, Any]  # the stored JSONB, as stored
    preset_id: uuid.UUID | None
    secret_versions: dict[str, Any]


async def replace_spec(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    expected: dict[str, Any],
    spec: SessionSpec,
    recheck: Callable[[LockedSession], Awaitable[None]],
) -> tuple[Session, bool]:
    """Replace the whole session spec in one transaction, under the row lock.

    SessionNotFound when the row is absent, SessionBeingDeleted unless it is active, SpecChanged
    when the stored JSONB is not `expected` (dict equality, not a parsed model). Then
    `recheck(locked)` runs on the fresh row; it may raise, and nothing is written then. Lock
    order within this call is the session row first; `recheck` may then take `presets` FOR SHARE
    (sessions, then presets, as `set_init_scripts`). A spec that differs from the stored one is
    written with generation + 1 and NOTIFY session_changed; an equal one writes and notifies
    nothing. The pins (`secret_versions`) are never changed here. Returns the row and whether
    it was written.
    """
    async with conn.transaction():
        row = await _lock_row(conn, session_id)
        stored = without_legacy_backup(row["spec"])
        if stored != expected:
            raise SpecChanged(str(session_id))
        # decided before the recheck, which gets the stored dict itself
        dumped = _dump(spec)
        unchanged = dumped.obj == stored
        await recheck(LockedSession(stored, row["preset_id"], row["secret_versions"] or {}))
        if unchanged:
            return _from_row(row), False
        # the legacy key rides along untouched: a workspace entry keeps the transcripts target
        written = (
            Jsonb({**dumped.obj, "backup": row["spec"]["backup"]})
            if "backup" in row["spec"]
            else dumped
        )
        rows = await _fetch(
            conn,
            "UPDATE sessions SET spec = %s, generation = generation + 1 WHERE id = %s RETURNING *",
            (written, session_id),
        )
        await _notify(conn, session_id)
    return rows[0], True


async def set_replicas(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    replicas: int,
    *,
    caller_agent_id: uuid.UUID | None = None,
) -> ScaleOutcome:
    """The one writer of the runtime replica count: spec.replicas, in place.

    No generation bump: a replica change never touches the pod template. Lock order is the
    session row, then reads of session_leaders and agents (never written here: the dispatcher
    moves the leader, deriving the move from spec.replicas).
    Refusals, in order: session_deleting, not_leader, static_session, out_of_range,
    leader_would_leave. A count at or below the leader's ordinal is refused leader_would_leave
    only when no other agent can lead after the change (`eligibility.ELIGIBLE`, the pass's
    pick predicate); accepted, it also sends `NOTIFY leadership_requested {session_id}` so the
    dispatcher hands leadership over at once. An unchanged value writes and notifies nothing.
    """
    async with conn.transaction():
        locked = await _fetch(
            conn, "SELECT * FROM sessions WHERE id = %s FOR UPDATE", (session_id,)
        )
        if not locked:
            raise SessionNotFound(str(session_id))
        session = locked[0]
        spec = session.spec
        if session.desired != "active":
            raise ScaleRefused("session_deleting")
        cur = await conn.execute(
            "SELECT l.agent_id, a.ordinal FROM session_leaders l"
            " JOIN agents a ON a.id = l.agent_id WHERE l.session_id = %s",
            (session_id,),
        )
        leader = await cur.fetchone()
        if caller_agent_id is not None and (leader is None or leader[0] != caller_agent_id):
            raise ScaleRefused("not_leader")
        if spec.static:
            raise ScaleRefused("static_session")
        max_replicas = spec.max_replicas or spec.replicas
        if not 1 <= replicas <= max_replicas:
            raise ScaleRefused("out_of_range", f"replicas must be 1..{max_replicas}")
        changed = replicas != spec.replicas
        if changed:
            await conn.execute(
                "UPDATE sessions SET spec = jsonb_set(spec, '{replicas}', to_jsonb(%s::int))"
                " WHERE id = %s AND desired = 'active'",
                (replicas, session_id),
            )
        # Checked after the write: ELIGIBLE reads spec.replicas, so it judges the new count;
        # a refusal leaves the transaction and rolls the write back.
        leaving = leader is not None and leader[1] >= replicas
        if leaving and not await _staying_peer(conn, session_id):
            raise ScaleRefused("leader_would_leave")
        if changed:
            if leaving:
                await notify(conn, leadership.CHANNEL, {"session_id": str(session_id)})
            await _notify(conn, session_id)
    return ScaleOutcome(session_id, replicas, spec.replicas, max_replicas)


async def _staying_peer(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> bool:
    """True when an agent of the session could lead at its current spec.replicas."""
    cur = await conn.execute(
        f"SELECT EXISTS (SELECT 1 FROM agents a WHERE a.session_id = %s AND {ELIGIBLE})",
        (session_id,),
    )
    row = await cur.fetchone()
    return bool(row and row[0])


async def set_status(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    status: dict[str, Any],
    observed_generation: int,
) -> Session:
    async with conn.transaction():
        rows = await _fetch(
            conn,
            "UPDATE sessions SET status = %s, observed_generation = %s WHERE id = %s RETURNING *",
            (Jsonb(status), observed_generation, session_id),
        )
        if not rows:
            raise SessionNotFound(str(session_id))
        await _notify(conn, session_id)
    return rows[0]


async def purge(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> None:
    """Delete the row; foreign keys cascade agents, messages, events, turns, commands, checks.
    Its hooks go first, except the fresh_start ones, which outlive it (S-271)."""
    async with conn.transaction():
        await conn.execute(
            "DELETE FROM session_hooks WHERE session_id = %s AND NOT fresh_start", (session_id,)
        )
        await conn.execute("DELETE FROM sessions WHERE id = %s", (session_id,))
        await _notify(conn, session_id)
