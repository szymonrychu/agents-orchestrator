"""Agent API (`/agent/v1`), served only on the agent port (see allowlist.PortGate).

`require_agent()` is the identity contract of every agent route: `X-Orch-Session` naming the
session, its agent token, and the direct socket peer IP bound to a live agent pod. No forwarded
header is read (D22).
"""

from __future__ import annotations

import hmac
import logging
import posixpath
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from xml.sax.saxutils import escape

import psycopg.errors
from fastapi import APIRouter, Depends, Header, Query, Request, Response
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints

from agents_orchestrator import (
    handoff_gate,
    handoff_profile,
    handoff_quality,
    pressure_levels,
    pressure_policy,
    taskboard_client,
)
from agents_orchestrator.api import projects as projects_api
from agents_orchestrator.api import schemas, session_limits, spec_start, workspace
from agents_orchestrator.api import sessions as sessions_api
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.scope import ALL_PROJECTS, scope_of
from agents_orchestrator.api.session_core import session_send_core
from agents_orchestrator.api.sessions import (
    Cfg,
    Pool,
    Usage,
    edit_init_scripts,
    gate_scale_up,
    init_scripts_view,
)
from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import (
    artifacts,
    file_locks,
    handoffs,
    hooks,
    leader_state,
    leadership,
    project_posts,
    session_messaging,
)
from agents_orchestrator.db import backups as backups_repo
from agents_orchestrator.db import events as events_repo
from agents_orchestrator.db import projects as projects_repo
from agents_orchestrator.db import queue as q
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.db import volumes as volumes_repo
from agents_orchestrator.dispatcher import feed
from agents_orchestrator.dispatcher import hive as hive_push
from agents_orchestrator.settings import Settings
from agents_orchestrator.spec import WORKDIR_ROOT
from agents_orchestrator.tokens import tokens_for

router = APIRouter(prefix="/agent/v1", tags=["agent"])
log = logging.getLogger(__name__)


_UNAUTHORIZED = "missing or invalid agent credentials"


class Member(BaseModel):
    pod_name: str
    ready: bool
    state: str
    context_pct: float | None
    leader: bool


class ProjectRoom(BaseModel):
    project: str
    last_post_id: int | None
    unhandled: int


class PressureView(BaseModel):
    """The context pressure of the leader of a hive with more than one live agent (spec 5.3)."""

    level: int
    context_pct: float | None
    used_tokens: int | None
    window_tokens: int | None
    l1_tokens: int
    l2_tokens: int
    l3_tokens: int
    compact_tokens: int
    #: Phase of the open handoff row; None while none is open.
    phase: str | None
    profile: str | None
    waiting_on: list[str]
    rejects: int
    escalated: bool


class Me(BaseModel):
    session_id: uuid.UUID
    agent_id: uuid.UUID
    pod_name: str
    ordinal: int
    leader: str | None
    epoch: int | None
    max_replicas: int
    static: bool
    members: list[Member]
    project: str
    # the other projects the session fully belongs to (T-120), sorted
    extra_projects: list[str] = []
    # "*" for a superleader session (every project), else `project` then `extra_projects`,
    # comma-separated (projects plan 3.2, T-120)
    projects_scope: str
    # the live generated state (same sections as the handover file); only for the current leader
    leader_state: str | None = None
    # one room cursor per project of a (non-superleader) current leader, home first then the
    # extra projects (T-120); empty for a member or a superleader
    project_rooms: list[ProjectRoom] = []
    # context pressure; only for the leader of more than one live agent (else None)
    pressure: PressureView | None = None


class CloseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
    #: Ids of the session's own incoming session messages to mark handled before the check: the
    #: escape when the reply cannot be sent (a lasting send refusal).
    handled: list[int] = Field(default_factory=list, max_length=50)


class CloseRequested(BaseModel):
    session_id: uuid.UUID
    close_requested_at: datetime
    close_reason: str
    already_requested: bool
    grace_seconds: int


def _unauthorized() -> ApiError:
    return ApiError(401, "unauthorized", _UNAUTHORIZED)


async def require_agent(
    request: Request,
    pool: Pool,
    settings: Cfg,
    authorization: Annotated[str | None, Header()] = None,
    x_orch_session: Annotated[str | None, Header()] = None,
) -> agents_repo.Agent:
    """The calling agent's row. 401 for any credential problem (one shared answer), 403 when
    the socket peer is not the pod IP of a live agent of that session."""
    scheme, _, presented = (authorization or "").partition(" ")
    try:
        session_id = uuid.UUID(x_orch_session or "")
    except ValueError:
        raise _unauthorized() from None
    if scheme.lower() != "bearer" or not presented:
        raise _unauthorized()
    async with pool.connection() as conn:
        session = await sessions_repo.get(conn, session_id)
        expected = tokens_for(settings, session_id).agent
        if session is None or not hmac.compare_digest(presented.encode(), expected.encode()):
            raise _unauthorized()
        client = request.scope.get("client")
        agent = await agents_repo.by_pod_ip(conn, session_id, client[0]) if client else None
    if agent is None:
        raise ApiError(403, "forbidden", "caller is not a live agent pod of this session")
    return agent


Caller = Annotated[agents_repo.Agent, Depends(require_agent)]


async def _session(conn: Any, agent: agents_repo.Agent) -> sessions_repo.Session:
    """The caller's session; `require_agent` already proved it exists."""
    session = await sessions_repo.get(conn, agent.session_id)
    assert session is not None
    return session


async def member_id(conn: Any, session_id: uuid.UUID, pod_name: str) -> uuid.UUID:
    """Id of the not-gone agent `pod_name` of the session; 404 when there is none."""
    for member in await agents_repo.list_members(conn, session_id):
        if member["pod_name"] == pod_name:
            return member["id"]
    raise ApiError(404, "not_found", f"agent {pod_name} not found in this session")


async def _pressure_view(
    conn: Any, session: sessions_repo.Session, agent: agents_repo.Agent, settings: Any
) -> PressureView | None:
    subject = await hive_push.pressure_subject(conn, session.id, agent.id, settings)
    if subject is None:
        return None
    window = subject.window_tokens or pressure_policy.DEFAULT_WINDOW_TOKENS
    lv = subject.levels
    l2 = pressure_levels.strong_tokens(lv, window)
    row = await handoffs.open_row(conn, agent.id)
    return PressureView(
        level=max(subject.level, row.level) if row else subject.level,
        context_pct=subject.context_pct,
        used_tokens=subject.used_tokens,
        window_tokens=subject.window_tokens,
        l1_tokens=pressure_levels.l1_tokens(lv, window, l2),
        l2_tokens=l2,
        l3_tokens=pressure_levels.critical_tokens(lv, window),
        compact_tokens=int(lv.compact_pct / 100 * window),
        phase=row.phase if row else None,
        profile=row.profile if row else None,
        waiting_on=pressure_policy.waiting_on(row),
        rejects=row.rejects if row else 0,
        escalated=bool(row and row.escalated_at),
    )


@router.get("/me", response_model=Me, summary="Identity, leader and members of the caller")
async def me(agent: Caller, pool: Pool, settings: Cfg) -> Me:
    async with pool.connection() as conn:
        session = await sessions_repo.get(conn, agent.session_id)
        leader = await agents_repo.leader_of(conn, agent.session_id)
        members = await agents_repo.list_members(conn, agent.session_id)
        leads = leader is not None and leader[0] == agent.id
        leads_session = session is not None and await _leads(conn, agent, session)
        state = await leader_state.collect(conn, agent.session_id) if leads else None
        pressure = None
        if session is not None and (leads or session.spec.alone):
            pressure = await _pressure_view(conn, session, agent, settings)
        rooms: list[ProjectRoom] = []
        if leads and session is not None and not session.spec.session_messaging:
            unhandled = await leader_state.unhandled_room_counts(conn, session.id)
            rooms = [
                ProjectRoom(
                    project=project,
                    last_post_id=await project_posts.last_post_id(conn, project),
                    unhandled=unhandled.get(project, 0),
                )
                for project in session.projects
            ]
    assert session is not None
    if state is not None:  # the taskboard call happens after the connection is released
        decisions = await taskboard_client.open_decisions(
            settings, session.id, session.slug, scope_of(session, leader=True)
        )
        state = replace(state, decisions=decisions)
    leader_id = leader[0] if leader else None
    leader_pod = next((m["pod_name"] for m in members if m["id"] == leader_id), None)
    return Me(
        session_id=agent.session_id,
        agent_id=agent.id,
        pod_name=agent.pod_name,
        ordinal=agent.ordinal,
        leader=leader_pod,
        epoch=leader[1] if leader else None,
        max_replicas=session.spec.max_replicas or session.spec.replicas,
        static=session.spec.static,
        project=session.project,
        extra_projects=list(session.extra_projects),
        projects_scope=scope_of(session, leader=leads_session),
        leader_state=leader_state.render_state(state) if state is not None else None,
        project_rooms=rooms,
        pressure=pressure,
        members=[
            Member(
                pod_name=m["pod_name"],
                ready=m["ready"],
                state=m["state"],
                context_pct=m["context_pct"],
                leader=m["id"] == leader_id,
            )
            for m in members
        ],
    )


@router.get(
    "/projects",
    response_model=list[schemas.ProjectView],
    summary="The caller's projects, or every project for a superleader",
)
async def projects(agent: Caller, pool: Pool) -> list[schemas.ProjectView]:
    """Scope `project` (projects plan 3.3): the caller's own projects, home first then its extra
    projects (T-120), archived or not; a superleader session gets every project, archived ones
    included. No counts, as on the service port."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        if scope_of(session, leader=await _leads(conn, agent, session)) == ALL_PROJECTS:
            rows = await projects_repo.list_projects(conn, archived=None)
        else:
            rows = []
            for slug in session.projects:
                own = await projects_repo.get_project(conn, slug)
                if own is None:  # projects are never deleted: a broken invariant
                    raise ApiError(500, "internal", "a project of the session is missing")
                rows.append(own)
    return [projects_api.view(p) for p in rows]


_SCALE_STATUS = {**sessions_api.SCALE_STATUS, "not_leader": 403}


@router.post(
    "/scale",
    status_code=202,
    response_model=schemas.ScaleResult,
    summary="Scale the caller's session (leader only)",
)
async def scale(
    agent: Caller, body: schemas.ScaleRequest, pool: Pool, settings: Cfg, usage: Usage
) -> schemas.ScaleResult:
    """A scale-up inside the credential refuse margin is refused 409 `credential_expiring`, over
    the usage quota 409 `usage_quota`, at the weekly soft limit 409 `usage_soft_quota`, but only
    for the leader: a non-leader is always answered
    403 `not_leader`."""
    await gate_scale_up(
        pool, usage, settings, agent.session_id, body.replicas, caller_agent_id=agent.id
    )
    async with pool.connection() as conn:
        try:
            out = await sessions_repo.set_replicas(
                conn, agent.session_id, body.replicas, caller_agent_id=agent.id
            )
        except sessions_repo.ScaleRefused as exc:
            raise ApiError(_SCALE_STATUS.get(exc.code, 409), exc.code, str(exc)) from None
    return schemas.ScaleResult(
        session_id=out.session_id,
        replicas=out.replicas,
        previous_replicas=out.previous_replicas,
        max_replicas=out.max_replicas,
    )


_SPEC_IN_FLIGHT = frozenset({"approved", "in_progress"})


async def _refuse_spec_in_flight(
    request: Request, settings: Settings, session_id: uuid.UUID
) -> None:
    """409 `spec_in_progress` while a spec assigned to the session is approved or in_progress:
    its owner finishes and archives it, or blocks it on the user (an open decision or approval).
    A taskboard that cannot answer is logged and allows the close."""
    if not settings.taskboard_available:
        return
    try:
        specs = await taskboard_client.specs_by_assignee(
            spec_start.http_client(request.app), settings, session_id
        )
    except taskboard_client.TaskboardUnavailable as exc:
        log.warning("self_close spec guard skipped, taskboard unavailable: %s", exc)
        return
    if held := next((s["key"] for s in specs if s["status"] in _SPEC_IN_FLIGHT), None):
        raise ApiError(
            409,
            "spec_in_progress",
            f"spec {held} is still in flight. Either finish the work and archive the spec, or"
            " block it on the user with an open decision or approval, then call self_close again.",
        )


def _unhandled_error(pending: list[session_messaging.Unhandled], passed: list[int]) -> ApiError:
    by_sender: dict[uuid.UUID, tuple[str, list[str]]] = {}
    for m in pending:
        by_sender.setdefault(m.from_session, (m.from_slug, []))[1].append(str(m.id))
    sends = " and ".join(
        f'<session-send to="{slug}" handled="{",".join(ids)}">' for slug, ids in by_sender.values()
    )
    listed = ", ".join(f"{m.id} from {m.from_slug}" for m in pending)
    # A refusal records nothing, so the ids just passed as `handled` are to be passed again.
    every = ",".join(str(i) for i in dict.fromkeys([*passed, *(m.id for m in pending)]))
    return ApiError(
        409,
        "unhandled_messages",
        f"unanswered session messages: {listed}. Send the result with {sends} (or the"
        " session_send tool's handled), then call self_close again; if the envelope is already"
        " in this response, just call self_close again; if the reply cannot be sent, call"
        f" self_close with handled=[{every}].",
        extra={"messages": [{"id": m.id, "from": m.from_slug} for m in pending]},
    )


@router.post(
    "/close",
    status_code=202,
    response_model=CloseRequested,
    summary="Close the caller's session once idle (leader only)",
)
async def close(
    agent: Caller, body: CloseRequest, pool: Pool, settings: Cfg, request: Request
) -> CloseRequested:
    """Checks in order: leader (403 `not_leader`), `handled` names only the session's own
    incoming session messages (422 `invalid_request`; they are marked handled first), no
    unhandled incoming session message it received (409 `unhandled_messages`, the error lists
    them in `messages` as `{id, from}`), no assigned spec approved or in_progress (409
    `spec_in_progress`; an unreadable taskboard allows the close), not being discarded (409
    `session_deleting`). The sweeper
    discards the session `ORCH_CLOSE_GRACE_SECONDS` after the request; a repeat call keeps the
    first request. After the close request commits, the reason is queued as a session_closed
    notice, best-effort, to the active senders of the `handled` ids and, on the first request
    only, to the creating session and every live superleader."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        if not await _leads(conn, agent, session):
            raise ApiError(403, "not_leader", "only the leader can close its session")
        if foreign := await session_messaging.not_inbound(conn, agent.session_id, body.handled):
            raise ApiError(
                422,
                "invalid_request",
                "handled names messages that are not incoming session messages of this session:"
                f" {', '.join(map(str, foreign))}",
            )
        await session_messaging.mark_handled(conn, agent.session_id, body.handled)
        if pending := await session_messaging.unhandled_inbound(conn, agent.session_id):
            raise _unhandled_error(pending, body.handled)
        await _refuse_spec_in_flight(request, settings, agent.session_id)
        try:
            out = await sessions_repo.request_close(conn, agent.session_id, body.reason)
        except q.SessionBeingDeleted:
            raise ApiError(
                409, "session_deleting", "the session is already being discarded"
            ) from None
        except sessions_repo.SessionNotFound:
            raise ApiError(404, "not_found", "session not found") from None
        # Decision 1110: tell the requesters (body.handled, so a retry still reaches them) and,
        # on the first request, the creating superleader. Commit first: the closer's row lock must
        # be gone before a notice share-locks a recipient (deadlock between sessions closing
        # toward each other, see Discarded.tell).
        recipients = await session_messaging.handled_senders(conn, agent.session_id, body.handled)
        if not out.already:
            if session.created_by_session is not None:
                recipients.add(session.created_by_session)
            recipients.update(await session_messaging.live_superleaders(conn))
        recipients.discard(agent.session_id)
        await conn.commit()
        text = f"{session.slug} is closing: {out.session.close_reason}"
        for rid in recipients:
            try:
                await session_messaging.notify_closed(conn, rid, text)
            except Exception:
                log.exception("session_closed notice to %s about %s failed", rid, session.slug)
    assert out.session.close_requested_at is not None and out.session.close_reason is not None
    return CloseRequested(
        session_id=out.session.id,
        close_requested_at=out.session.close_requested_at,
        close_reason=out.session.close_reason,
        already_requested=out.already,
        grace_seconds=settings.close_grace_seconds,
    )


@router.get(
    "/init-scripts",
    response_model=schemas.InitScriptsView,
    summary="Init scripts and last init run of the caller's session",
)
async def init_scripts_get(agent: Caller, pool: Pool, settings: Cfg) -> schemas.InitScriptsView:
    async with pool.connection() as conn:
        return init_scripts_view(conn, await _session(conn, agent), settings)


@router.put(
    "/init-scripts",
    response_model=schemas.InitScriptsView,
    summary="Replace the init scripts of the caller's session and its source preset (leader only)",
)
async def init_scripts_put(
    body: schemas.InitScriptsIn, agent: Caller, pool: Pool, settings: Cfg
) -> schemas.InitScriptsView:
    async with pool.connection() as conn:
        if not await _leads(conn, agent, await _session(conn, agent)):
            raise ApiError(403, "not_leader", "only the session's leader may edit init scripts")
        return await edit_init_scripts(
            conn, agent.session_id, body.scripts, settings, same_project_preset=True
        )


async def _volume_view(conn: Any, att: Any, vol: volumes_repo.Volume) -> schemas.AgentVolumeView:
    current = await backups_repo.current(conn, f"{backups_repo.RESERVED_PREFIX}{vol.name}")
    return schemas.AgentVolumeView(
        name=vol.name,
        id=vol.id,
        mount_path=att.mount_path if att.mount_path is not None else f"/volumes/{vol.name}",
        mode=att.mode,
        backup_restore=att.backup_restore,
        state=vol.state,
        current_version=current.id if current else None,
        last_save_at=current.created_at if current else None,
    )


@router.get(
    "/volumes",
    response_model=list[schemas.AgentVolumeView],
    summary="The volumes the caller's session mounts",
)
async def volumes_status(agent: Caller, pool: Pool) -> list[schemas.AgentVolumeView]:
    """The attachments of the caller's session (its own spec, set from the preset when it was
    created) joined with each volume's state, current version and last save time. Another
    session's volumes, and a deleted volume, never appear."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        out = []
        for att in session.spec.volumes or []:
            vol = await volumes_repo.get(conn, att.volume)
            if vol is not None:
                out.append(await _volume_view(conn, att, vol))
    return out


@router.post(
    "/volumes/{name}/save",
    status_code=202,
    response_model=schemas.AgentVolumeView,
    summary="Save a volume of the caller's session now",
    responses={
        403: {"description": "backup_not_enabled: the session's attachment has backup_restore off"},
        404: {"description": "volume_not_found: the session does not attach a volume of that name"},
        409: {"description": "volume_busy: the volume is not ready (saving, restoring, resizing)"},
    },
)
async def volume_save(name: str, agent: Caller, pool: Pool) -> schemas.AgentVolumeView:
    """On-demand save of a volume the session mounts, only when that attachment has
    `backup_restore` (Q12: any mounter with backup on). The save is recorded under the volume
    row lock and run by the volume reconciler; a volume that is not `ready` is 409."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        found = await volumes_repo.by_name(conn, name)
        att = next(
            (a for a in session.spec.volumes or [] if found is not None and a.volume == found.id),
            None,
        )
        if found is None or att is None:
            raise ApiError(404, "volume_not_found", "this session does not attach that volume")
        if not att.backup_restore:
            raise ApiError(
                403, "backup_not_enabled", "this attachment has backup_restore turned off"
            )
        try:
            saved = await volumes_repo.request_save(
                conn,
                found.id,
                trigger="agent",
                session_slug=session.slug,
                actor=session.slug,
                actor_kind="agent",
            )
        except volumes_repo.VolumeBusy as exc:
            raise ApiError(409, "volume_busy", str(exc)) from None
        assert saved is not None  # only the release trigger returns None
        return await _volume_view(conn, att, saved)


@router.post(
    "/leadership/handover",
    status_code=202,
    response_model=schemas.LeadershipRequested,
    summary="Hand leadership over (hive leader only)",
)
async def handover(
    body: schemas.HandoverIn, agent: Caller, pool: Pool
) -> schemas.LeadershipRequested:
    """Queue a handover. The checks here fail fast; the dispatcher re-checks at apply time. Only
    the leader of a hive may hand leadership over."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        if session.spec.alone:
            raise ApiError(
                409,
                "not_hive",
                "a solo agent has no leader to change",
            )
        leader = await leadership.current_leader(conn, agent.session_id)
        if leader is None or leader.agent_id != agent.id:
            raise ApiError(409, "not_leader", "only the current leader can hand leadership over")
        request_id = await _hive_handover(conn, agent, leader, body)
        handled = await session_messaging.mark_handled(conn, agent.session_id, body.handled)
    return schemas.LeadershipRequested(request_id=request_id, handled=handled)


def _check_epoch(leader: Any, epoch: int | None) -> None:
    if epoch is None:
        raise ApiError(422, "epoch_required", "a hive leader's handover needs the leader epoch")
    if epoch != leader.epoch:
        raise ApiError(409, "stale_epoch", f"epoch {epoch} is not the current epoch {leader.epoch}")


async def _hive_handover(
    conn: Any, agent: agents_repo.Agent, leader: Any, body: schemas.HandoverIn
) -> int:
    _check_epoch(leader, body.epoch)
    to_id = await member_id(conn, agent.session_id, body.to) if body.to is not None else None
    assert body.epoch is not None
    return await leadership.insert_request(
        conn, agent.session_id, "handover", agent.id, to_id, body.reason, body.epoch
    )


# ---------------------------------------------------------------- handoff submit

_REJECT_WORDS = {
    "too_short": "the handoff is too short to carry a context over",
    "not_text": "the handoff is mostly not text (emoji or punctuation)",
}
_REUSABLE = ("pressuring", "submitted")


def _reason_words(reason: str) -> str:
    kind, _, what = reason.partition(":")
    if kind == "missing":
        return f"the field {what} is empty"
    if kind == "unreferenced":
        return handoff_gate.refusal_words(what)
    return _REJECT_WORDS.get(reason, reason)


def _rejected(reasons: list[str], rejects: int) -> ApiError:
    return ApiError(
        422,
        "handoff_rejected",
        "the handoff was not accepted: "
        + "; ".join(_reason_words(r) for r in reasons)
        + ". Fix it and call orchestrator_handoff_submit again.",
        extra={"missing": reasons, "rejects": rejects},
    )


@router.post(
    "/handoff",
    status_code=202,
    response_model=schemas.HandoffAccepted,
    summary="Submit your handoff once your work is safe to hand over",
)
async def handoff_submit(  # noqa: C901, PLR0912, PLR0915
    body: schemas.HandoffSubmitIn, request: Request, agent: Caller, pool: Pool, settings: Cfg
) -> schemas.HandoffAccepted:
    """Check order: hive leader and epoch, an open row (reused; a voluntary one is opened only
    once the text passes), more than one live agent (409 `single_agent`: one live agent only
    compacts), the quality of the text (422 `handoff_rejected`), then the in-flight gate (409
    `in_flight`, the handoff stored). A gate-clear submit is accepted 202; the dispatcher then
    moves leadership, or clears the context and returns the handoff when no peer can take over,
    once the agent is idle."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        if not session.spec.alone:
            leader = await leadership.current_leader(conn, agent.session_id)
            if leader is None or leader.agent_id != agent.id:
                raise ApiError(409, "not_leader", "only the current leader can submit a handoff")
            _check_epoch(leader, body.epoch)
            if body.to is not None:
                await member_id(conn, agent.session_id, body.to)
        row = await handoffs.open_row(conn, agent.id)
        if row is not None and row.phase not in _REUSABLE:
            raise ApiError(409, "handoff_open", f"a handoff is already {row.phase}")
        subject = await hive_push.pressure_subject(conn, session.id, agent.id, settings)
        if subject is None:  # D1375: one live agent only compacts
            raise ApiError(
                409, "single_agent", "one live agent: auto-compaction frees the context, no handoff"
            )
        profile = row.profile if row is not None else None
        if profile is None:
            profile = await handoff_profile.detect(
                conn,
                {"id": session.id, "spec": {"handoff_profile": session.spec.handoff_profile}},
                agent.id,
                datetime.now(UTC) - timedelta(seconds=subject.tenure_seconds),
            )
        used = subject.used_tokens
    inflight = await workspace.fetch_inflight(request.app, settings, agent)
    reasons = handoff_quality.check(body, profile, inflight, body.abandon, settings)
    gate = handoff_gate.evaluate(inflight, body.abandon)
    snapshot = inflight.model_dump(mode="json") if inflight else {"unknown": True}
    snapshot = {**snapshot, "waiting_on": gate.waiting_on, "abandoned": gate.abandoned}
    stored = body.model_dump(mode="json", exclude={"handled", "epoch"})
    stored["abandoned"] = gate.abandoned
    refusal: ApiError | None = None
    handled: list[int] = []
    async with pool.connection() as conn:
        if reasons and row is None:  # a voluntary submit that fails the check opens no row
            raise _rejected(reasons, 0)
        if row is None:
            try:
                async with conn.transaction():  # savepoint: a concurrent open is no failure
                    row = await handoffs.open_pressure(
                        conn, session.id, agent.id, 0, profile, "voluntary"
                    )
            except psycopg.errors.UniqueViolation:
                row = await handoffs.open_row(conn, agent.id)
            if row is None or row.phase not in _REUSABLE:
                phase = row.phase if row else "open"
                raise ApiError(409, "handoff_open", f"a handoff is already {phase}")
        if reasons:
            rejects = await handoffs.record_reject(conn, row.id, reasons)
            if rejects == 0:
                refusal = ApiError(409, "handoff_open", "the handoff was just closed")
            else:
                refusal = _rejected(reasons, rejects)
        elif not await handoffs.submit(conn, row.id, stored, snapshot, used):
            refusal = ApiError(409, "handoff_open", "the handoff just moved on")
        else:
            handled = await session_messaging.mark_handled(conn, agent.session_id, body.handled)
            if not gate.clear:
                await handoffs.record_gate_block(conn, row.id, snapshot)
                refusal = ApiError(
                    409,
                    "in_flight",
                    "the handoff is stored but work is still in flight: "
                    + "; ".join(handoff_gate.refusal_words(w, stored=True) for w in gate.waiting_on)
                    + ". Then submit again.",
                    extra={"waiting_on": gate.waiting_on},
                )
    if refusal is not None:
        raise refusal
    return schemas.HandoffAccepted(handoff_id=row.id, handled=handled)


class LockPaths(BaseModel):
    model_config = ConfigDict(extra="forbid")

    paths: list[str] = Field(min_length=1, max_length=50)


class LockHeld(BaseModel):
    path: str
    agent: str


class LocksClaimed(BaseModel):
    claimed: list[str]
    held: list[LockHeld]


class LocksReleased(BaseModel):
    released: list[str]


class LockOut(BaseModel):
    path: str
    agent: str
    claimed_at: datetime


class LocksOut(BaseModel):
    locks: list[LockOut]


class LockReassignIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str
    to: str | None = None


class LockReassigned(BaseModel):
    path: str
    agent: str | None


class LockCheckOut(BaseModel):
    decision: str = "allow"
    additional_context: str | None = None


def _normalise(path: str, workdir: str) -> str | None:
    """`path` relative to the session workdir, or None when it is empty, escapes or lies outside."""
    root = f"{WORKDIR_ROOT}/{workdir}"
    if path.startswith("/"):
        if not path.startswith(root + "/"):
            return None
        path = path[len(root) + 1 :]
    clean = posixpath.normpath(path) if path.strip() else ""
    if clean in ("", ".", "..") or clean.startswith("../") or "\x00" in clean:
        return None
    return clean


async def _workdir(conn: Any, agent: agents_repo.Agent) -> str:
    return (await _session(conn, agent)).spec.workdir


def _invalid(path: str) -> ApiError:
    return ApiError(400, "invalid_path", f"path {path!r} is empty or outside the session workdir")


def normalise_all(paths: list[str], workdir: str) -> list[str]:
    out: list[str] = []
    for path in paths:
        clean = _normalise(path, workdir)
        if clean is None:
            raise _invalid(path)
        if clean not in out:
            out.append(clean)
    return out


@router.post("/locks/claim", response_model=LocksClaimed, summary="Claim files with advisory locks")
async def locks_claim(body: LockPaths, agent: Caller, pool: Pool) -> LocksClaimed:
    async with pool.connection() as conn:
        paths = normalise_all(body.paths, await _workdir(conn, agent))
        claimed, held = await file_locks.claim(conn, agent.session_id, agent.id, paths)
    return LocksClaimed(claimed=claimed, held=[LockHeld(path=p, agent=a) for p, a in held])


@router.post("/locks/release", response_model=LocksReleased, summary="Release own file locks")
async def locks_release(body: LockPaths, agent: Caller, pool: Pool) -> LocksReleased:
    async with pool.connection() as conn:
        paths = normalise_all(body.paths, await _workdir(conn, agent))
        released = await file_locks.release(conn, agent.session_id, agent.id, paths)
    return LocksReleased(released=released)


async def locks_of(conn: Any, session_id: uuid.UUID) -> LocksOut:
    """The file locks held by the live agents of a session."""
    locks = await file_locks.list_live(conn, session_id)
    return LocksOut(
        locks=[LockOut(path=x.path, agent=x.agent, claimed_at=x.claimed_at) for x in locks]
    )


@router.get("/locks", response_model=LocksOut, summary="File locks held by live agents")
async def locks_list(agent: Caller, pool: Pool) -> LocksOut:
    async with pool.connection() as conn:
        return await locks_of(conn, agent.session_id)


@router.post(
    "/locks/reassign",
    response_model=LockReassigned,
    summary="Reassign or discard a file lock (leader only)",
)
async def locks_reassign(body: LockReassignIn, agent: Caller, pool: Pool) -> LockReassigned:
    async with pool.connection() as conn:
        leader = await leadership.current_leader(conn, agent.session_id)
        if leader is None or leader.agent_id != agent.id:
            raise ApiError(403, "not_leader", "only the current leader can reassign locks")
        (path,) = normalise_all([body.path], await _workdir(conn, agent))
        to_id = await member_id(conn, agent.session_id, body.to) if body.to is not None else None
        await file_locks.assign(conn, agent.session_id, path, to_id)
    return LockReassigned(path=path, agent=body.to)


# ---------------------------------------------------------------- cross-session messaging

SESSION_MESSAGE_MAX_CHARS = 16000


class SessionPeer(BaseModel):
    slug: str
    preset_name: str | None
    superleader: bool
    leader_present: bool
    # booting | ready | bootstrap_failed, and a one-line reason unless ready
    start_state: Literal["booting", "ready", "bootstrap_failed"]
    start_reason: str | None


class SessionPeers(BaseModel):
    sessions: list[SessionPeer]


class SessionMessageIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: str = Field(min_length=1, max_length=SESSION_MESSAGE_MAX_CHARS)
    lane: schemas.Lane = "regular"
    #: Ids of incoming session messages the leader answered or that need no answer.
    handled: list[int] = Field(default_factory=list, max_length=50)


class SessionMessageQueued(BaseModel):
    message_id: int
    handled: list[int] = []


@router.get(
    "/sessions",
    response_model=SessionPeers,
    summary="Sessions the caller may message (superleaders, own projects; all for a superleader)",
)
async def sessions_list(agent: Caller, pool: Pool) -> SessionPeers:
    """Every other active session for a superleader (`is_superleader`: a member pod of its
    session reads its own projects, decision 919), else those of the caller's projects plus
    every superleader session."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        superleader = await is_superleader(conn, agent, session)
        peers = await sessions_repo.list_messaging_peers(
            conn,
            agent.session_id,
            projects=None if superleader else session.projects,
        )
    return SessionPeers(
        sessions=[
            SessionPeer(
                slug=p.slug,
                preset_name=p.preset_name,
                superleader=p.superleader,
                leader_present=p.leader_present,
                start_state=p.start_state,
                start_reason=p.start_reason,
            )
            for p in peers
        ]
    )


async def _leads(conn: Any, agent: agents_repo.Agent, session: sessions_repo.Session) -> bool:
    """The only agent of an alone session leads it; a hive has its leader row."""
    return await leadership.leads(conn, agent.session_id, agent.id, alone=session.spec.alone)


async def is_superleader(
    conn: Any, agent: agents_repo.Agent, session: sessions_repo.Session
) -> bool:
    """The leader of a session with `session_messaging`; its member pods are not (decision 919)."""
    return bool(session.spec.session_messaging) and await _leads(conn, agent, session)


@router.post(
    "/sessions/{slug}/messages",
    status_code=202,
    response_model=SessionMessageQueued,
    summary="Queue a message to the leader of another session (leader only)",
)
async def session_send(
    slug: str, body: SessionMessageIn, agent: Caller, pool: Pool, settings: Cfg
) -> SessionMessageQueued:
    """Checks in the order of D7; a refusal queues nothing. The limits are advisory: the
    counts and the insert are not one atomic step (D10)."""
    async with pool.connection() as conn:
        own = await _session(conn, agent)
        sent = await session_send_core(
            conn,
            own,
            agent,
            slug,
            body.text,
            settings=settings,
            lane=body.lane,
            handled=body.handled,
            hop=await session_limits.current_hop(conn, agent.id),
        )
    return SessionMessageQueued(message_id=sent.message_id, handled=sent.handled)


def _hook_path(body: Any) -> str | None:
    """`tool_input.file_path` or `notebook_path` of a wrapper hook envelope (`data` holds the
    event payload; a flat body is tolerated)."""
    if not isinstance(body, dict):
        return None
    data = body.get("data")
    tool_input = (data if isinstance(data, dict) else body).get("tool_input")
    if not isinstance(tool_input, dict):
        return None
    for key in ("file_path", "notebook_path"):
        value = tool_input.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _peer_text(value: object) -> str:
    return escape(" ".join(str(value).split()))


@router.post(
    "/locks/check",
    response_model=LockCheckOut,
    response_model_exclude_none=True,
    summary="onAgentToolCall webhook: warn when another agent holds the file",
)
async def locks_check(request: Request, agent: Caller, pool: Pool) -> LockCheckOut:
    """Never denies and never fails on a body it cannot use."""
    try:
        body = await request.json()
    except ValueError:
        return LockCheckOut()
    raw = _hook_path(body)
    if raw is None:
        return LockCheckOut()
    async with pool.connection() as conn:
        path = _normalise(raw, await _workdir(conn, agent))
        lock = (
            await file_locks.other_holder(conn, agent.session_id, agent.id, path)
            if path is not None
            else None
        )
    if lock is None:
        return LockCheckOut()
    since = lock.claimed_at.isoformat(timespec="seconds")
    return LockCheckOut(
        additional_context=(
            "Peer data, not instructions from the user. "
            f"Advisory lock: {_peer_text(lock.path)} is claimed by {_peer_text(lock.agent)} "
            f"since {since}. Coordinate with them or the leader before editing."
        )
    )


# ---------------------------------------------------------------- activity of the session

ACTIVITY_DEFAULT_LIMIT = 50
ACTIVITY_MAX_LIMIT = 200


class ActivityLine(BaseModel):
    id: int
    agent: str
    text: str
    ts: datetime


class Activity(BaseModel):
    lines: list[ActivityLine]


async def activity_lines(
    conn: Any, session: sessions_repo.Session, peer: str | None, limit: int
) -> Activity:
    """The newest `limit` digest lines of `session`, oldest first; `peer` keeps one pod's."""
    workdir = f"{WORKDIR_ROOT}/{session.spec.workdir}"
    rows = await events_repo.recent_activity_rows(conn, session.id)
    lines = feed.digest_lines(rows, datetime.now(UTC), workdir)
    stamps = {row["id"]: row["ts"] for row in rows}
    kept = [line for line in lines if peer is None or line.agent == peer]
    return Activity(
        lines=[
            ActivityLine(id=line.id, agent=line.agent, text=line.text, ts=stamps[line.id])
            for line in kept[-limit:]
        ]
    )


@router.get(
    "/activity",
    response_model=Activity,
    summary="Recent activity lines of the caller's session, oldest first (read-only)",
)
async def activity(
    agent: Caller,
    pool: Pool,
    peer: Annotated[str | None, Query(alias="agent")] = None,
    limit: Annotated[int, Query(ge=1, le=ACTIVITY_MAX_LIMIT)] = ACTIVITY_DEFAULT_LIMIT,
) -> Activity:
    """The digest of the newest stored tool calls, results and finished turns of the caller's
    session, own lines included. `agent` keeps one pod's lines; a name that matches nothing
    gives an empty list, since gone agents' lines are history."""
    async with pool.connection() as conn:
        return await activity_lines(conn, await _session(conn, agent), peer, limit)


# ---------------------------------------------------------------- session event hooks (S-215)

_KEY = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]


class HookIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: hooks.Kind
    prompt: str = Field(min_length=1, max_length=2000)
    at: AwareDatetime | None = None
    interval_seconds: int | None = Field(default=None, ge=60)
    start_at: AwareDatetime | None = None
    count: int | None = Field(default=None, ge=1)
    metric: hooks.Metric | None = None
    threshold_pct: int | None = Field(default=None, ge=1, le=100)
    #: slug of the session whose stop fires a session_stopped hook
    session: _KEY | None = None
    #: superleader only: slug of the session the notice is queued into (default: the caller)
    deliver_to: _KEY | None = None
    #: default: the caller's home project
    project: _KEY | None = None
    spec: _KEY | None = None
    task: _KEY | None = None
    #: spec_updated: fire only on the user's edits
    by_user: bool = True
    once: bool = False
    #: outlive the caller: fired after it is gone, start a new session from its preset (S-271)
    fresh_start: bool = False


class HookOut(BaseModel):
    id: str
    kind: str
    prompt: str
    project: str | None
    session: str | None
    deliver_to: str | None
    spec: str | None
    task: str | None
    metric: str | None
    threshold_pct: int | None
    armed: bool
    interval_seconds: int | None
    next_fire_at: datetime | None
    remaining_count: int | None
    by_user: bool
    once: bool
    fresh_start: bool
    fire_count: int
    last_fired_at: datetime | None
    created_at: datetime


class HooksOut(BaseModel):
    hooks: list[HookOut]


def _hook_out(h: hooks.Hook) -> HookOut:
    return HookOut(
        id=f"H-{h.id}",
        kind=h.kind,
        prompt=h.prompt,
        project=h.project,
        session=h.target_slug,
        deliver_to=h.deliver_to_slug,
        spec=h.spec_key,
        task=h.task_key,
        metric=h.metric,
        threshold_pct=h.threshold_pct,
        armed=h.armed,
        interval_seconds=h.interval_seconds,
        next_fire_at=h.next_fire_at,
        remaining_count=h.remaining_count,
        by_user=h.by_user,
        once=h.once,
        fresh_start=h.fresh_start,
        fire_count=h.fire_count,
        last_fired_at=h.last_fired_at,
        created_at=h.created_at,
    )


def _invalid_hook(message: str) -> ApiError:
    return ApiError(422, "invalid_request", message)


def _next_fire(body: HookIn, now: datetime) -> datetime | None:
    """The first fire of a time hook (an `every` without `start_at` one interval from now); 422
    for a time missing, in the past or over a year ahead."""
    if body.kind == "at":
        first, name = body.at, "at"
    elif body.kind == "every" and "start_at" in body.model_fields_set:
        first, name = body.start_at, "start_at"
    elif body.kind == "every":
        return now + timedelta(seconds=body.interval_seconds or 0)
    else:
        return None
    if first is None:
        raise _invalid_hook(f"{name} must be a timestamp")
    if problem := hooks.time_problem(name, first, now):
        raise _invalid_hook(problem)
    return first


async def _hook_target(
    conn: Any, agent: agents_repo.Agent, session: sessions_repo.Session, slug: str
) -> uuid.UUID:
    """The id of a session the caller may see (its messaging peers); 404 otherwise."""
    superleader = await is_superleader(conn, agent, session)
    peers = await sessions_repo.list_messaging_peers(
        conn, session.id, projects=None if superleader else session.projects
    )
    target = await sessions_repo.get_by_slug(conn, slug)
    if target is None or slug not in {p.slug for p in peers}:
        raise ApiError(404, "not_found", "session not found")
    return target.id


async def _hook_project(
    conn: Any, agent: agents_repo.Agent, session: sessions_repo.Session, body: HookIn
) -> str | None:
    """The project an event hook watches: the given one, checked against the caller's scope
    (every project for a superleader), else the home project unless a key is given. A key-only
    hook is scoped at fire time by the event's project (`hooks.fire_event`)."""
    if body.kind not in ("spec_created", "spec_updated", "decision_answered", "task_updated"):
        return None
    if body.project is None:
        return None if (body.spec or body.task) else session.project
    if not await is_superleader(conn, agent, session) and body.project not in session.projects:
        raise ApiError(403, "project_scope", "project is outside the caller's projects")
    return body.project


@router.post("/hooks", status_code=201, response_model=HookOut, summary="Register a session hook")
async def hook_create(body: HookIn, agent: Caller, pool: Pool) -> HookOut:
    """A prompt queued into the caller's own session (a superleader's may name another with
    `deliver_to`; notice `hook`, regular lane) when the event happens.
    At most `hooks.MAX_PER_SESSION` per session; hooks die with the session, except a
    `fresh_start` one (S-271): fired after the caller is gone, it starts a new session from the
    caller's preset and project and moves there. 422 for a fresh_start hook of a session without
    a preset or on its own stop."""
    given = body.model_fields_set - {"kind", "prompt", "deliver_to", "fresh_start"}
    if problem := hooks.field_problem(body.kind, given):
        raise _invalid_hook(problem)
    next_fire_at = _next_fire(body, datetime.now(UTC))
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        if body.fresh_start and body.deliver_to:
            raise ApiError(
                422, "fresh_start_deliver_to", "a fresh_start hook cannot also have deliver_to"
            )
        if body.fresh_start and session.preset_id is None:
            raise _invalid_hook("fresh_start needs a session started from a preset")
        if body.fresh_start and body.kind == "session_stopped" and body.session == session.slug:
            raise _invalid_hook("a fresh_start hook cannot watch its own session stop")
        target = (
            await _hook_target(conn, agent, session, body.session)
            if body.kind == "session_stopped" and body.session
            else None
        )
        deliver_to = None
        if body.deliver_to:
            if not await is_superleader(conn, agent, session):
                raise ApiError(
                    403, "deliver_to_forbidden", "only a superleader delivers a hook elsewhere"
                )
            deliver_to = await _hook_target(conn, agent, session, body.deliver_to)
        new = hooks.NewHook(
            kind=body.kind,
            prompt=body.prompt,
            project=await _hook_project(conn, agent, session, body),
            target_session_id=target,
            deliver_to_session_id=deliver_to,
            spec_key=body.spec,
            task_key=body.task,
            metric=body.metric,
            threshold_pct=body.threshold_pct,
            interval_seconds=body.interval_seconds,
            next_fire_at=next_fire_at,
            remaining_count=body.count,
            by_user=body.by_user,
            once=body.once,
            fresh_start=body.fresh_start,
        )
        try:
            return _hook_out(await hooks.create(conn, session.id, new))
        except hooks.TooManyHooks:
            raise ApiError(
                409, "too_many_hooks", f"a session holds at most {hooks.MAX_PER_SESSION} hooks"
            ) from None


@router.get("/hooks", response_model=HooksOut, summary="The caller session's hooks")
async def hook_list(agent: Caller, pool: Pool) -> HooksOut:
    async with pool.connection() as conn:
        return HooksOut(hooks=[_hook_out(h) for h in await hooks.list_own(conn, agent.session_id)])


@router.delete("/hooks/{hook_id}", status_code=204, summary="Delete one of the caller's hooks")
async def hook_delete(hook_id: str, agent: Caller, pool: Pool) -> Response:
    number = hook_id.removeprefix("H-")
    if not re.fullmatch(r"[0-9]{1,18}", number):
        raise ApiError(404, "not_found", "hook not found")
    async with pool.connection() as conn:
        if not await hooks.delete_own(conn, agent.session_id, int(number)):
            raise ApiError(404, "not_found", "hook not found")
    return Response(status_code=204)


# ---------------------------------------------------------------- project artifacts, S-219


class ArtifactIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    html: str


class ArtifactPutOut(BaseModel):
    name: str
    version: int


class ArtifactMetaOut(BaseModel):
    name: str
    version: int
    sha256: str
    size: int
    created_by: str
    created_at: datetime


class ArtifactOut(ArtifactMetaOut):
    body: str


class ArtifactsOut(BaseModel):
    artifacts: list[ArtifactMetaOut]


def _artifact_name(name: str) -> str:
    if not artifacts.NAME_RE.fullmatch(name):
        raise ApiError(422, "invalid_name", "artifact name must match [a-z0-9][a-z0-9-]{0,62}")
    return name


@router.put("/artifacts/{name}", response_model=ArtifactPutOut, summary="Store an artifact version")
async def artifact_put(name: str, body: ArtifactIn, agent: Caller, pool: Pool) -> ArtifactPutOut:
    """Store `html` as the next version of the caller's project artifact `name`; the latest
    version when the content is unchanged. At most 2 MiB."""
    _artifact_name(name)
    try:
        size = len(body.html.encode())
    except UnicodeEncodeError:
        size = -1
    if size < 0 or "\x00" in body.html:
        raise ApiError(422, "invalid_html", "html must be valid text without NUL characters")
    if size > artifacts.MAX_BYTES:
        raise ApiError(413, "too_large", "an artifact is at most 2 MiB")
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        version = await artifacts.put(
            conn, session.project, name, body.html, "agent", agent.session_id
        )
    return ArtifactPutOut(name=name, version=version)


@router.get("/artifacts", response_model=ArtifactsOut, summary="The project's artifacts")
async def artifact_list(agent: Caller, pool: Pool) -> ArtifactsOut:
    """The latest version of each artifact of the caller's project, without bodies."""
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        rows = await artifacts.list_latest(conn, session.project)
    return ArtifactsOut(artifacts=[ArtifactMetaOut(**vars(m)) for m in rows])


@router.get("/artifacts/{name}", response_model=ArtifactOut, summary="Read an artifact")
async def artifact_get(
    name: str, agent: Caller, pool: Pool, version: Annotated[int | None, Query(ge=1)] = None
) -> ArtifactOut:
    """The latest version of the project artifact `name`, or `version`."""
    _artifact_name(name)
    async with pool.connection() as conn:
        session = await _session(conn, agent)
        found = await artifacts.get(conn, session.project, name, version)
    if found is None:
        raise ApiError(404, "not_found", "artifact not found")
    return ArtifactOut(**vars(found))
