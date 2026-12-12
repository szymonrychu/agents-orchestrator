"""Session, agent and meta routes (D11, D13, D15)."""

from __future__ import annotations

import hmac
import logging
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal

import httpx
from agents_common.templating import TemplateError
from fastapi import APIRouter, Depends, FastAPI, Query, Request
from fastapi.concurrency import run_in_threadpool
from psycopg_pool import AsyncConnectionPool
from pydantic import ValidationError

from agents_orchestrator import credential, inactivity, rendering
from agents_orchestrator.api import (
    credential_gate,
    schemas,
    spec_start,
    usage_gate,
    vault_client,
    vault_refs,
)
from agents_orchestrator.api import overrides as overrides_api
from agents_orchestrator.api.errors import ApiError, not_found, not_manageable, project_error
from agents_orchestrator.api.service_auth import calling_service
from agents_orchestrator.api.usage_gate import UsageSource
from agents_orchestrator.api.vault_client import Pin, VaultClient
from agents_orchestrator.cache.save_rule import transcripts_run, transcripts_skip
from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import (
    hooks,
    leadership,
    presets,
    projects,
    queue,
    session_messaging,
    views,
)
from agents_orchestrator.db import sessions as repo
from agents_orchestrator.labels import normalize_labels
from agents_orchestrator.settings import Settings
from agents_orchestrator.spec import (
    HOOK_EVENT_SPECS,
    INIT_DIR,
    PERMISSION_MODES,
    WORKDIR_ROOT,
    Ref,
    SessionSpec,
    SpecInvalid,
    fill_resource_defaults,
    generated_slug,
    init_scripts_hash,
    transcripts_enabled,
    validate_slug,
    validate_spec,
)
from agents_orchestrator.tokens import tokens_for

log = logging.getLogger(__name__)


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_pool(request: Request) -> AsyncConnectionPool:
    return request.app.state.pool


def get_usage(request: Request) -> UsageSource | None:
    return request.app.state.usage


Pool = Annotated[AsyncConnectionPool, Depends(get_pool)]
Cfg = Annotated[Settings, Depends(get_settings)]
Usage = Annotated[UsageSource | None, Depends(get_usage)]

router = APIRouter(prefix="/api/v1")

_CREATE_LOCK = 0x4F524348  # serialises session creation so max_sessions cannot be overshot


def _init_edited(session: repo.Session) -> bool:
    """True when a run exists (not skipped) and the stored scripts differ from the ones it ran."""
    init = session.status.get("init")
    if not isinstance(init, dict) or init.get("state") in (None, "skipped"):
        return False
    try:
        rendered = rendering.render_init_scripts(session)
    except TemplateError:
        return True
    return init.get("scripts_hash") != init_scripts_hash(session.spec.init_scripts, rendered)


def _closes_at(session: repo.Session) -> datetime | None:
    """The next autoclose ask: one lifetime after creation or after the last ask."""
    after = session.spec.autoclose_after_seconds
    if after is None:
        return None
    start = max(session.created_at, session.autoclose_asked_at or session.created_at)
    return start + timedelta(seconds=after)


def _inactivity(
    session: repo.Session, last_update: datetime | None, settings: Settings
) -> tuple[datetime | None, datetime | None]:
    """`reminder_at` and `inactivity_closes_at`: the quiet clock plus each effective limit, null
    when that limit is off (superleaders have both off); no reminder while a close is pending."""
    limits = inactivity.effective(session.spec, settings)

    def due(seconds: int) -> datetime | None:
        if last_update is None or seconds == 0:
            return None
        return last_update + timedelta(seconds=seconds)

    reminder = None if session.close_requested_at is not None else due(limits.reminder_seconds)
    return reminder, due(limits.close_seconds)


def _last_backup(run: object) -> schemas.BackupRun | None:
    if not isinstance(run, dict) or run.get("state") != "saved":
        return None
    return schemas.BackupRun(finished_at=run["finished_at"], bytes=run["bytes"])


def session_backup(session: repo.Session, settings: Settings) -> schemas.SessionBackup:
    """What a discard would save: the transcripts, by the reconciler's own rule
    (`transcripts_skip`), and whether the workdir is a saved volume."""
    spec = session.spec
    if not transcripts_enabled(spec):
        transcripts, reason = False, "no_session_cache"
    elif not settings.cache_available:
        transcripts, reason = False, "cache_not_configured"
    else:
        skip = transcripts_skip(True, session.status)
        transcripts, reason = skip is None, skip
    return schemas.SessionBackup(
        workdir=transcripts_enabled(spec),
        transcripts=transcripts,
        reason=reason,
        last_transcripts_backup=_last_backup(transcripts_run(session.status, "save")),
    )


def _vault_views(session: repo.Session) -> dict[str, schemas.VaultPinView]:
    out = {}
    for name, pin in session.secret_versions.items():
        if not isinstance(pin, dict):  # a legacy pin (ps-* Secret name), not a vault pin
            continue
        var = session.spec.env.get(name)
        out[name] = schemas.VaultPinView(
            entry=var.vault if var else None,
            entry_env=var.env if var else None,
            version=pin.get("version"),
            protected="secret" in pin,
        )
    return out


def _view(session: repo.Session, agg: dict | None, settings: Settings) -> schemas.SessionView:
    agg = agg or {}
    last_update = agg.get("last_update")
    reminder_at, inactivity_closes_at = _inactivity(session, last_update, settings)
    return schemas.SessionView(
        id=session.id,
        slug=session.slug,
        spec=session.spec,
        vault=_vault_views(session),
        desired=session.desired,
        status=session.status,
        generation=session.generation,
        observed_generation=session.observed_generation,
        created_at=session.created_at,
        preset_id=session.preset_id,
        preset_name=session.preset_name,
        summary=views.summarize(session, agg, settings),
        hive=session.spec.hive,
        max_replicas=session.spec.max_replicas or session.spec.replicas,
        static=session.spec.static,
        leader_agent_id=agg.get("leader_agent_id"),
        leader_epoch=agg.get("leader_epoch"),
        leader_since=agg.get("leader_since"),
        leader_reason=agg.get("leader_reason"),
        closes_at=_closes_at(session),
        init_edited_since_run=_init_edited(session),
        backup=session_backup(session, settings),
        close_requested_at=session.close_requested_at,
        close_reason=session.close_reason,
        close_kind=session.close_kind,
        close_deadline_at=session.close_deadline_at,
        inactivity_reminded_at=session.inactivity_reminded_at,
        last_update_at=last_update,
        last_user_message_at=session.last_user_message_at,
        reminder_at=reminder_at,
        inactivity_closes_at=inactivity_closes_at,
        created_by_service=session.created_by_service,
        created_by_session=session.created_by_session,
        labels=session.labels,
        project=session.project,
        extra_projects=list(session.extra_projects),
        parked_at=session.parked_at,
        parked_reason=session.parked_reason,
        parked_detail=session.parked_detail,
        usage_state=session.usage_state,
        overrides=_override_origins(session),
    )


def _override_origins(session: repo.Session) -> dict[str, schemas.OverrideOrigin] | None:
    """The session's stored override origins; a malformed entry is skipped, never a failed view."""
    if not session.overrides:
        return None
    out: dict[str, schemas.OverrideOrigin] = {}
    for field, entry in session.overrides.items():
        try:
            out[field] = schemas.OverrideOrigin.model_validate(entry)
        except ValidationError:
            log.warning("session %s: malformed override origin for %s skipped", session.slug, field)
    return out or None


def agent_view(r: dict) -> schemas.AgentView:
    known = r["context_pct"] is not None or r["context_used_tokens"] is not None
    return schemas.AgentView(
        id=r["id"],
        ordinal=r["ordinal"],
        pod_name=r["pod_name"],
        ready=r["ready"],
        state=r["state"] or "unknown",
        free_since=r["free_since"],
        current_turn_id=r["current_turn_id"],
        context=schemas.AgentContext(
            used_tokens=r["context_used_tokens"],
            window_tokens=r["context_window_tokens"],
            used_percentage=r["context_pct"],
        )
        if known
        else None,
        context_pct=r["context_pct"],
        leader=bool(r.get("leader")),
        peers=len(r["peers"] or []),
        gone=r["gone_at"] is not None,
        attention=schemas.AgentAttention(reason=r["waiting_reason"], since=r["waiting_since"])
        if r["waiting_reason"]
        else None,
        bootstrap=_bootstrap_view(r["bootstrap_step"]),
        bootstrap_failure=_bootstrap_view(r["bootstrap_failure"])
        or _start_failure_view(r["start_failure"]),
        permission_mode_state=r["permission_mode_state"],
        permission_mode_reason=r["permission_mode_reason"],
        auth_state=r["auth_state"],
        auth_reason=r["auth_reason"],
    )


def _start_failure_view(failure: dict | None) -> schemas.AgentBootstrapStep | None:
    if not failure:
        return None
    return schemas.AgentBootstrapStep(
        step=failure["step"],
        status="failed",
        message=failure.get("message"),
        started_at=None,
        finished_at=None,
        log_tail=failure.get("log_tail"),
    )


def _bootstrap_view(step: dict | None) -> schemas.AgentBootstrapStep | None:
    return schemas.AgentBootstrapStep(**step) if step else None


async def one_view(conn, session: repo.Session, settings: Settings) -> schemas.SessionView:
    aggs = await views.session_aggregates(conn, session.id)
    return _view(session, aggs.get(session.id), settings)


def check_spec(
    spec: SessionSpec,
    settings: Settings,
    stored: SessionSpec | None = None,
) -> SessionSpec:
    """Validate the spec and return it with empty resource keys filled from the defaults.

    A model, effort or image equal to the one in `stored` is accepted even when it has left the
    settings lists; scheduling and preset creation pass no `stored` and validate fully.
    """
    try:
        validate_spec(spec, settings, stored)
    except SpecInvalid as exc:
        raise ApiError(422, "invalid_request", "; ".join(exc.errors)) from None
    return fill_resource_defaults(spec, settings)


async def hold_project(conn, slug: str) -> None:
    """The project a new preset or session is placed into must exist and be active (422
    `unknown_project`, `project_archived`). The row is held FOR SHARE until the caller's
    transaction ends, so it cannot be archived, nor a project secret be written under the
    privileged-project rule, while the save is in flight. Lock order: the project row is always
    taken before the preset or session row."""
    try:
        await projects.require_active(conn, slug, lock="share")
    except (projects.UnknownProject, projects.ProjectArchived) as exc:
        raise project_error(exc) from None


@router.get("/meta", response_model=schemas.Meta)
async def meta(settings: Cfg) -> schemas.Meta:
    hook = settings.discard_hook()
    return schemas.Meta(
        defaults=schemas.MetaDefaults(
            model=settings.default_model,
            effort=settings.default_effort,
            workdir=SessionSpec.model_fields["workdir"].default,
            resources=schemas.MetaResources(**settings.default_resources()),
            any_mcp_config=settings.default_any_mcp_config(),
            discard_hook=hook.kind if hook else "none",
            replicas=settings.default_replicas,
            auto_compact_pct=settings.default_auto_compact_pct,
            pvc_size=settings.pvc_size,
            storage_class=settings.pvc_storage_class,
            max_attempts=SessionSpec.model_fields["max_attempts"].default,
        ),
        agent_image=settings.agent_image,
        agent_images=sorted(settings.image_allowlist()),
        models=list(settings.models),
        efforts=list(settings.efforts),
        caps=schemas.MetaCaps(
            max_replicas=settings.max_replicas,
            max_pvc_size=settings.max_pvc_size,
            max_sessions=settings.max_sessions,
            volume_storage_class=settings.volume_storage_class,
            volume_max_size=settings.volume_max_size,
            volume_default_size=settings.volume_default_size,
            volume_max_per_preset=settings.volume_max_per_preset,
        ),
        discard_hook=hook.kind if hook else "none",
        cache=schemas.MetaCache(
            available=settings.cache_available, max_bytes=settings.cache_max_bytes
        ),
        kube_cluster_access=schemas.MetaKubeClusterAccess(
            available=settings.kube_cluster_access_available
        ),
        kube_namespace_access=schemas.MetaKubeNamespaceAccess(
            available=settings.kube_namespace_access_available,
            namespaces=settings.kube_namespace_access_namespaces,
            tiers=settings.kube_namespace_access_tiers,
        ),
        docker=schemas.MetaDocker(
            available=settings.docker_available,
            storage=settings.docker_storage,
            max_storage=settings.max_docker_storage,
            max_cpu=settings.max_docker_cpu,
            max_memory=settings.max_docker_memory,
        ),
        hook_events=[schemas.MetaHookEvent(**asdict(e)) for e in HOOK_EVENT_SPECS],
        permission_modes=[schemas.MetaPermissionMode(**m) for m in PERMISSION_MODES],
        usage=schemas.MetaUsage(
            configured=settings.usage_available, quota_default_pct=settings.usage_quota_default
        ),
        inactivity=schemas.MetaInactivity(
            reminder_seconds=settings.inactivity_reminder_seconds,
            close_seconds=settings.inactivity_close_seconds,
            handoff_seconds=settings.inactivity_handoff_seconds,
        ),
        credential=schemas.MetaCredential(
            expires_at=settings.claude_credential_expires_at,
            phase=credential.phase(
                datetime.now(UTC),
                settings.claude_credential_expires_at,
                settings.credential_warn_days,
                settings.credential_refuse_hours,
            ),
            warn_days=settings.credential_warn_days,
            refuse_hours=settings.credential_refuse_hours,
        ),
        mindmap=settings.mindmap_available,
    )


async def list_views(
    conn,
    settings: Settings,
    *,
    label: list[str] | None,
    project: str | None,
    superleaders: bool,
    slug: str | None,
    scope: tuple[str, ...] | None = None,
) -> list[schemas.SessionView]:
    """The session list behind the main port and the admin route: `label` (any match among live
    sessions), `project` (422 `unknown_project`; an archived one still lists), `superleaders`
    adds every superleader session to a project filter, `slug` is an exact match, `scope` (the
    admin caller's projects; None: every project) keeps the sessions of those projects."""
    try:
        wanted = normalize_labels(label, allow_reserved=True) if label else None
    except ValueError as exc:
        raise ApiError(422, "invalid_request", str(exc)) from None
    if project is not None and await projects.get_project(conn, project) is None:
        raise project_error(projects.UnknownProject(project))
    found = await repo.list_sessions(
        conn,
        labels=wanted,
        project=project,
        slug=slug,
        superleaders=superleaders,
        projects=scope,
    )
    aggs = await views.session_aggregates(conn)
    return [_view(c, aggs.get(c.id), settings) for c in found]


@router.get("/sessions", response_model=list[schemas.SessionView])
async def list_sessions(
    pool: Pool,
    settings: Cfg,
    label: Annotated[list[str] | None, Query()] = None,
    project: str | None = None,
    superleaders: Literal["include"] | None = None,
    slug: str | None = None,
) -> list[schemas.SessionView]:
    """All sessions. `label` (repeatable) keeps live sessions that carry any of the labels;
    `project` keeps that project's sessions (422 `unknown_project`; an archived one still
    lists), and with `superleaders=include` every superleader session is added; `slug` is an
    exact match. The filters combine."""
    async with pool.connection() as conn:
        return await list_views(
            conn,
            settings,
            label=label,
            project=project,
            superleaders=superleaders == "include",
            slug=slug,
        )


async def create(  # noqa: C901, PLR0912
    pool,
    settings: Settings,
    body: schemas.CreateSession,
    creator: str | None = None,
    created_by_session: uuid.UUID | None = None,
    *,
    usage: UsageSource | None,
    vault: VaultClient | None,
    taskboard: httpx.AsyncClient,
) -> schemas.SessionView:
    """Create a session from a spec or a preset; shared by the main port and the admin routes.
    `creator` is the trigger service on the service port; `created_by_session` the superleader
    that created it through the admin routes. `usage` is the usage gate's source (None: gate
    off), keyword-only with no default so no caller can skip the gate: the usage is read before
    the create lock (no network I/O under it) and judged against the resolved spec's quota
    inside the transaction, so a refusal (409 `usage_quota` or `usage_soft_quota`) rolls the insert
    back.

    A preset with vault refs is pinned through the vault first (`vault`, also before and outside
    the create lock): the session id is generated here and given to the row, the pins land in
    `secret_versions`, and any failure after the pin releases them again. A spec body may not
    carry refs (422 `vault_ref_not_allowed`).

    With `spec_key` the spec is read from the taskboard (`taskboard`) before anything is stored
    (422 `unknown_spec`, 503 `taskboard_unavailable`), its rendered spec_start prompt follows the
    start prompt in the first message, and after the commit the session becomes the spec's
    assignee (a failure there is logged: the session already exists)."""
    credential_gate.check(settings, datetime.now(UTC))
    if (body.spec is None) == (body.preset_id is None):
        raise ApiError(422, "invalid_request", "exactly one of spec or preset_id")
    if (body.overrides is not None or body.entrypoint is not None) and body.preset_id is None:
        raise ApiError(422, "overrides_need_preset", "overrides apply to a preset only")
    if body.entrypoint is not None and creator is None:
        raise ApiError(
            422, "entrypoint_service_only", "an entrypoint is given by a trigger service only"
        )
    if created_by_session is not None and body.spec is not None:
        raise ApiError(422, "preset_required", "the superleader creates sessions from a preset")
    if body.spec is not None:
        if body.slug is None:
            raise ApiError(422, "invalid_request", "slug is required with spec")
        body_spec = body.spec
        if body_spec.vault_refs:
            raise vault_refs_not_allowed(sorted(body_spec.vault_refs))
        if body_spec.volumes:
            raise ApiError(
                422, "volumes_preset_only", "volumes come from the preset only; attach in a preset"
            )
        spec = await run_in_threadpool(check_spec, body_spec, settings)
    if body.slug is not None:
        try:
            validate_slug(body.slug)
        except ValueError as exc:
            raise ApiError(422, "invalid_request", str(exc)) from None
    started = (
        await spec_start.prepare(taskboard, settings, body.spec_key, body.spec_trigger)
        if body.spec_key is not None
        else None
    )
    windows = await usage.current() if usage is not None else None
    pinned = await _pin_preset(pool, vault, body.preset_id, created_by_session)
    soft_drop = overrides_api.SoftDrop()
    async with pool.connection() as conn:
        try:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_CREATE_LOCK,))
                if await repo.count_active(conn) >= settings.max_sessions:
                    raise ApiError(
                        409,
                        "session_limit",
                        f"at most {settings.max_sessions} sessions are allowed",
                    )
                if body.preset_id is None:
                    project = body.project or projects.DEFAULT
                    await hold_project(conn, project)
                    session = await _insert(
                        conn,
                        body.slug,
                        spec,
                        created_by_service=creator,
                        created_by_session=created_by_session,
                        project=project,
                    )
                else:
                    session = await _create_from_preset(
                        conn,
                        body.preset_id,
                        body.slug,
                        settings,
                        creator,
                        created_by_session,
                        project=body.project,
                        pinned=pinned,
                        overrides=body.overrides,
                        entrypoint=body.entrypoint,
                        soft_drop=soft_drop,
                    )
                spec_start.check_project(started, session)
                usage_gate.check(
                    windows,
                    session.spec.usage_quota,
                    settings.usage_quota_default,
                    datetime.now(UTC),
                )
                spec_text = (
                    await run_in_threadpool(started.render, session.spec.spec_start_prompt)
                    if started
                    else None
                )
                await _queue_start_prompt(conn, session, spec_text)
        except Exception:
            # the transaction has rolled back: no row names the pins, so free them now
            if pinned is not None and vault is not None:
                await vault.release(pinned.session_id)
            raise
        _log_soft_drop(settings, session, soft_drop)  # only once the session is stored
        await _assign_spec(taskboard, settings, session, started)
        return await one_view(conn, session, settings)


def _log_soft_drop(
    settings: Settings, session: repo.Session, soft_drop: overrides_api.SoftDrop
) -> None:
    """Log a soft limit that was dropped because it was not below the default hard limit."""
    if soft_drop.limit is None:
        return
    origin, soft = soft_drop.limit
    log.info(
        "session %s (preset %s): soft limit %s%% of %s dropped, not below the default"
        " hard limit %s%%",
        session.slug,
        session.preset_name,
        soft,
        origin,
        settings.usage_quota_default,
    )


async def _assign_spec(
    taskboard: httpx.AsyncClient,
    settings: Settings,
    session: repo.Session,
    started: spec_start.SpecStart | None,
) -> None:
    """Assign the spec (if any) after the create committed; a failure is logged, never
    returned: an error answer would make the caller retry into a second session."""
    if started is None:
        return
    try:
        await spec_start.assign(taskboard, settings, session, started)
    except ApiError as exc:
        log.error("session %s: spec %s not assigned: %s", session.slug, started.key, exc.code)


async def _queue_start_prompt(conn, session: repo.Session, spec_text: str | None) -> None:
    """Queue the rendered start prompt, then the spec_start prompt (`spec_text`), as the
    session's first message (T-63, S-251).

    Its own message, in the create transaction: the dispatcher claims nothing else of the
    session until it is sent, failed or cancelled. An empty render queues nothing.
    """
    text = ""
    if session.spec.start_prompt is not None:
        context = rendering.session_context("web_chat_start", session)
        try:
            text = await run_in_threadpool(
                rendering.render_text, session.spec.start_prompt, context
            )
        except TemplateError as exc:
            raise ApiError(422, "invalid_request", f"start_prompt: {exc.message}") from exc
    text = "\n\n".join(part for part in (text, spec_text) if part)
    if text:
        await queue.enqueue_message(
            conn, session.id, text, lane="regular", carries_start_prompt=True
        )


# What `create` raises, described once for every route that calls it (main POST /sessions, admin
# POST /sessions; the overrides check route reuses the pieces it really raises).
OVERRIDE_NOT_TIGHTER = (
    "override_not_tighter: {writer} overrides loosen the preset's usage_quota, resources or "
    "replica ceiling"
)
PRIVILEGED_TARGET = (
    "privileged_target: {writer} overrides give a privileged preset another start prompt"
)
MCP_HUMAN_ONLY = (
    "override_field_not_allowed: {writer} overrides add MCP servers (mcp_servers), which only a "
    "human may"
)
PRESET_MIGRATION_PENDING = (
    "preset_migration_pending: the preset still carries the removed `backup` entries and the "
    "volume migration has not moved them yet"
)
CREATE_403: dict[str, str] = {
    "description": OVERRIDE_NOT_TIGHTER.format(writer="an agent or service writer's")
    + "; "
    + PRIVILEGED_TARGET.format(writer="an agent writer's")
    + "; "
    + MCP_HUMAN_ONLY.format(writer="an agent or service writer's")
}
CREATE_404: dict[str, str] = {"description": "not_found: no preset has that id"}
CREATE_409: dict[str, str] = {
    "description": PRESET_MIGRATION_PENDING
    + "; conflict: the preset changed or moved to another project meanwhile, or the slug is "
    "taken or could not be generated; session_limit: the session limit is reached; "
    "credential_expiring: the Claude credential is inside its refuse margin; usage_quota: a "
    "usage window is over the quota; usage_soft_quota: the weekly soft limit is reached"
}
CREATE_503: dict[str, str] = {
    "description": "vault_unavailable: the preset has vault references and agents-vault cannot "
    "answer or is not configured; taskboard_unavailable: `spec_key` is given and the taskboard "
    "cannot answer or is not configured"
}
CREATE_RESPONSES: dict[int | str, dict[str, Any]] = {
    403: CREATE_403,
    404: CREATE_404,
    409: CREATE_409,
    503: CREATE_503,
}


@router.post(
    "/sessions",
    status_code=201,
    response_model=schemas.SessionView,
    responses=CREATE_RESPONSES,
)
async def create_session(
    body: schemas.CreateSession,
    request: Request,
    pool: Pool,
    settings: Cfg,
    usage: Usage,
) -> schemas.SessionView:
    return await create(
        pool,
        settings,
        body,
        calling_service(request),
        usage=usage,
        vault=request.app.state.vault,
        taskboard=spec_start.http_client(request.app),
    )


def hook_starter(app: FastAPI) -> hooks.Start:
    """Start the session a fired fresh_start hook of a gone owner moves into (S-271): `create`
    from the owner's preset in its project, as its superleader if one created it. An active
    session that already has the slug (a concurrent fire made it) is adopted; any refusal is
    logged and the hook stays where it is."""

    async def start(owner: hooks.Owner) -> uuid.UUID | None:
        slug = owner.wake_slug
        body = schemas.CreateSession(preset_id=owner.preset_id, project=owner.project, slug=slug)
        try:
            view = await create(
                app.state.pool,
                app.state.settings,
                body,
                created_by_session=owner.created_by_session,
                usage=app.state.usage,
                vault=app.state.vault,
                taskboard=spec_start.http_client(app),
            )
        except ApiError as exc:
            if exc.status == 409 and exc.code == "conflict":
                async with app.state.pool.connection() as conn:
                    found = await repo.get_by_slug(conn, slug)
                if found is not None and found.desired == "active":
                    return found.id
            log.warning("hook H-%s: session %s not started: %s", owner.hook_id, slug, exc.code)
            return None
        log.info("hook H-%s: owner %s is gone; started %s", owner.hook_id, owner.slug, slug)
        return view.id

    return start


_SLUG_ATTEMPTS = 5


def vault_refs_not_allowed(envs: list[str]) -> ApiError:
    """422 for a vault ref a session may not carry: refs enter a session only from its preset."""
    return ApiError(
        422,
        "vault_ref_not_allowed",
        "vault references come from the preset only: " + ", ".join(envs),
        extra={"envs": envs},
    )


@dataclass(frozen=True)
class Pinned:
    """What was pinned at the vault for a session about to be created, and what it was pinned
    against: the locked preset must still say the same (`_create_from_preset`)."""

    session_id: uuid.UUID
    refs: dict[str, Ref]
    labels: list[str]
    pins: dict[str, Pin]


async def _pin_preset(
    pool,
    vault: VaultClient | None,
    preset_id: uuid.UUID | None,
    created_by_session: uuid.UUID | None,
) -> Pinned | None:
    """Read the preset unlocked and, when its spec has vault refs, pin them under a fresh session
    id. No lock is held here: the vault is a network call. None without refs (no vault call)."""
    if preset_id is None:
        return None
    async with pool.connection() as conn:
        preset = await presets.get(conn, preset_id)
    if preset is None:
        return None  # the transaction answers 404
    _writable(preset, created_by_session)
    refs = vault_refs.refs_in(preset.spec)
    if not refs:
        return None
    client = vault_client.vault_of_client(vault)
    session_id = uuid.uuid4()
    labels = vault_client.effective_labels(preset)
    pins = await vault_refs.pin_refs(client, session_id, refs, labels)
    return Pinned(session_id, refs, labels, pins)


async def _insert(conn, slug: str, spec: SessionSpec, **provenance) -> repo.Session:
    try:
        return await repo.create(conn, slug, spec, **provenance)
    except repo.SessionExists:
        raise ApiError(409, "conflict", f"session {slug!r} already exists") from None


PLACE_ATTEMPTS = 3


def _writable(preset: presets.Preset, created_by_session: uuid.UUID | None) -> None:
    """A superleader (admin create) starts sessions only from manageable presets: it may read
    any other, but the write is 403 `not_manageable` (decision 388)."""
    if created_by_session is not None and not preset.superleader_manageable:
        raise not_manageable("preset")


async def _placed_preset(
    conn,
    preset_id: uuid.UUID,
    project: str | None,
    created_by_session: uuid.UUID | None,
) -> tuple[presets.Preset, str, list[str]]:
    """The preset (held FOR SHARE), the project the session goes into and its extra projects
    (the preset's, T-120), every project row held FOR SHARE and active, locked in the epic's
    order: project rows first, then the preset row. The preset's own project and extra projects
    are read unlocked first and confirmed under the preset lock; a preset moved or regranted
    meanwhile is read again."""
    for _ in range(PLACE_ATTEMPTS):
        peek = await presets.get(conn, preset_id)
        if peek is None:
            raise not_found("preset")
        _writable(peek, created_by_session)
        target = peek.project if project is None else project
        extras = [p for p in peek.extra_projects if p != target]
        for slug in (target, *extras):
            await hold_project(conn, slug)
        preset = await presets.get_for_share(conn, preset_id)
        if preset is None:
            raise not_found("preset")
        _writable(preset, created_by_session)
        if (project is not None or preset.project == target) and (
            preset.extra_projects == peek.extra_projects
        ):
            return preset, target, extras
    raise ApiError(409, "conflict", "the preset moved to another project meanwhile; retry")


async def preset_spec(
    preset: presets.Preset,
    settings: Settings,
    levels: list[overrides_api.Level],
    soft_drop: overrides_api.SoftDrop | None = None,
) -> tuple[SessionSpec, dict[str, dict[str, Any]]]:
    """The session spec a create from `preset` gets with these override levels, checked against
    the current settings, and the value and origin of each overridden field (`overrides.merge`,
    which records an overtaken soft limit it dropped in `soft_drop`)."""
    raw = dict(preset.spec)
    if not raw.get("backup"):  # an empty or null key is leftover, never a pending migration
        raw.pop("backup", None)
    else:
        raise ApiError(
            409,
            "preset_migration_pending",
            f"preset '{preset.name}' still has backup entries; the volume migration has not "
            "moved them yet",
        )
    raw.setdefault("replicas", settings.default_replicas)
    raw, origins = overrides_api.merge(
        raw,
        levels,
        default_quota=settings.usage_quota_default,
        default_resources=settings.default_resources(),
        soft_drop=soft_drop,
    )
    try:
        spec = await run_in_threadpool(check_spec, SessionSpec.model_validate(raw), settings)
    except ValidationError as exc:
        # loc and message only: the pydantic text echoes the input (the spec and its env)
        found = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}".removeprefix(": ")
            for e in exc.errors()
        )
        raise ApiError(422, "invalid_request", f"preset '{preset.name}': {found}") from None
    except ApiError as exc:
        raise ApiError(422, "invalid_request", f"preset '{preset.name}': {exc.message}") from None
    return spec, origins


async def _create_from_preset(
    conn,
    preset_id: uuid.UUID,
    slug: str | None,
    settings: Settings,
    created_by_service: str | None = None,
    created_by_session: uuid.UUID | None = None,
    *,
    project: str | None = None,
    pinned: Pinned | None = None,
    overrides: schemas.SessionOverrides | None = None,
    entrypoint: schemas.EntrypointRef | None = None,
    soft_drop: overrides_api.SoftDrop | None = None,
) -> repo.Session:
    """Snapshot the preset's spec, filled and validated against the current settings. The
    session goes into `project`, else the preset's project (`_placed_preset`). `pinned` is what
    the vault pinned for it; a preset whose refs or effective labels moved since is 409.
    `entrypoint` and `overrides` change the snapshot before it is validated (`preset_spec`), so
    before the policy and the usage gate see it; an overtaken soft limit dropped from it is
    recorded in `soft_drop`."""
    preset, project, extras = await _placed_preset(conn, preset_id, project, created_by_session)
    refs = vault_refs.refs_in(preset.spec)
    if refs != (pinned.refs if pinned else {}) or (
        pinned is not None and vault_client.effective_labels(preset) != pinned.labels
    ):
        raise ApiError(409, "conflict", "the preset changed meanwhile; retry")
    levels = [overrides_api.entrypoint_level(entrypoint)] if entrypoint is not None else []
    if overrides is not None:
        writer: overrides_api.Writer = "service" if created_by_service else "user"
        if created_by_session is not None:
            writer = "agent"
        levels.append(overrides_api.Level(overrides_api.MANUAL, overrides, writer))
    spec, origins = await preset_spec(preset, settings, levels, soft_drop)
    provenance = {
        "preset_id": preset.id,
        "preset_name": preset.name,
        "created_by_service": created_by_service,
        "secret_versions": {e: p.to_json() for e, p in pinned.pins.items()} if pinned else {},
        "session_id": pinned.session_id if pinned else None,
        "created_by_session": created_by_session,
        "labels": preset.labels,
        "project": project,
        "extra_projects": extras,
        "overrides": origins,
    }
    if slug is not None:
        return await _insert(conn, slug, spec, **provenance)
    for _ in range(_SLUG_ATTEMPTS):
        generated = generated_slug(preset.name)
        try:
            return await repo.create(conn, generated, spec, **provenance)
        except repo.SessionExists:
            continue
    raise ApiError(409, "conflict", "could not generate a free session slug; retry")


@router.get("/sessions/{session_id}", response_model=schemas.SessionView)
async def get_session(
    session_id: uuid.UUID,
    pool: Pool,
    settings: Cfg,
) -> schemas.SessionView:
    async with pool.connection() as conn:
        session = await repo.get(conn, session_id)
        if session is None:
            raise not_found("session")
        return await one_view(conn, session, settings)


@router.post(
    "/sessions/{session_id}/agent-token/verify",
    response_model=schemas.AgentTokenVerified,
    summary="Check an agent token of a live session the calling service created",
)
async def verify_agent_token(
    session_id: uuid.UUID,
    body: schemas.AgentTokenIn,
    request: Request,
    pool: Pool,
    settings: Cfg,
) -> schemas.AgentTokenVerified:
    """Service port only. 200 when `token` is the agent token of this session, the session is
    active and the calling service created it; every other case (also the main port) answers
    the same 404 `not_found`, so the answer never says which part was wrong."""
    service = calling_service(request)
    if service is None:
        raise not_found("session")
    async with pool.connection() as conn:
        session = await repo.get(conn, session_id)
    expected = tokens_for(settings, session_id).agent
    presented = body.token.get_secret_value()
    matches = hmac.compare_digest(presented.encode(), expected.encode())
    if (
        session is None
        or session.created_by_service != service
        or session.desired != "active"
        or not matches
    ):
        raise not_found("session")
    return schemas.AgentTokenVerified(session_id=session_id)


@dataclass(frozen=True)
class Discarded:
    view: schemas.SessionView
    unanswered: list[session_messaging.Unhandled]
    by: str | None = None  # the discard reason when it flipped an active session, else None

    async def tell(self, conn, start: hooks.Start | None = None) -> None:
        """Queue the unanswered senders' `session_closed` notices (decision 1027) and fire the
        session_stopped hooks on this session (S-215; `start` for the fresh_start ones of gone
        owners, S-271). It commits the
        connection first, so the flip's row lock is gone before a notice share-locks a sender;
        call it with no other transaction of the caller's still wanting to roll back."""
        await conn.commit()
        await session_messaging.notify_unanswered(conn, self.view.slug, self.unanswered)
        if self.by is not None:
            await session_messaging.notify_superleaders(
                conn,
                f"{self.view.slug} is closing: discarded by {self.by}",
                notice=session_messaging.NOTICE_SESSION_CLOSED,
                exclude=[self.view.id],
            )
        await hooks.notify_stopped(conn, self.view.id, self.view.slug, start)


async def discard(
    conn, session_id: uuid.UUID, settings: Settings, *, by: str, force: bool = False
) -> Discarded:
    """Flip the session to deleting; `by` ('user' or 'session <slug>') is the logged reason.
    The caller runs `tell` once its outermost transaction committed."""
    before = await repo.get(conn, session_id)
    try:
        session, unanswered = await repo.request_delete(conn, session_id, force=force)
    except repo.SessionNotFound:
        raise not_found("session") from None
    flipped = before is not None and before.desired == "active"
    if flipped:
        repo.log_close(session_id, close_kind="discard", reason=by, step="discard")
    return Discarded(await one_view(conn, session, settings), unanswered, by if flipped else None)


# Documents the flag; `force_flag` reads it strictly (only `true` or `false`, no other parameter).
Force = Annotated[
    bool,
    Query(
        description="Abandon the session's owed pre-discard hooks (reason `forced`) so the"
        " discard finishes without them, also for a session already deleting; the workspace"
        " PVC is kept as the backup. Refused on the service port."
    ),
]


@router.delete("/sessions/{session_id}", status_code=202, response_model=schemas.SessionView)
async def discard_session(
    session_id: uuid.UUID,
    request: Request,
    pool: Pool,
    settings: Cfg,
    force: Force = False,
) -> schemas.SessionView:
    """Discard the session. On the service port a service may discard only a session it created
    itself; any other session answers 404 `not_found`, like an unknown one. `?force=true` (main
    port only) abandons the owed pre-discard hooks, also of a session already deleting."""
    service = calling_service(request)
    force = force_flag(request, allowed=service is None)
    async with pool.connection() as conn:
        if service is not None:
            # created_by_service never changes after insert, so check-then-discard needs no lock.
            session = await repo.get(conn, session_id)
            if session is None or session.created_by_service != service:
                raise not_found("session")
        done = await discard(conn, session_id, settings, force=force, by="user")
        await done.tell(conn, hook_starter(request.app))
    return done.view


def force_flag(request: Request, *, allowed: bool = True) -> bool:
    """The discard's only query parameter, `force` (`true` or `false`); anything else is 422, and
    `force=true` too when the caller may not force (`allowed` False)."""
    params = request.query_params
    if set(params) - {"force"}:
        raise ApiError(
            422,
            "invalid_request",
            "discard takes only the force parameter (main and admin ports); it always deletes"
            " everything",
        )
    value = params.getlist("force")
    if not value:
        return False
    if len(value) > 1 or value[0] not in ("true", "false"):
        raise ApiError(422, "invalid_request", "force must be true or false")
    if value[0] == "true" and not allowed:
        raise ApiError(422, "invalid_request", "this caller may not discard with force=true")
    return value[0] == "true"


@router.delete("/sessions/{session_id}/close", response_model=schemas.SessionView)
async def cancel_session_close(
    session_id: uuid.UUID,
    pool: Pool,
    settings: Cfg,
) -> schemas.SessionView:
    """Cancel a pending close request (Keep session); 200 even when none is pending, 409
    `session_deleting` once the session is flipped to deleting, 409 `usage_hard_limit` while the
    session is at the weekly usage hard limit (its usage close is not cancellable)."""
    async with pool.connection() as conn:
        try:
            session = await repo.cancel_close(conn, session_id)
        except repo.SessionNotFound:
            raise not_found("session") from None
        except repo.SessionBeingDeleted:
            raise ApiError(
                409, "session_deleting", "the session is already being discarded"
            ) from None
        except repo.UsageHardLimit:
            raise ApiError(
                409,
                "usage_hard_limit",
                "the session is at the weekly usage hard limit and cannot be kept",
            ) from None
        return await one_view(conn, session, settings)


@router.delete("/sessions/{session_id}/park", response_model=schemas.SessionView)
async def resume_parked_session(
    session_id: uuid.UUID,
    pool: Pool,
    settings: Cfg,
) -> schemas.SessionView:
    """Resume a session parked by the runaway guard: its queue flows again and the guard windows
    restart; 200 even when it is not parked, 409 once the session is flipped to deleting."""
    async with pool.connection() as conn:
        try:
            session = await repo.resume(conn, session_id)
        except repo.SessionNotFound:
            raise not_found("session") from None
        except repo.SessionBeingDeleted:
            raise ApiError(
                409, "session_deleting", "the session is already being discarded"
            ) from None
        return await one_view(conn, session, settings)


def init_scripts_view(
    conn, session: repo.Session, settings: Settings, preset_updated: bool = False
) -> schemas.InitScriptsView:
    """The init scripts of a session with the last run; shared with the agent routes."""
    init = session.status.get("init")
    base = f"{WORKDIR_ROOT}/{session.spec.workdir}/{INIT_DIR}"
    return schemas.InitScriptsView(
        session_id=session.id,
        scripts=session.spec.init_scripts,
        preset_id=session.preset_id,
        preset_name=session.preset_name,
        status=schemas.InitStatus.model_validate(init) if isinstance(init, dict) else None,
        edited_since_run=_init_edited(session),
        script_path=f"{base}/init.sh",
        log_path=f"{base}/init.log",
        preset_updated=preset_updated,
    )


async def edit_init_scripts(
    conn,
    session_id: uuid.UUID,
    scripts: list[str],
    settings: Settings,
    *,
    same_project_preset: bool = False,
) -> schemas.InitScriptsView:
    """Validate and write the scripts to the session and its source preset; with
    `same_project_preset` (the agent route) only a preset in the session's project."""
    try:
        SessionSpec.model_validate({"init_scripts": scripts})
    except ValidationError as exc:
        msg = "; ".join(e["msg"].removeprefix("Value error, ") for e in exc.errors())
        raise ApiError(422, "invalid_request", msg) from None
    current = await repo.get(conn, session_id)
    if current is None:
        raise not_found("session")
    for i, script in enumerate(scripts):
        error, _ = await run_in_threadpool(
            rendering.problem, script, "init_script", current.spec.plain_env
        )
        if error is not None:
            hint = rendering.ESCAPE_HINT
            raise ApiError(422, "invalid_request", f"init_scripts[{i}]: {error} ({hint})")
    try:
        session, preset_updated = await repo.set_init_scripts(
            conn, session_id, scripts, same_project_preset=same_project_preset
        )
    except repo.SessionNotFound:
        raise not_found("session") from None
    except repo.SessionBeingDeleted:
        raise ApiError(409, "conflict", "session is being deleted") from None
    return init_scripts_view(conn, session, settings, preset_updated)


@router.get("/sessions/{session_id}/init-scripts", response_model=schemas.InitScriptsView)
async def get_init_scripts(
    session_id: uuid.UUID, pool: Pool, settings: Cfg
) -> schemas.InitScriptsView:
    async with pool.connection() as conn:
        session = await repo.get(conn, session_id)
        if session is None:
            raise not_found("session")
        return init_scripts_view(conn, session, settings)


@router.put("/sessions/{session_id}/init-scripts", response_model=schemas.InitScriptsView)
async def put_init_scripts(
    session_id: uuid.UUID, body: schemas.InitScriptsIn, pool: Pool, settings: Cfg
) -> schemas.InitScriptsView:
    async with pool.connection() as conn:
        return await edit_init_scripts(conn, session_id, body.scripts, settings)


@router.put("/sessions/{session_id}/permission-mode", response_model=schemas.PermissionModeView)
async def put_permission_mode(
    session_id: uuid.UUID, body: schemas.PermissionModeIn, pool: Pool
) -> schemas.PermissionModeView:
    """Set `spec.wrapper.permission_mode` on the session and its source preset.

    Applied by the normal config-hash rollout: idle pods restart, busy ones at the turn end.
    """
    async with pool.connection() as conn:
        try:
            session, preset_updated = await repo.set_permission_mode(
                conn, session_id, body.permission_mode
            )
        except repo.SessionNotFound:
            raise not_found("session") from None
        except repo.SessionBeingDeleted:
            raise ApiError(409, "conflict", "session is being deleted") from None
    return schemas.PermissionModeView(
        session_id=session.id,
        permission_mode=body.permission_mode,
        preset_id=session.preset_id,
        preset_name=session.preset_name,
        preset_updated=preset_updated,
    )


@router.patch("/sessions/{session_id}/labels", response_model=schemas.SessionView)
async def patch_labels(
    session_id: uuid.UUID, body: schemas.SessionLabelsIn, pool: Pool, settings: Cfg
) -> schemas.SessionView:
    """Replace the session's labels (an editable snapshot of its preset's)."""
    async with pool.connection() as conn:
        try:
            session = await repo.set_labels(conn, session_id, body.labels)
        except repo.SessionNotFound:
            raise not_found("session") from None
        return await one_view(conn, session, settings)


@router.patch("/sessions/{session_id}/project", response_model=schemas.SessionView)
async def patch_project(
    session_id: uuid.UUID, body: schemas.SessionProjectIn, pool: Pool, settings: Cfg
) -> schemas.SessionView:
    """Move a live session to another project. Scope is read live per request, so the move
    takes effect at once. A move is a new placement: the target must exist and be active (422
    `unknown_project`, `project_archived`); its row is locked before the session row."""
    async with pool.connection() as conn:
        async with conn.transaction():
            await hold_project(conn, body.project)
            try:
                session = await repo.set_project(conn, session_id, body.project)
            except repo.SessionNotFound:
                raise not_found("session") from None
            except repo.SessionBeingDeleted:
                raise ApiError(
                    409, "session_deleting", "the session is already being discarded"
                ) from None
        return await one_view(conn, session, settings)


@router.get("/sessions/{session_id}/agents", response_model=list[schemas.AgentView])
async def list_agents(session_id: uuid.UUID, pool: Pool) -> list[schemas.AgentView]:
    async with pool.connection() as conn:
        if await repo.get(conn, session_id) is None:
            raise not_found("session")
        rows = await views.agent_rows(conn, session_id)
    return [agent_view(r) for r in rows]


SCALE_STATUS = {
    "static_session": 409,
    "out_of_range": 422,
    "leader_would_leave": 409,
    "session_deleting": 409,
}


async def gate_scale_up(
    pool,
    usage: UsageSource | None,
    settings: Settings,
    session_id: uuid.UUID,
    replicas: int,
    *,
    caller_agent_id: uuid.UUID | None = None,
) -> None:
    """Refuse a scale-up inside the credential refuse margin (409 `credential_expiring`), then
    over the usage quota (409 `usage_quota`) or the weekly soft limit (409 `usage_soft_quota`),
    from the session's own snapshotted quota. The
    credential check runs with the usage gate off too. Scale-down and an unchanged count are
    never gated, nor is the usage check run when the gate is off;
    nor is a count `set_replicas` refuses on its own (missing, deleting, static, out of range),
    so its error stays the answer; that includes `not_leader` for a `caller_agent_id` that is
    not the session's leader, so a non-leader never sees `usage_quota`. Check-then-act: a
    concurrent scale between this read and `set_replicas` is not re-judged (fail-open, like
    missing data)."""
    async with pool.connection() as conn:
        session = await repo.get(conn, session_id)
        if session is None or session.desired != "active" or session.spec.static:
            return
        spec = session.spec
        if not spec.replicas < replicas <= (spec.max_replicas or spec.replicas):
            return
        if caller_agent_id is not None:
            leader = await agents_repo.leader_of(conn, session_id)
            if leader is None or leader[0] != caller_agent_id:
                return
    credential_gate.check(settings, datetime.now(UTC))
    if usage is not None:
        await usage_gate.enforce(usage, spec.usage_quota, settings.usage_quota_default)


async def scale(conn, session_id: uuid.UUID, replicas: int) -> schemas.ScaleResult:
    """Set spec.replicas in place (no caller agent: neither public route has a leader check).
    The usage gate is the caller's job and runs BEFORE it takes `conn`: `gate_scale_up` takes its
    own pool connection, so gating while holding one would nest two."""
    try:
        out = await repo.set_replicas(conn, session_id, replicas)
    except repo.SessionNotFound:
        raise not_found("session") from None
    except repo.ScaleRefused as exc:
        status = SCALE_STATUS.get(exc.code, 409)
        raise ApiError(status, exc.code, str(exc)) from None
    return schemas.ScaleResult(
        session_id=out.session_id,
        replicas=out.replicas,
        previous_replicas=out.previous_replicas,
        max_replicas=out.max_replicas,
    )


@router.post("/sessions/{session_id}/scale", status_code=202, response_model=schemas.ScaleResult)
async def scale_session(
    session_id: uuid.UUID, body: schemas.ScaleRequest, pool: Pool, settings: Cfg, usage: Usage
) -> schemas.ScaleResult:
    """Set spec.replicas in place (no caller agent: the public route has no leader check).
    A scale-up over the usage quota is refused 409 `usage_quota`, at the weekly soft limit
    409 `usage_soft_quota`."""
    await gate_scale_up(pool, usage, settings, session_id, body.replicas)
    async with pool.connection() as conn:
        return await scale(conn, session_id, body.replicas)


@router.post(
    "/sessions/{session_id}/leader", status_code=202, response_model=schemas.LeadershipRequested
)
async def make_leader(
    session_id: uuid.UUID, body: schemas.MakeLeaderIn, pool: Pool
) -> schemas.LeadershipRequested:
    """Queue a user leadership override; the dispatcher decides at apply time."""
    async with pool.connection() as conn:
        session = await repo.get(conn, session_id)
        if session is None:
            raise not_found("session")
        target = await agents_repo.get_agent(conn, body.agent_id)
        if target is None or target.session_id != session_id:
            raise not_found("agent")
        if session.spec.alone:
            raise ApiError(409, "alone", "a single-agent session has no leader to change")
        request_id = await leadership.insert_request(
            conn, session_id, "user", None, target.id, "user", None
        )
    return schemas.LeadershipRequested(request_id=request_id)
