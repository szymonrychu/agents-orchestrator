"""FastAPI app factory."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from psycopg_pool import AsyncConnectionPool

from agents_orchestrator import __version__, handover_transcript
from agents_orchestrator.api import (
    admin,
    admin_backups,  # noqa: F401  (registers its routes on admin.router)
    admin_handoffs,  # noqa: F401  (registers its routes on admin.router)
    admin_relay,
    admin_specs,  # noqa: F401  (registers its routes on admin.router)
    admin_volumes,  # noqa: F401  (registers its routes on admin.router)
    agent,
    artifacts,
    autoclose,
    backups,
    chat,
    command_grant_sweep,
    command_grants,
    credential_sweep,
    envelope,
    errors,
    forward,
    hook_events,
    messages,
    mindmap,
    presets,
    project_chat,
    project_grant_routes,
    project_post_sweep,
    projects,
    proposal_routes,
    proposal_sweep,
    room_projects,
    secret_store,
    session_labels,
    sessions,
    specs,
    streams,
    tasks,
    templates,
    volumes,
    workspace,
)
from agents_orchestrator.api.allowlist import PortGate, SourceAllowlist
from agents_orchestrator.api.errors import error_response
from agents_orchestrator.api.listener import Listener
from agents_orchestrator.api.origin import OriginAllowlist
from agents_orchestrator.api.secret_store import KubeApi
from agents_orchestrator.api.service_auth import ServiceGate
from agents_orchestrator.api.usage_gate import UsageSource
from agents_orchestrator.api.vault_client import VaultClient
from agents_orchestrator.db import migrate_volumes
from agents_orchestrator.db.pool import open_pool
from agents_orchestrator.settings import Settings


# Module level, not closures in `create_app`: FastAPI keeps a process-wide cache keyed by
# endpoint function (fastapi.dependencies.models), so an endpoint closing over its app pins
# that app, its routes and its state for the life of the process.
async def healthz() -> dict:
    return {"status": "ok"}


async def readyz(request: Request):
    try:
        async with request.app.state.pool.connection(timeout=3) as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:
        return error_response(503, "internal", f"database unavailable: {type(exc).__name__}")
    return JSONResponse({"status": "ready"})


def create_app(  # noqa: PLR0915
    settings: Settings,
    pool: AsyncConnectionPool | None = None,
    stream_poll_seconds: float = streams.DEFAULT_POLL_SECONDS,
    kube: KubeApi | None = None,
    usage_transport: httpx.AsyncBaseTransport | None = None,
    vault_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    owns_pool = pool is None
    listener = Listener(settings.database_url)
    usage = (
        UsageSource(
            settings.usage_url,
            settings.usage_token,
            settings.usage_cache_seconds,
            settings.usage_timeout_seconds,
            transport=usage_transport,
        )
        if settings.usage_available
        else None
    )

    vault = (
        VaultClient(settings.vault_url, settings.vault_token, transport=vault_transport)
        if settings.vault_available
        else None
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if owns_pool:
            app.state.pool = await open_pool(settings.database_url)
        await listener.start()
        # one-shot, in the background so the api serves meanwhile: preset backup entries become
        # volumes (S-77); never raises
        migration = asyncio.create_task(
            migrate_volumes.startup(app.state.pool, settings), name="volume_migration"
        )
        app.state.volume_migration_task = migration
        sweeper = asyncio.create_task(
            autoclose.sweep(
                app.state.pool,
                settings,
                usage,
                listener.subscribe([handover_transcript.SWEEP_CHANNEL]),
                sessions.hook_starter(app),
            ),
            name="autoclose",
        )
        app.state.autoclose_task = sweeper
        proposal_sweeper = asyncio.create_task(proposal_sweep.sweep(app), name="proposal_sweep")
        app.state.proposal_sweep_task = proposal_sweeper
        post_sweeper = asyncio.create_task(project_post_sweep.sweep(app), name="project_post_sweep")
        app.state.project_post_sweep_task = post_sweeper
        cred_sweeper = asyncio.create_task(credential_sweep.sweep(app), name="credential_sweep")
        app.state.credential_sweep_task = cred_sweeper
        grant_sweeper = asyncio.create_task(
            command_grant_sweep.sweep(app), name="command_grant_sweep"
        )
        app.state.command_grant_sweep_task = grant_sweeper
        try:
            yield
        finally:
            for task in (
                migration,
                sweeper,
                proposal_sweeper,
                post_sweeper,
                cred_sweeper,
                grant_sweeper,
            ):
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await listener.stop()
            await workspace.close_client(app)
            await chat.close_client(app)
            await tasks.close_client(app)
            await forward.close_client(app, mindmap.STATE_ATTR)
            await forward.close_client(app, admin_relay.STATE_ATTR)
            await secret_store.close_kube(app)
            if usage is not None:
                await usage.aclose()
            if vault is not None:
                await vault.aclose()
            if owns_pool:
                await app.state.pool.close()

    app = FastAPI(
        title="agents-orchestrator",
        version=__version__,
        lifespan=lifespan,
        openapi_url="/api/v1/openapi.json",
        docs_url="/api/v1/docs",
        redoc_url=None,
    )
    app.state.settings = settings
    app.state.pool = pool
    app.state.listener = listener
    app.state.wrapper_http = None
    app.state.grant_push_failed = set()  # sessions whose last overlay push failed (sweep retries)
    app.state.grant_push_locks = {}  # one asyncio.Lock per session id, see command_grant_sweep
    app.state.on_grants_changed = lambda session_id: command_grant_sweep.push_session(
        app, session_id
    )
    app.state.chat_http = None
    app.state.taskboard_http = None
    app.state.admin_http = None
    app.state.kube = kube  # given (tests) or built on first use by api.secret_store
    app.state.kube_owned = False
    app.state.stream_poll_seconds = stream_poll_seconds
    app.state.vault = vault  # the agents-vault client; None when unconfigured
    app.state.usage = usage  # the usage gate's source; None when the gate is off
    app.state.room_map = room_projects.RoomMap()  # chat room -> preset, for the scoped reads
    errors.install(app)
    app.include_router(sessions.router)
    app.include_router(agent.router)
    app.include_router(envelope.router)
    app.include_router(project_chat.router)
    app.include_router(admin.router)
    app.include_router(admin.session_router)
    app.include_router(admin.reader_router)
    app.include_router(admin.agent_router)
    app.include_router(admin.leader_router)
    app.include_router(admin.discard_router)
    app.include_router(command_grants.router)
    app.include_router(proposal_routes.proposal_router)
    app.include_router(chat.router)
    app.include_router(tasks.router)
    app.include_router(tasks.summary_router)
    app.include_router(tasks.approvals_router)
    app.include_router(specs.router)
    app.include_router(mindmap.router)
    app.include_router(session_labels.router)
    app.include_router(presets.router)
    app.include_router(proposal_routes.main_router)
    app.include_router(project_grant_routes.main_router)
    app.include_router(projects.router)
    app.include_router(artifacts.router)
    app.include_router(project_chat.main_router)
    app.include_router(templates.router)
    app.include_router(backups.router)
    app.include_router(volumes.router)
    app.include_router(messages.router)
    app.include_router(hook_events.router)
    app.include_router(streams.router)
    app.include_router(workspace.router)

    app.add_api_route("/healthz", healthz, include_in_schema=False)
    app.add_api_route("/readyz", readyz, include_in_schema=False)
    app.add_middleware(OriginAllowlist, origins=settings.allowed_origins)
    app.add_middleware(
        SourceAllowlist,
        networks=settings.allowed_networks(),
        skip_port=settings.agent_port,
        service_port=settings.service_port,
    )
    app.add_middleware(
        ServiceGate,
        service_port=settings.service_port,
        token_hashes=settings.service_token_hashes(),
        scopes=settings.service_scopes,
    )
    app.add_middleware(PortGate, agent_port=settings.agent_port, service_port=settings.service_port)
    return app
