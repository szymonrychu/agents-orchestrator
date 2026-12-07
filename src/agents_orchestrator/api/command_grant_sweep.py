"""Command grants in the wrapper (S-230 step 2): push the live grants of a session into the managed
settings of its pods, and sweep expired grants away.

A pod belongs to one orchestrator session, and the managed file is shared by the pod, so the
overlay of a pod is the session preset's overlay plus the live grants of that session
(`compose_overlay`). `push_session` PUTs it to every ready agent of the session; a session whose
push failed is kept in `app.state.grant_push_failed` (in memory: a restart forgets it, and the
bootstrapper pushes the grants again whenever a pod is bootstrapped) and the sweep retries it.
Each pass of the sweep deletes the expired grants and pushes every session that lost one or whose
last push failed, so an overlay without the rule replaces the one that carried it.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime

from fastapi import FastAPI

from agents_orchestrator.api.workspace import get_client
from agents_orchestrator.command_grant_overlay import compose_overlay
from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import command_grants as grants_repo
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.settings import Settings
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper.client import WrapperClient
from agents_orchestrator.wrapper.models import WrapperError, WrapperUnreachable

log = logging.getLogger(__name__)


async def push_session(app: FastAPI, session_id: uuid.UUID) -> bool:
    """PUT the session's overlay to each of its ready pods; True when every pod took it."""
    settings: Settings = app.state.settings
    failed: set[uuid.UUID] = app.state.grant_push_failed
    async with app.state.pool.connection() as conn:
        session = await sessions_repo.get(conn, session_id)
        agents = [
            a
            for a in await agents_repo.list_agents(conn, session_id)
            if a.url and a.ready and a.gone_at is None
        ]
        grants = await grants_repo.list_live(conn, session_id, datetime.now(UTC))
    if session is None:
        failed.discard(session_id)
        return True
    preset = session.spec.wrapper.managed_settings if session.spec.wrapper else None
    overlay = compose_overlay(preset, [g.rule for g in grants]) or {}
    token = tokens_for(settings, session_id).auth
    taken = 0
    for agent in agents:
        client = WrapperClient(agent.url, token, http=get_client(app))
        try:
            await client.put_managed_settings(overlay)
            taken += 1
        except (WrapperError, WrapperUnreachable) as exc:
            log.warning("command grant push to %s failed: %s", agent.pod_name, type(exc).__name__)
    ok = taken == len(agents)
    (failed.discard if ok else failed.add)(session_id)
    log.info(
        "command grant push: session=%s grants=%d pods=%d pushed=%d",
        session.slug,
        len(grants),
        len(agents),
        taken,
    )
    return ok


async def sweep_once(app: FastAPI) -> None:
    """Delete the expired grants, then push each session that lost one or failed its last push."""
    async with app.state.pool.connection() as conn:
        lost = await grants_repo.delete_expired(conn, datetime.now(UTC))
    for session_id in sorted({*lost, *app.state.grant_push_failed}, key=str):
        try:
            await push_session(app, session_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            app.state.grant_push_failed.add(session_id)
            log.exception("command grant sweep push failed for session %s", session_id)


async def sweep(app: FastAPI) -> None:
    """Until cancelled: a pass every `command_grant_sweep_seconds`."""
    settings: Settings = app.state.settings
    while True:
        try:
            await sweep_once(app)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("command grant sweep failed; retrying next pass")
        await asyncio.sleep(settings.command_grant_sweep_seconds)
