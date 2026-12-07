"""Command grants in the wrapper (S-230 step 2): push the live grants of a session into the managed
settings of its pods, and sweep expired grants away.

A pod belongs to one orchestrator session, and the managed file is shared by the pod, so the
overlay of a pod is the session preset's overlay plus the live grants of that session
(`compose_overlay`). `push_session` PUTs it to every ready agent of the session; a session whose
push failed is kept in `app.state.grant_push_failed` (in memory: a restart forgets it, and the
bootstrapper pushes the grants again whenever a pod is bootstrapped) and the sweep retries it.
Each pass of the sweep pushes every session that holds an expired grant row or whose last push
failed; the overlay is composed from the live grants only, and the expired rows of a session are
deleted only after its push took, so a failed push leaves the rows and the next pass retries.
An expired grant can therefore stay on a pod for up to `command_grant_sweep_seconds` (plus a
failed-push retry): the revocation is eventual, not instant.

Pushes of one session are serialised by a per-session lock (`app.state.grant_push_locks`): the
grants are read and the PUT sent under the lock, so a push that starts later always carries the
newer composition and a stale overlay cannot win.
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


async def push_session(app: FastAPI, session_id: uuid.UUID, now: datetime | None = None) -> bool:
    """PUT the session's overlay to each of its ready pods; True when every pod took it. `now` is
    the cutoff separating live from expired grants (default: the moment the push starts)."""
    lock = app.state.grant_push_locks.setdefault(session_id, asyncio.Lock())
    async with lock:
        return await _push_locked(app, session_id, now or datetime.now(UTC))


async def _push_locked(app: FastAPI, session_id: uuid.UUID, now: datetime) -> bool:
    settings: Settings = app.state.settings
    failed: set[uuid.UUID] = app.state.grant_push_failed
    async with app.state.pool.connection() as conn:
        session = await sessions_repo.get(conn, session_id)
        if session is None:
            failed.discard(session_id)
            app.state.grant_push_locks.pop(session_id, None)
            return True
        # A pod belongs to exactly one session (1:1), so every ready agent here is its pod.
        agents = [
            a
            for a in await agents_repo.list_agents(conn, session_id)
            if a.url and a.ready and a.gone_at is None
        ]
        grants = await grants_repo.list_live(conn, session_id, now)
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
    if ok:
        failed.discard(session_id)
    else:
        failed.add(session_id)
    log.info(
        "command grant push: session=%s grants=%d pods=%d pushed=%d",
        session.slug,
        len(grants),
        len(agents),
        taken,
    )
    return ok


async def sweep_once(app: FastAPI) -> None:
    """Push each session with an expired grant row or a failed last push; delete the expired rows
    of a session only after its push took."""
    async with app.state.pool.connection() as conn:
        expired = await grants_repo.expired_sessions(conn, datetime.now(UTC))
    for session_id in sorted({*expired, *app.state.grant_push_failed}, key=str):
        try:
            # One cutoff for the push's live filter and the delete: a grant that expires while the
            # push runs was pushed as live, so its row stays and the next pass revokes it.
            cutoff = datetime.now(UTC)
            if await push_session(app, session_id, cutoff):
                async with app.state.pool.connection() as conn:
                    await grants_repo.delete_expired(conn, session_id, cutoff)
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
