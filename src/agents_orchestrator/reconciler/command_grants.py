"""Command grants in the wrapper (S-230 step 2): push the live grants of a session into the managed
settings overlay of its pods, and revoke expired grants.

The api only inserts a grant (`pushed_at` NULL) and NOTIFYs `session_changed`, which wakes a
reconcile pass. Each pass pushes every session that has a grant not pushed yet or an expired grant
row (`pending`); `push` takes one cutoff, PUTs `compose_overlay(preset overlay, rules live at the
cutoff)` to every ready pod of the session and, only when every pod took it, marks the pushed
grants and marks the expired rows revoked (kept, never deleted; `db.command_grants.settle`, bounded
by the cutoff and by the ids of the grants the push carried). On any failure nothing changes, so
the next pass retries; the state is durable in the table, nothing is lost across a restart. A
grant that expires after the cutoff was pushed as live: it stays unrevoked and the next pass
revokes it. An expired grant can therefore stay on a pod up to `reconcile_poll_seconds` (plus
failed retries): the revocation is eventual.

A session with zero ready pods counts as pushed: there is nothing to PUT to, and the bootstrap of a
pod that starts later composes the live grants itself, so the grants are marked pushed.

The reconciler calls `push` under its per-session lock, after the session's bootstrap (which PUTs
the same composition), so pushes of one session never interleave.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from uuid import UUID

from psycopg_pool import AsyncConnectionPool

from agents_orchestrator.command_grant_overlay import compose_overlay
from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import command_grants as grants_repo
from agents_orchestrator.db.sessions import Session
from agents_orchestrator.reconciler.wrapper_sessions import WrapperFactory, close_client
from agents_orchestrator.settings import Settings
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper.models import WrapperError, WrapperUnreachable, describe_exception

log = logging.getLogger(__name__)


class GrantPusher:
    def __init__(
        self, pool: AsyncConnectionPool, wrapper_factory: WrapperFactory, settings: Settings
    ) -> None:
        self.pool = pool
        self.wrapper_factory = wrapper_factory
        self.settings = settings

    async def pending(self, now: datetime) -> set[UUID]:
        """The sessions with a grant not pushed yet or an expired grant row at `now`."""
        async with self.pool.connection() as conn:
            return set(await grants_repo.pending_sessions(conn, now))

    async def push(self, session: Session, cutoff: datetime | None = None) -> None:
        """PUT the session's overlay (live grants at `cutoff`, default now) to each of its ready
        pods; settle the rows when every pod took it."""
        cutoff = cutoff or datetime.now(UTC)
        async with self.pool.connection() as conn:
            # A pod belongs to exactly one session (1:1), so every ready agent here is its pod.
            agents = [
                a
                for a in await agents_repo.list_agents(conn, session.id)
                if a.url and a.ready and a.gone_at is None
            ]
            grants = await grants_repo.list_live(conn, session.id, cutoff)
        preset = session.spec.wrapper.managed_settings if session.spec.wrapper else None
        overlay = compose_overlay(preset, [g.rule for g in grants]) or {}
        token = tokens_for(self.settings, session.id).auth
        taken = 0
        for agent in agents:
            assert agent.url is not None
            client = self.wrapper_factory(agent.url, token)
            try:
                await client.put_managed_settings(overlay)
                taken += 1
            except (WrapperError, WrapperUnreachable) as exc:
                log.warning(
                    "command grant push to %s failed: %s", agent.pod_name, describe_exception(exc)
                )
            finally:
                await close_client(client)
        if taken == len(agents):
            async with self.pool.connection() as conn:
                await grants_repo.settle(conn, session.id, cutoff, [g.id for g in grants])
        log.info(
            "command grant push: session=%s grants=%d pods=%d pushed=%d",
            session.slug,
            len(grants),
            len(agents),
            taken,
        )
