"""The reconciler environment of the session bootstrap tests (`Env`), shared through conftest."""

from __future__ import annotations

from fakes.fake_kube import FakeKube
from fakes.fake_wrapper import FakeWrapper

from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import sessions
from agents_orchestrator.reconciler import Reconciler
from agents_orchestrator.settings import Settings
from agents_orchestrator.spec import SessionSpec
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper.client import WrapperClient

KEY = "k" * 32
IMAGE = "harbor.example/containers/claude-code-wrapper:ca2ddf3"


class Env:
    def __init__(self, pool, dsn: str, fake: FakeWrapper) -> None:
        self.pool, self.fake = pool, fake
        self.kube = FakeKube(namespace="agents")
        self.kube.pods_ready = True
        self.settings = Settings(database_url=dsn, master_key=KEY, agent_image=IMAGE)
        self.factory_calls: list[tuple[str, str]] = []
        self.client_override = None
        self.rec = Reconciler(pool, self.kube, self.settings, wrapper_factory=self._factory)

    def _factory(self, url: str, token: str):
        self.factory_calls.append((url, token))
        if self.client_override is not None:
            return self.client_override
        return WrapperClient(self.fake.base_url, token)

    async def session(self, slug: str = "alpha", **spec) -> sessions.Session:
        async with self.pool.connection() as conn:
            c = await sessions.create(conn, slug, SessionSpec(**spec))
        self.fake.token = tokens_for(self.settings, c.id).auth
        return c

    async def agents(self, session_id) -> list[agents_repo.Agent]:
        async with self.pool.connection() as conn:
            return await agents_repo.list_agents(conn, session_id)

    async def status(self, session_id) -> dict:
        async with self.pool.connection() as conn:
            c = await sessions.get(conn, session_id)
        return c.status

    async def seed_session(self, session_id, state: str, transcript: bool = False) -> str:
        """A session already on the wrapper, created with the session token."""
        client = WrapperClient(self.fake.base_url, tokens_for(self.settings, session_id).auth)
        snap = await client.create_session("seed", "seed")
        if state != "ready":
            self.fake.set_session_state(
                state, has_transcript=transcript, session_id=snap.wrapper_session_id
            )
        if transcript:
            self.fake.sessions[snap.wrapper_session_id].turns_completed = 1
        return snap.wrapper_session_id
