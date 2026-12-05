"""Artifact agent routes (S-219): PUT/GET /agent/v1/artifacts scoped to the caller's project."""

from __future__ import annotations

import json

import httpx
import pytest
from factories import two_project_fixture
from test_api_agent import AGENT_PORT, KEY, headers

from agents_orchestrator.api.app import create_app
from agents_orchestrator.settings import Settings


class Api:
    def __init__(self, pool, dsn: str) -> None:
        self.pool = pool
        settings = Settings(
            database_url=dsn,
            allowed_cidrs="10.9.200.0/24",
            agent_image="img:1",
            master_key=KEY,
            agent_port=AGENT_PORT,
        )
        self.app = create_app(settings, pool)

    async def call(self, seat, method: str, path: str, **kw) -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app, client=(seat.ip, 4321)),
            base_url=f"http://orch:{AGENT_PORT}",
            headers=headers(seat.id),
        ) as http:
            return await http.request(method, f"/agent/v1/artifacts{path}", **kw)

    async def put(self, seat, name: str, html: str) -> httpx.Response:
        return await self.call(
            seat,
            "PUT",
            f"/{name}",
            content=json.dumps({"html": html}),
            headers={"content-type": "application/json"},
        )

    async def rows(self) -> int:
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT count(*) FROM artifacts")
            return (await cur.fetchone())[0]


@pytest.fixture
async def seats(pool):
    return await two_project_fixture(pool)


@pytest.fixture
def api(pool, dsn):
    return Api(pool, dsn)


async def test_put_versions_and_dedups(api, seats):
    a = seats["A2"]
    assert (await api.put(a, "plan", "<p>1</p>")).json() == {"name": "plan", "version": 1}
    assert (await api.put(a, "plan", "<p>2</p>")).json()["version"] == 2
    assert (await api.put(a, "plan", "<p>2</p>")).json()["version"] == 2
    assert await api.rows() == 2


async def test_get_latest_and_by_version(api, seats):
    a = seats["A2"]
    await api.put(a, "plan", "<p>1</p>")
    await api.put(a, "plan", "<p>2</p>")
    latest = (await api.call(a, "GET", "/plan")).json()
    assert (latest["version"], latest["body"], latest["created_by"]) == (2, "<p>2</p>", "agent")
    old = (await api.call(a, "GET", "/plan", params={"version": 1})).json()
    assert old["body"] == "<p>1</p>"
    assert (await api.call(a, "GET", "/plan", params={"version": 3})).status_code == 404


@pytest.mark.parametrize(
    ("name", "html", "status"),
    [
        ("Bad_Name", "x", 422),
        ("-lead", "x", 422),
        ("a" * 64, "x", 422),
        ("nul", "a\x00b", 422),
        ("surrogate", "a\ud800b", 422),
        ("big", "x" * (2 * 1024 * 1024 + 1), 413),
    ],
)
async def test_put_rejects_bad_input(api, seats, name, html, status):
    assert (await api.put(seats["A2"], name, html)).status_code == status
    assert await api.rows() == 0


async def test_list_is_per_project_latest_without_bodies(api, seats):
    await api.put(seats["A2"], "plan", "<p>1</p>")
    await api.put(seats["A2"], "plan", "<p>2</p>")
    await api.put(seats["B1"], "other", "<p>b</p>")
    listed = (await api.call(seats["A1"], "GET", "")).json()["artifacts"]
    assert [(m["name"], m["version"]) for m in listed] == [("plan", 2)]
    assert "body" not in listed[0]
    assert (await api.call(seats["B1"], "GET", "/plan")).status_code == 404


async def test_artifact_outlives_its_session(api, seats):
    await api.put(seats["A2"], "plan", "<p>1</p>")
    async with api.pool.connection() as conn:
        await conn.execute("DELETE FROM sessions WHERE id = %s", (seats["A2"].id,))
        cur = await conn.execute("SELECT session_id FROM artifacts")
        assert await cur.fetchall() == [(None,)]
    assert (await api.call(seats["A1"], "GET", "/plan")).json()["body"] == "<p>1</p>"
