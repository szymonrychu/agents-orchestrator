"""Artifact gallery of the main port and the live `artifact` session event (S-219)."""

from __future__ import annotations

import asyncio

import pytest
from factories import two_project_fixture
from test_agent_artifacts import Api
from test_api_sessions import assert_error, client_for, make_settings
from test_api_streams import open_sse, serve

from agents_orchestrator.api.app import create_app
from agents_orchestrator.api.artifacts import LISTENER

EXPECTED_CSP = (
    "sandbox allow-scripts allow-modals allow-downloads; default-src 'none'; "
    "script-src 'unsafe-inline' https://cdnjs.cloudflare.com https://cdn.jsdelivr.net "
    "https://unpkg.com https://cdn.tailwindcss.com https://code.jquery.com; "
    "style-src 'unsafe-inline' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; "
    "img-src data: blob: https:; connect-src 'none'; frame-ancestors 'self'"
)


@pytest.fixture
async def seats(pool):
    return await two_project_fixture(pool)


@pytest.fixture
def api(pool, dsn):
    return Api(pool, dsn)


def user(api):
    return client_for(api.app, peer=("10.9.200.99", 1))


async def test_list_every_version_of_the_project_without_bodies(api, seats):
    await api.put(seats["A2"], "plan", "<p>1</p>")
    await api.put(seats["A2"], "plan", "<p>2</p>")
    await api.put(seats["B1"], "other", "<p>b</p>")
    async with user(api) as c:
        listed = (await c.get("/api/v1/projects/a/artifacts")).json()
        assert_error(await c.get("/api/v1/projects/nope/artifacts"), 404, "not_found")
    assert [(m["name"], m["version"]) for m in listed] == [("plan", 2), ("plan", 1)]
    assert listed[0]["session_id"] == str(seats["A2"].id)
    assert set(listed[0]) == {
        "name", "version", "size", "sha256", "created_by", "session_id", "created_at"
    }  # fmt: skip


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("<p>hi</p>", "{listener}<p>hi</p>"),
        ("<!DOCTYPE html><p>hi</p>", "<!DOCTYPE html>{listener}<p>hi</p>"),
    ],
)
async def test_version_is_a_sandboxed_page_with_the_listener_first(api, seats, body, expected):
    await api.put(seats["A2"], "plan", body)
    async with user(api) as c:
        r = await c.get("/api/v1/projects/a/artifacts/plan/1")
        assert_error(await c.get("/api/v1/projects/a/artifacts/plan/2"), 404, "not_found")
        assert_error(await c.get("/api/v1/projects/b/artifacts/plan/1"), 404, "not_found")
    assert r.headers["content-type"] == "text/html; charset=utf-8"
    assert r.headers["content-security-policy"] == EXPECTED_CSP
    assert r.headers["cache-control"] == "private, max-age=31536000, immutable"
    assert r.headers["x-content-type-options"] == "nosniff"
    assert r.headers["referrer-policy"] == "no-referrer"
    assert r.text == expected.format(listener=LISTENER % '"plan-v1.png"')


async def test_a_new_version_emits_one_artifact_event_on_the_session_stream(pool, dsn, api, seats):
    a2 = seats["A2"]
    app = create_app(make_settings(dsn, allowed_cidrs="127.0.0.0/8"), pool, stream_poll_seconds=0.3)
    async with serve(app) as srv, open_sse(srv, f"/api/v1/sessions/{a2.id}/events/stream") as sse:
        await asyncio.sleep(0.2)
        await api.put(a2, "plan", "<p>1</p>")
        await api.put(a2, "plan", "<p>1</p>")  # identical: no new version, no event
        await api.put(a2, "plan", "<p>2</p>")
        first, second = await sse.next(), await sse.next()
    assert first == {"event": "artifact", "data": {"name": "plan", "version": 1, "project": "a"}}
    assert second["data"]["version"] == 2
