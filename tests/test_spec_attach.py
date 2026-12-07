"""Attach a taskboard spec to a session (S-251): `POST /api/v1/sessions/{id}/spec` and `spec_key`
on session create. The orchestrator reads the spec and its gate task, sets the session as the
spec's assignee (retrying once on a stale version) and posts the rendered spec_start prompt."""

from __future__ import annotations

import json

import httpx
import pytest
from psycopg.rows import dict_row
from test_api_sessions import client_for, make_settings
from test_service_port import TOKENS
from test_service_port import client as service_client

from agents_orchestrator.api.app import create_app

C = "/api/v1/sessions"
TB_URL = "http://taskboard.test:9002"
SPEC = {
    "key": "S-7",
    "title": "Launch specs",
    "version": 3,
    "url": "https://tb/specs/S-7",
    "project": "default",
}


def make_app(dsn, pool, seen, *, stale_first=False, down=False, spec_project="default"):
    settings = make_settings(
        dsn, service_tokens=TOKENS, taskboard_url=TB_URL, taskboard_token="tb-token"
    )
    app = create_app(settings, pool)
    stale = [stale_first]

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if down:
            return httpx.Response(503)
        path = request.url.path
        if path == "/taskboard/api/v1/specs/S-7/gate":
            return httpx.Response(200, json={"gate_task": "T-9"})
        if path == "/taskboard/api/v1/specs/S-7" and request.method == "GET":
            return httpx.Response(
                200, json={**SPEC, "version": 4 if not stale[0] else 3, "project": spec_project}
            )
        if path == "/taskboard/api/v1/specs/S-7" and request.method == "PATCH":
            if stale[0]:
                stale[0] = False
                return httpx.Response(412, json={"error": {"code": "stale_version"}})
            return httpx.Response(200, json=SPEC)
        return httpx.Response(404)

    app.state.taskboard_http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return app


async def _texts(pool, session_id) -> list[str]:
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT text FROM messages WHERE session_id = %s ORDER BY id", (session_id,)
        )
        return [r["text"] for r in await cur.fetchall()]


async def test_attach_sets_the_assignee_and_posts_the_rendered_prompt(pool, dsn):
    seen: list[httpx.Request] = []
    app = make_app(dsn, pool, seen, stale_first=True)
    async with client_for(app) as http:
        r = await http.post(C, json={"slug": "hive", "spec": {}})
        assert r.status_code == 201, r.text
        session = r.json()
    async with service_client(app, 8002) as svc:
        r = await svc.post(
            f"{C}/{session['id']}/spec", json={"spec_key": "S-7", "trigger": "approved"}
        )
    assert r.status_code == 202, r.text
    patches = [q for q in seen if q.method == "PATCH"]
    assert [json.loads(q.content) for q in patches] == [
        {"version": 3, "assignee_self": True},
        {"version": 4, "assignee_self": True},
    ]
    assert patches[-1].headers["x-orch-session"] == session["id"]
    assert patches[-1].headers["x-orch-slug"] == "hive"
    [text] = await _texts(pool, session["id"])
    assert text.startswith("Spec S-7 was approved")
    assert "https://tb/specs/S-7" in text and "T-9" in text


async def test_create_with_spec_key_sends_one_start_message_with_the_spec_prompt(pool, dsn):
    seen: list[httpx.Request] = []
    app = make_app(dsn, pool, seen)
    async with client_for(app) as http:
        r = await http.post(
            C,
            json={
                "slug": "impl",
                "spec": {"start_prompt": "Preset start."},
                "spec_key": "S-7",
                "spec_trigger": "approved",
            },
        )
    assert r.status_code == 201, r.text
    [text] = await _texts(pool, r.json()["id"])
    assert text.startswith("Preset start.\n\nSpec S-7 was approved")
    [patch] = [q for q in seen if q.method == "PATCH"]
    assert patch.headers["x-orch-session"] == r.json()["id"]


async def test_create_without_spec_key_never_calls_the_taskboard(pool, dsn):
    seen: list[httpx.Request] = []
    app = make_app(dsn, pool, seen, down=True)
    async with client_for(app) as http:
        r = await http.post(C, json={"slug": "plain", "spec": {"start_prompt": "go"}})
    assert r.status_code == 201, r.text
    assert await _texts(pool, r.json()["id"]) == ["go"]
    assert seen == []


async def test_create_with_spec_key_during_an_outage_is_a_503(pool, dsn):
    app = make_app(dsn, pool, [], down=True)
    async with client_for(app) as http:
        r = await http.post(C, json={"slug": "other", "spec": {}, "spec_key": "S-7"})
    assert r.status_code == 503
    assert r.json()["error"]["code"] == "taskboard_unavailable"


async def test_a_spec_of_another_project_is_refused_on_create_and_attach(pool, dsn):
    app = make_app(dsn, pool, [], spec_project="other")
    async with client_for(app) as http:
        r = await http.post(C, json={"slug": "x", "spec": {}, "spec_key": "S-7"})
        plain = await http.post(C, json={"slug": "y", "spec": {}})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "spec_project_mismatch"
    async with service_client(app, 8002) as svc:
        a = await svc.post(
            f"{C}/{plain.json()['id']}/spec", json={"spec_key": "S-7", "trigger": "created"}
        )
    assert a.status_code == 422
    assert a.json()["error"]["code"] == "spec_project_mismatch"


async def _preset(http, spec_start_prompt, name="sp"):
    spec = {} if spec_start_prompt is None else {"spec_start_prompt": spec_start_prompt}
    r = await http.post("/api/v1/presets", json={"name": name, "spec": spec})
    assert r.status_code == 201, r.text
    return r.json()["id"]


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        ("Go {{ spec_key }} ({{ trigger }}).", "Go S-7 (approved)."),
        ("", "Spec S-7 was approved"),
        (None, "Spec S-7 was approved"),
    ],
)
async def test_preset_spec_start_prompt_is_the_attach_text(pool, dsn, template, expected):
    app = make_app(dsn, pool, [])
    async with client_for(app) as http:
        preset_id = await _preset(http, template)
        r = await http.post(C, json={"slug": "hive", "preset_id": preset_id})
        session = r.json()
    async with service_client(app, 8002) as svc:
        r = await svc.post(
            f"{C}/{session['id']}/spec", json={"spec_key": "S-7", "trigger": "approved"}
        )
    assert r.status_code == 202, r.text
    [text] = await _texts(pool, session["id"])
    assert text.startswith(expected)


async def test_create_from_preset_uses_its_spec_start_prompt(pool, dsn):
    app = make_app(dsn, pool, [])
    async with client_for(app) as http:
        preset_id = await _preset(http, "Take {{ spec_key }}.")
        r = await http.post(C, json={"slug": "impl", "preset_id": preset_id, "spec_key": "S-7"})
    assert r.status_code == 201, r.text
    assert await _texts(pool, r.json()["id"]) == ["Take S-7."]


async def test_preset_with_an_invalid_spec_start_prompt_is_refused(pool, dsn):
    async with client_for(make_app(dsn, pool, [])) as http:
        r = await http.post(
            "/api/v1/presets", json={"name": "bad", "spec": {"spec_start_prompt": "{{ nope }}"}}
        )
    assert r.status_code == 422, r.text
    assert r.json()["error"]["code"] == "invalid_request"


async def test_the_global_spec_start_template_endpoint_is_gone(pool, dsn):
    async with client_for(make_app(dsn, pool, [])) as http:
        r = await http.get("/api/v1/settings/spec-start-template")
    assert r.status_code == 404
