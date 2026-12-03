"""Open WebUI relay agent routes: `/agent/v1/openwebui/*` forwarded to the connector.

Same rig as the mindmap relay tests (in-memory identity stand-in, `httpx.MockTransport` upstream),
so it needs no Docker.
"""

from __future__ import annotations

import dataclasses
import secrets
import uuid

import httpx
import pytest
from test_agent_tasks import kwargs, make_rig
from test_api_sessions import assert_error

from agents_orchestrator.settings import Settings, SettingsError
from agents_orchestrator.spec import SessionSpec

OW_URL = "http://openwebui-connector.test:8090"
OW_TOKEN = "ow-" + secrets.token_hex(16)
PREFIX = "/openwebui/v1"


def rig_for(monkeypatch, mode="on_top", **kw):
    kw.setdefault("openwebui_url", OW_URL)
    kw.setdefault("openwebui_token", OW_TOKEN)
    rig = make_rig(monkeypatch, **kw)
    if mode:
        spec = SessionSpec.model_validate({**rig.session.spec.model_dump(), "openwebui": mode})
        rig.session = dataclasses.replace(rig.session, spec=spec)
        rig.db.sessions[rig.session.id] = rig.session
    rig.app.state.openwebui_http = httpx.AsyncClient(
        transport=httpx.MockTransport(rig.upstream.handler)
    )
    return rig


@pytest.mark.parametrize("mode", ["on_top", "instead"])
@pytest.mark.parametrize("method", ["GET", "POST", "PUT", "PATCH", "DELETE"])
async def test_forwards_with_session_identity(monkeypatch, mode, method):
    rig = rig_for(monkeypatch, mode)
    r = await rig.call(method, "/agent/v1/openwebui/messages/m1?x=1", **kwargs(method))
    assert r.status_code == 200, r.text
    (sent,) = rig.upstream.seen
    assert sent.method == method
    assert sent.url.raw_path == f"{PREFIX}/messages/m1?x=1".encode()
    assert sent.url.host == "openwebui-connector.test"
    assert sent.headers["authorization"] == f"Bearer {OW_TOKEN}"
    assert sent.headers["x-orch-session"] == str(rig.session.id)
    assert sent.headers["x-orch-slug"] == "tb-caller"
    uuid.UUID(sent.headers["x-orch-agent"])


async def test_session_without_openwebui_is_403(monkeypatch):
    rig = rig_for(monkeypatch, None)
    assert_error(await rig.call("GET", "/agent/v1/openwebui/channel"), 403, "openwebui_not_enabled")
    assert rig.upstream.seen == []


async def test_unset_url_is_503(monkeypatch):
    rig = rig_for(monkeypatch, openwebui_url="", openwebui_token="")
    assert_error(await rig.call("GET", "/agent/v1/openwebui/channel"), 503, "openwebui_unavailable")
    assert rig.upstream.seen == []


async def test_failed_upstream_is_503(monkeypatch):
    rig = rig_for(monkeypatch)
    rig.upstream.reply = httpx.Response(200, content=b"<html>")
    assert_error(await rig.call("GET", "/agent/v1/openwebui/channel"), 503, "openwebui_unavailable")


@pytest.mark.parametrize("tail", ["/a/%2e%2e/b", "/a//b", "/a/", "/a%3Fx=1", "/a%23frag", "/a%5Cb"])
async def test_odd_segments_are_404(monkeypatch, tail):
    rig = rig_for(monkeypatch)
    assert_error(await rig.call("GET", "/agent/v1/openwebui" + tail), 404, "not_found")
    assert rig.upstream.seen == []


def test_token_and_url_come_as_a_pair():
    with pytest.raises(SettingsError):
        Settings(database_url="postgresql://unused/db", openwebui_url=OW_URL)


async def test_body_cap_is_own_limit_413(monkeypatch):
    cap = 4096
    rig = rig_for(monkeypatch, openwebui_max_body_bytes=cap)
    over = await rig.call("POST", "/agent/v1/openwebui/attach", content=b"a" * (cap + 1))
    assert_error(over, 413, "payload_too_large")

    async def chunks():
        for _ in range(cap // 1024 + 1):
            yield b"a" * 1024

    assert_error(
        await rig.call("PUT", "/agent/v1/openwebui/attach", content=chunks()),
        413,
        "payload_too_large",
    )
    assert rig.upstream.seen == []
    assert (
        await rig.call("POST", "/agent/v1/openwebui/attach", content=b"a" * cap)
    ).status_code == 200


async def test_default_cap_is_25_mib_not_the_shared_256_kib(monkeypatch):
    rig = rig_for(monkeypatch)
    assert (
        Settings(database_url="postgresql://unused/db").openwebui_max_body_bytes == 25 * 1024 * 1024
    )
    body = b"a" * (300 * 1024)
    assert (await rig.call("POST", "/agent/v1/openwebui/attach", content=body)).status_code == 200


@pytest.mark.parametrize(
    "relay,path,expected",
    [
        ("openwebui", "/agent/v1/openwebui/channel", 33.0),
        ("mindmap", "/agent/v1/mindmap/maps", 10.0),
    ],
)
async def test_each_relay_sends_upstream_with_its_own_timeout(monkeypatch, relay, path, expected):
    rig = rig_for(
        monkeypatch,
        openwebui_timeout_seconds=33.0,
        mindmap_url="http://mindmap.test:8082",
        mindmap_token="mm-" + secrets.token_hex(16),
    )
    rig.app.state.mindmap_http = httpx.AsyncClient(
        transport=httpx.MockTransport(rig.upstream.handler)
    )
    r = await rig.call("GET", path)
    assert r.status_code == 200, r.text
    (sent,) = rig.upstream.seen
    assert sent.extensions["timeout"]["read"] == expected
