"""The `mcp_servers` override adds MCP servers to a session started from a preset (S-366 D3)."""

from __future__ import annotations

import pytest
from test_api_entrypoint_overrides import C, app, entrypoint, preset, service  # noqa: F401
from test_api_sessions import assert_error

HTTP = {"type": "http", "url": "https://kept.example/mcp"}
OLD = {"type": "stdio", "command": "old-server"}
PRESET = {
    "env": {"RAG_TOKEN": {"value": "plain"}},
    "wrapper": {"mcp_servers": {"kept": HTTP, "swapped": OLD}},
}
RAG = {"type": "stdio", "command": "any-rag", "args": ["mcp"], "env": {"TOKEN": "${RAG_TOKEN}"}}
NEW = {"type": "http", "url": "https://new.example/mcp", "headers": {"X-Token": "${RAG_TOKEN}"}}


def body(where: str, overrides: dict, written_by: str = "user") -> dict:
    if where == "manual":
        return {"overrides": overrides}
    return {"entrypoint": entrypoint(overrides, written_by)}


def servers(r) -> dict:
    """The session's wrapper.mcp_servers without the null keys the view fills in."""
    got = r.json()["spec"]["wrapper"]["mcp_servers"]
    return {n: {k: v for k, v in e.items() if v is not None} for n, e in got.items()}


async def create(app, spec: dict, extra: dict):  # noqa: F811
    pid = await preset(app, spec)
    async with service(app) as http:
        return await http.post(C, json={"preset_id": pid, "slug": "mcp", **extra})


@pytest.mark.parametrize(
    ("where", "origin"), [("entrypoint", "entrypoint:cron:s-1"), ("manual", "manual")]
)
async def test_override_adds_and_replaces_servers_by_name(app, where, origin):  # noqa: F811
    added = {"rag": RAG, "swapped": NEW}
    r = await create(app, PRESET, body(where, {"mcp_servers": added}))
    assert r.status_code == 201, r.text
    assert servers(r) == {"kept": HTTP, "swapped": NEW, "rag": RAG}
    assert r.json()["overrides"] == {"mcp_servers": {"value": added, "origin": origin}}


@pytest.mark.parametrize("overrides", [{}, {"mcp_servers": None}, {"mcp_servers": {}}])
async def test_absent_null_or_empty_inherits_the_preset_servers(app, overrides):  # noqa: F811
    r = await create(app, PRESET, body("entrypoint", overrides))
    assert r.status_code == 201, r.text
    assert servers(r) == {"kept": HTTP, "swapped": OLD}
    assert r.json()["overrides"] is None


@pytest.mark.parametrize(
    ("entries", "named"),
    [
        ({"any-mcp": RAG}, "any-mcp"),
        ({"ccw": RAG}, "ccw"),
        ({"bad name": RAG}, "bad name"),
        ({f"s{i}": RAG for i in range(9)}, "at most 8"),
        ({"rag": {**RAG, "env": {"TOKEN": "${MISSING}"}}}, "MISSING"),
        ({"rag": {**NEW, "headers": {"X-Token": "${MISSING}"}}}, "MISSING"),
    ],
)
@pytest.mark.parametrize("where", ["entrypoint", "manual"])
async def test_invalid_servers_or_unresolved_refs_are_refused(app, entries, named, where):  # noqa: F811
    r = await create(app, PRESET, body(where, {"mcp_servers": entries}))
    assert_error(r, 422, "invalid_request")
    assert named in r.json()["error"]["message"]
    assert "plain" not in r.json()["error"]["message"]


@pytest.mark.parametrize(("written_by", "status"), [("agent", 403), ("user", 201)])
async def test_only_a_human_adds_servers_to_a_privileged_preset(app, written_by, status):  # noqa: F811
    spec = {**PRESET, "docker": True}
    r = await create(app, spec, body("entrypoint", {"mcp_servers": {"rag": RAG}}, written_by))
    if status == 403:
        assert_error(r, 403, "privileged_target")
        assert r.json()["error"]["fields"] == ["mcp_servers"]
    else:
        assert r.status_code == 201, r.text
