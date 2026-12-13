"""The `mcp_servers` override adds MCP servers to a session started from a preset (S-366 D3)."""

from __future__ import annotations

import pytest
from test_api_entrypoint_overrides import C, app, entrypoint, main, preset, service  # noqa: F401
from test_api_sessions import assert_error

from agents_orchestrator.api import overrides as overrides_api
from agents_orchestrator.api import schemas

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


async def create(app, spec: dict, extra: dict, via=None):  # noqa: F811
    """Create from a new preset with `spec`: an entrypoint on the service port (a trigger
    service), manual overrides on the main port (a human) unless `via` says otherwise."""
    pid = await preset(app, spec)
    via = via or (service if "entrypoint" in extra else main)
    async with via(app) as http:
        return await http.post(C, json={"preset_id": pid, "slug": "mcp", **extra})


@pytest.mark.parametrize(
    ("where", "origin"), [("entrypoint", "entrypoint:cron:s-1"), ("manual", "manual")]
)
async def test_a_human_override_adds_and_replaces_servers_by_name(app, where, origin):  # noqa: F811
    # entrypoint: a schedule fire whose overrides a human (or an approved proposal) wrote
    added = {"rag": RAG, "swapped": NEW}
    r = await create(app, PRESET, body(where, {"mcp_servers": added}))
    assert r.status_code == 201, r.text
    assert servers(r) == {"kept": HTTP, "swapped": NEW, "rag": RAG}
    assert r.json()["overrides"] == {"mcp_servers": {"value": added, "origin": origin}}


def test_levels_merge_by_name_higher_wins_and_origin_holds_its_own_entries():
    low = {"rag": RAG, "swapped": NEW}
    high = {"swapped": {**NEW, "url": "https://high.example/mcp"}, "extra": RAG}
    levels = [
        overrides_api.Level(origin, schemas.SessionOverrides.model_validate(ov), "user")
        for origin, ov in (
            ("entrypoint:cron:s-1", {"mcp_servers": low}),
            ("manual", {"mcp_servers": high}),
        )
    ]
    spec, changed = overrides_api.merge(
        {"replicas": 1, **PRESET}, levels, default_quota=100, default_resources={}
    )
    assert spec["wrapper"]["mcp_servers"] == {
        "kept": HTTP,
        "swapped": high["swapped"],
        "rag": RAG,
        "extra": RAG,
    }
    assert changed == {"mcp_servers": {"value": {**low, **high}, "origin": "manual"}}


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


@pytest.mark.parametrize("spec", [PRESET, {**PRESET, "docker": True}])
async def test_an_agent_written_entrypoint_never_adds_servers(app, spec):  # noqa: F811
    # a schedule an agent wrote: refused at fire on any preset, privileged or not
    r = await create(app, spec, body("entrypoint", {"mcp_servers": {"rag": RAG}}, "agent"))
    assert_error(r, 403, "override_field_not_allowed")
    assert r.json()["error"]["fields"] == ["mcp_servers"]


async def test_a_service_manual_override_never_adds_servers(app):  # noqa: F811
    # a calling service cannot vouch that a human wrote its overrides
    r = await create(app, PRESET, body("manual", {"mcp_servers": {"rag": RAG}}), via=service)
    assert_error(r, 403, "override_field_not_allowed")


@pytest.mark.parametrize(("written_by", "status"), [("agent", 403), ("user", 204)])
async def test_the_check_route_refuses_agent_written_servers(app, written_by, status):  # noqa: F811
    # agents-schedule asks it before storing a schedule's overrides (create and update)
    pid = await preset(app, PRESET)
    check = {"overrides": {"mcp_servers": {"rag": RAG}}, "written_by": written_by}
    async with service(app) as http:
        r = await http.post(f"/api/v1/presets/{pid}/overrides/check", json=check)
    if status == 403:
        assert_error(r, 403, "override_field_not_allowed")
    else:
        assert r.status_code == 204, r.text


@pytest.mark.parametrize(
    ("low", "high", "shown", "origin"),
    [
        # a lower level's entry stays visible when the top level adds another
        ({"rag": RAG}, {"extra": RAG}, {"rag": RAG, "extra": RAG}, "manual"),
        # the top level only restates the preset: the lower level's entry is still listed
        ({"rag": RAG}, {"kept": HTTP}, {"rag": RAG}, "entrypoint:cron:s-1"),
        # a restatement with explicit null keys is not a change
        ({"kept": {**HTTP, "headers": None}}, {"swapped": OLD}, None, None),
    ],
)
def test_the_view_lists_every_entry_differing_from_the_preset(low, high, shown, origin):
    levels = [
        overrides_api.Level(o, schemas.SessionOverrides.model_validate({"mcp_servers": ov}), "user")
        for o, ov in (("entrypoint:cron:s-1", low), ("manual", high))
    ]
    preset_spec = {"replicas": 1, **PRESET}
    preset_spec["wrapper"] = {"mcp_servers": {"kept": {**HTTP, "env": None}, "swapped": OLD}}
    _, changed = overrides_api.merge(preset_spec, levels, default_quota=100, default_resources={})
    expected = {} if shown is None else {"mcp_servers": {"value": shown, "origin": origin}}
    assert changed == expected
