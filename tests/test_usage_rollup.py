"""Token usage rolled up from usage events: SQL rollup, history export records, admin read."""

from __future__ import annotations

import json

import pytest
from factories import insert_event
from test_agent_session_messaging import alone, hive
from test_api_agent import client_for, headers, make_settings

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.db.export import export_session_history
from agents_orchestrator.db.usage_rollup import usage_rollup

pytestmark = pytest.mark.critical


def tokens(i, o, cc, cr, model, agent_id=None, message_id=None):
    return {
        "message_id": message_id or f"m-{model}-{agent_id}-{i}-{o}",
        "model": model,
        "agent_id": agent_id,
        "input_tokens": i,
        "output_tokens": o,
        "cache_creation_input_tokens": cc,
        "cache_read_input_tokens": cr,
    }


async def seed(pool, session):
    ev = session.leader_id
    for sid, kind in (("sub-a", "Explore"), ("sub-b", "reviewer")):
        await insert_event(
            pool,
            session.id,
            ev,
            type="subagent_started",
            data={"agent_id": sid, "agent_type": kind},
        )
    rows = [
        ("t1", tokens(10, 5, 2, 100, "opus")),
        ("t1", tokens(1, 1, 0, 7, "sonnet", "sub-a", "m-stream")),
        ("t1", tokens(1, 1, 0, 7, "sonnet", "sub-a", "m-stream")),
        ("t2", tokens(2, 2, 1, 3, "haiku", "sub-b")),
        ("t2", tokens(4, 4, 0, 0, "haiku", "sub-b")),
        ("t2", tokens(1, 0, 0, 0, "haiku", "ghost")),
        (None, tokens(0, 3, 0, 0, "opus")),
    ]
    for turn, data in rows:
        await insert_event(pool, session.id, ev, type="usage", turn_id=turn, data=data)
    await insert_event(pool, session.id, ev, type="message", data={"text": "BODY-NOT-EXPORTED"})


async def test_usage_rollup_two_subagents_two_models(pool):
    s = await hive(pool, "ur-two")
    await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    by = {(a.agent_id, a.model): a for a in r.agents}
    assert by[(None, "opus")].agent_type == "main"
    assert (by[("sub-a", "sonnet")].agent_type, by[("sub-a", "sonnet")].output_tokens) == (
        "Explore",
        1,
    )
    b = by[("sub-b", "haiku")]
    assert (b.agent_type, b.input_tokens, b.output_tokens, b.cache_creation_input_tokens) == (
        "reviewer",
        6,
        6,
        1,
    )
    assert (b.cache_read_input_tokens, b.messages) == (3, 2)
    assert b.first_at <= b.last_at
    turns = {t.turn_id: t for t in r.turns}
    assert (turns["t1"].input_tokens, turns["t1"].cache_read_input_tokens) == (11, 107)
    assert (turns["t2"].input_tokens, turns["t2"].output_tokens) == (7, 6)
    assert r.total.input_tokens == sum(a.input_tokens for a in r.agents) == 18
    assert (r.total.output_tokens, r.total.cache_read_input_tokens, r.total.messages) == (
        15,
        110,
        6,
    )


async def test_usage_rollup_turns_cover_total_and_null_turn(pool):
    s = await hive(pool, "ur-turns")
    await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    null_turn = [t for t in r.turns if t.turn_id is None]
    assert [(t.input_tokens, t.output_tokens) for t in null_turn] == [(0, 3)]
    for field in ("input_tokens", "output_tokens", "cache_creation_input_tokens"):
        assert sum(getattr(t, field) for t in r.turns) == getattr(r.total, field)


async def test_usage_rollup_agent_summaries_turns_minutes(pool):
    s = await hive(pool, "ur-sum")
    await seed(pool, s)
    ev = s.leader_id
    await insert_event(
        pool, s.id, ev, type="usage", turn_id="t3", data=tokens(1, 1, 0, 0, "sonnet", "sub-b")
    )
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    by = {a.agent_id: a for a in r.agent_summaries}
    assert (by["sub-b"].models, by["sub-b"].turns, by["sub-b"].messages) == (
        ["haiku", "sonnet"],
        2,
        3,
    )
    assert by["sub-b"].input_tokens == 7 and by[None].turns == 1
    assert all(isinstance(a.minutes, float) and a.minutes >= 0 for a in r.agent_summaries)
    assert r.total.turns == 3 and r.total.minutes >= 0


async def test_usage_rollup_counts_duplicate_message_id_once(pool):
    s = await hive(pool, "ur-dup")
    await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    sub_a = next(a for a in r.agents if a.agent_id == "sub-a")
    assert (sub_a.messages, sub_a.input_tokens) == (1, 1)


async def test_usage_rollup_unknown_agent_type(pool):
    s = await hive(pool, "ur-unk")
    await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    ghost = [a for a in r.agents if a.agent_id == "ghost"]
    assert [a.agent_type for a in ghost] == ["unknown"]


async def test_export_emits_usage_records(pool):
    s = await hive(pool, "ur-exp")
    await seed(pool, s)
    async with pool.connection() as conn:
        lines = [ln async for ln in export_session_history(conn, s.id)]
    records = [json.loads(ln) for ln in lines]
    usage = [r for r in records if r["kind"] == "usage"]
    assert [u["scope"] for u in usage] == ["agent"] * 4 + ["agent_summary"] * 4 + ["turn"] * 3 + [
        "session"
    ]
    assert usage[-1]["input_tokens"] == 18 and usage[-1]["messages"] == 6
    assert usage[-1]["turns"] == 2 and "minutes" in usage[-1]
    assert "BODY-NOT-EXPORTED" not in json.dumps(usage)
    assert {u["agent_type"] for u in usage if u["scope"] == "agent"} == {
        "main",
        "Explore",
        "reviewer",
        "unknown",
    }
    assert [r["kind"] for r in records].index("usage") > max(
        i for i, r in enumerate(records) if r["kind"] == "event"
    )


async def test_session_usage_endpoint_matches_rollup(pool, dsn):
    boss = await alone(pool, "ur-boss", superleader=True)
    s = await hive(pool, "ur-target")
    await seed(pool, s)
    async with pool.connection() as conn:
        expected = json.loads(json.dumps((await usage_rollup(conn, s.id)).to_dict(), default=str))
    app = create_app(make_settings(dsn), pool)
    async with client_for(app, boss.leader_ip) as http:
        r = await http.get(f"{ADMIN_PREFIX}/sessions/{s.slug}/usage", headers=headers(boss.id))
        missing = await http.get(
            f"{ADMIN_PREFIX}/sessions/no-such-session/usage", headers=headers(boss.id)
        )
    assert r.status_code == 200, r.text
    body = r.json()
    for a, e in zip(body["agents"], expected["agents"], strict=True):
        a.pop("first_at"), a.pop("last_at"), e.pop("first_at"), e.pop("last_at")
    assert body == expected
    assert missing.status_code == 404


async def test_session_usage_endpoint_gate(pool, dsn):
    leader = await hive(pool, "ur-leader")
    victim = await hive(pool, "ur-victim")
    app = create_app(make_settings(dsn), pool)
    async with client_for(app, leader.leader_ip) as http:
        for slug in (victim.slug, leader.slug):
            r = await http.get(f"{ADMIN_PREFIX}/sessions/{slug}/usage", headers=headers(leader.id))
            assert r.status_code == 403, r.text
