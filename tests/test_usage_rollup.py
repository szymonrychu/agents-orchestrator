"""Token usage rolled up from usage events: SQL rollup, history export records, admin read.

Usage events are seeded as production stores them: the wrapper's usage payload carries no turn
id, so events.turn_id stays NULL and the rollup attributes turns by the pod's turn time window.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from factories import insert_event, insert_turn
from test_agent_session_messaging import alone, hive
from test_api_agent import client_for, headers, make_settings

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.db import handoffs
from agents_orchestrator.db.export import export_session_history
from agents_orchestrator.db.usage_rollup import usage_rollup

pytestmark = pytest.mark.critical

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def at(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


def tokens(i, o, cc, cr, model, agent_id=None, message_id=None):
    return {
        "message_id": message_id or f"m-{model}-{agent_id}-{i}-{o}",
        "model": model,
        "agent_id": agent_id,
        "input_tokens": i,
        "output_tokens": o,
        "cache_read_input_tokens": cr,
        "cache_creation_input_tokens": cc,
    }


async def pods(pool, session):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT id FROM agents WHERE session_id = %s ORDER BY ordinal", (session.id,)
        )
        return [r[0] for r in await cur.fetchall()]


async def seed(pool, session):
    """Two pods. p0: turns t1 at 10m and t2 at 20m; p1: turn t3 at 15m. Returns (p0, p1)."""
    p0, p1 = await pods(pool, session)
    for pod, turn, minute in ((p0, "t1", 10), (p0, "t2", 20), (p1, "t3", 15)):
        await insert_turn(pool, pod, turn_id=turn, started_at=at(minute))
    started = (
        (p0, "sub-a", "Explore", 1),
        (p0, "sub-b", "reviewer-old", 2),
        (p0, "sub-b", "reviewer", 3),  # the latest start wins, not MAX
        (p1, "sub-a", "Plan", 4),  # same subagent id on another pod: its own type
    )
    for pod, sid, kind, minute in started:
        await insert_event(
            pool,
            session.id,
            pod,
            type="subagent_started",
            ts=at(minute),
            data={"agent_id": sid, "agent_type": kind},
        )
    usage = (
        (p0, 5, tokens(10, 5, 2, 100, "opus")),  # before p0's first turn: null turn
        (p0, 11, tokens(20, 0, 0, 0, "opus")),
        (p0, 12, tokens(1, 1, 0, 7, "sonnet", "sub-a", "m-stream")),
        (p0, 12, tokens(1, 1, 0, 7, "sonnet", "sub-a", "m-stream")),  # re-emitted: once
        (p0, 21, tokens(2, 2, 1, 3, "haiku", "sub-b")),
        (p0, 25, tokens(4, 4, 0, 0, "haiku", "sub-b")),
        (p0, 26, tokens(1, 0, 0, 0, "haiku", "ghost")),
        (p0, 27, tokens(3, 0, 0, 0, None, "sub-b")),  # null model shares the 'unknown' row
        (p0, 28, tokens(5, 0, 0, 0, "unknown", "sub-b")),
        (p1, 16, tokens(7, 0, 0, 0, "opus")),
        (p1, 17, tokens(2, 0, 0, 0, "sonnet", "sub-a")),
    )
    for pod, minute, data in usage:
        await insert_event(pool, session.id, pod, type="usage", ts=at(minute), data=data)
    await insert_event(pool, session.id, p0, type="message", data={"text": "BODY-NOT-EXPORTED"})
    return str(p0), str(p1)


async def test_usage_rollup_rows_per_pod_agent_model(pool):
    s = await hive(pool, "ur-rows")
    p0, p1 = await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    got = {
        (a.pod, a.agent_id, a.model): (a.agent_type, a.input_tokens, a.output_tokens, a.messages)
        for a in r.agents
    }
    assert got == {
        (p0, None, "opus"): ("main", 30, 5, 2),
        (p0, "sub-a", "sonnet"): ("Explore", 1, 1, 1),
        (p0, "sub-b", "haiku"): ("reviewer", 6, 6, 2),
        (p0, "ghost", "haiku"): ("unknown", 1, 0, 1),
        (p0, "sub-b", "unknown"): ("reviewer", 8, 0, 2),
        (p1, None, "opus"): ("main", 7, 0, 1),
        (p1, "sub-a", "sonnet"): ("Plan", 2, 0, 1),
    }
    for field in ("input_tokens", "output_tokens", "cache_read_input_tokens", "messages"):
        assert getattr(r.total, field) == sum(getattr(a, field) for a in r.agents)
    assert (r.total.input_tokens, r.total.cache_read_input_tokens, r.total.messages) == (
        55,
        110,
        10,
    )


async def test_usage_rollup_attributes_turns_by_pod_time_window(pool):
    s = await hive(pool, "ur-turns")
    await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    assert {t.turn_id: t.input_tokens for t in r.turns} == {None: 10, "t1": 21, "t2": 15, "t3": 9}
    for field in ("input_tokens", "output_tokens", "cache_creation_input_tokens"):
        assert sum(getattr(t, field) for t in r.turns) == getattr(r.total, field)


async def test_usage_rollup_agent_summaries_turns_minutes(pool):
    s = await hive(pool, "ur-sum")
    p0, p1 = await seed(pool, s)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    by = {(a.pod, a.agent_id): a for a in r.agent_summaries}
    assert len(by) == 6
    b = by[(p0, "sub-b")]
    assert (b.agent_type, b.models, b.turns, b.minutes, b.messages, b.input_tokens) == (
        "reviewer",
        ["haiku", "unknown"],
        1,
        7.0,
        4,
        14,
    )
    assert (by[(p0, None)].turns, by[(p0, None)].minutes) == (1, 6.0)
    assert (by[(p1, "sub-a")].agent_type, by[(p1, "sub-a")].turns) == ("Plan", 1)
    assert (r.total.turns, r.total.minutes) == (3, 23.0)


@pytest.mark.parametrize("bad", ["12", True, -5, 1.5, None, {"n": 1}])
async def test_usage_rollup_counts_bad_token_values_as_zero(pool, bad):
    s = await hive(pool, "ur-bad")
    p0, _ = await pods(pool, s)
    data = {**tokens(0, 4, 0, 0, "opus"), "input_tokens": bad}
    await insert_event(pool, s.id, p0, type="usage", data=data)
    async with pool.connection() as conn:
        r = await usage_rollup(conn, s.id)
    assert (r.total.input_tokens, r.total.output_tokens, r.total.messages) == (0, 4, 1)


async def test_export_emits_usage_records(pool):
    s = await hive(pool, "ur-exp")
    p0, _ = await seed(pool, s)
    async with pool.connection() as conn:
        await handoffs.insert(conn, s.id, p0, "voluntary", "done", handoff_text="h")
    async with pool.connection() as conn:
        lines = [ln async for ln in export_session_history(conn, s.id)]
    records = [json.loads(ln) for ln in lines]
    usage = [r for r in records if r["kind"] == "usage"]
    assert [u["scope"] for u in usage] == ["agent"] * 7 + ["agent_summary"] * 6 + ["turn"] * 4 + [
        "session"
    ]
    assert (usage[-1]["input_tokens"], usage[-1]["turns"], usage[-1]["minutes"]) == (55, 3, 23.0)
    assert {u["pod"] for u in usage if u["scope"] == "agent"} == set(map(str, await pods(pool, s)))
    assert "BODY-NOT-EXPORTED" not in json.dumps(usage)
    kinds = [r["kind"] for r in records]
    assert max(i for i, k in enumerate(kinds) if k == "event") < kinds.index("usage")
    assert max(i for i, k in enumerate(kinds) if k == "usage") < kinds.index("handoff")


async def test_session_usage_endpoint_matches_rollup(pool, dsn):
    boss = await alone(pool, "ur-boss", superleader=True)
    s = await hive(pool, "ur-target")
    await seed(pool, s)
    async with pool.connection() as conn:
        expected = (await usage_rollup(conn, s.id)).model_dump(mode="json")
    app = create_app(make_settings(dsn), pool)
    async with client_for(app, boss.leader_ip) as http:
        r = await http.get(f"{ADMIN_PREFIX}/sessions/{s.slug}/usage", headers=headers(boss.id))
        missing = await http.get(
            f"{ADMIN_PREFIX}/sessions/no-such-session/usage", headers=headers(boss.id)
        )
    assert r.status_code == 200, r.text
    assert r.json() == expected
    assert missing.status_code == 404


async def test_session_usage_endpoint_gate(pool, dsn):
    leader = await hive(pool, "ur-leader")
    victim = await hive(pool, "ur-victim")
    app = create_app(make_settings(dsn), pool)
    async with client_for(app, leader.leader_ip) as http:
        for slug in (victim.slug, leader.slug):
            r = await http.get(f"{ADMIN_PREFIX}/sessions/{slug}/usage", headers=headers(leader.id))
            assert r.status_code == 403, r.text
