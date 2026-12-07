"""Live command grants in the wrapper managed-settings overlay (S-230 step 2): composition, the
push on create, the expiry sweep with its retry, and the bootstrap PUT. The wrapper is a recording
fake that answers every PUT /v1/managed-settings."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fakes.fake_taskboard import FakeTaskboard
from test_admin_command_grants import TOKEN, approval
from test_agent_session_messaging import hive
from test_api_agent import KEY, client_for, headers, make_settings
from test_managed_settings import OVERLAY, Recording

from agents_orchestrator.api import command_grant_sweep
from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.command_grant_overlay import compose_overlay
from agents_orchestrator.db import command_grants
from agents_orchestrator.settings import Settings

RULE = "Bash(git push origin main)"


@pytest.mark.parametrize(
    ("preset", "rules", "expected"),
    [
        (None, [], None),
        ({}, [], {}),
        (OVERLAY, [], OVERLAY),
        (None, [RULE], {"permissions": {"allow": [RULE]}}),
        (
            {**OVERLAY, "permissions": {"allow": ["Bash(ls)"], "deny": ["Bash(rm *)"]}},
            [RULE, "Bash(ls)", RULE],
            {
                **OVERLAY,
                "permissions": {"allow": ["Bash(ls)", RULE], "deny": ["Bash(rm *)"]},
            },
        ),
    ],
)
def test_compose_keeps_preset_and_appends_rules_once(preset, rules, expected):
    before = json.dumps(preset)
    assert compose_overlay(preset, rules) == expected
    assert json.dumps(preset) == before  # the preset is not mutated


class Wrapper:
    """Records every PUT; `down` answers 503; `hold` (an Event) parks the first PUT until set."""

    def __init__(self) -> None:
        self.puts: list[tuple[str, dict]] = []
        self.down = False
        self.hold: asyncio.Event | None = None
        self.started = asyncio.Event()
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        hold, self.hold = self.hold, None
        if hold is not None:
            self.started.set()
            await hold.wait()
        if self.down:
            return httpx.Response(503, json={"error": {"code": "unavailable", "message": "x"}})
        self.puts.append((request.url.host, json.loads(request.content)["overlay"]))
        return httpx.Response(200, json={})


class Rig:
    pass


@pytest.fixture
async def rig(pool, dsn):
    base = make_settings(dsn).model_dump()
    settings = Settings(
        **{**base, "master_key": KEY, "taskboard_url": "http://tb.test", "taskboard_token": TOKEN}
    )
    app = create_app(settings, pool)
    r = Rig()
    r.board = FakeTaskboard(TOKEN)
    app.state.taskboard_transport = httpx.MockTransport(r.board.handler)
    r.wrapper = Wrapper()
    app.state.wrapper_http = r.wrapper.http
    r.app, r.pool = app, pool
    r.boss = await hive(pool, "go-boss", superleader=True)
    r.target = await hive(pool, "go-target")
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agents SET url = 'http://pod' || ordinal || ':8080' WHERE session_id = %s",
            (r.target.id,),
        )
    r.board.approvals.append(approval(r.target))

    async def create(**body):
        async with client_for(app, r.boss.leader_ip) as http:
            return await http.post(
                f"{ADMIN_PREFIX}/sessions/{r.target.slug}/command-grants",
                headers=headers(r.boss.id),
                json={"approval_id": 7, **body},
            )

    r.create = create
    yield r
    await r.wrapper.http.aclose()


def allow_of(overlay):
    return overlay["permissions"]["allow"]


async def test_create_pushes_rule_to_every_pod_of_the_session(rig):
    r = await rig.create()
    assert r.status_code == 201, r.text
    assert r.json()["push"] == "ok"
    assert sorted(h for h, _ in rig.wrapper.puts) == ["pod0", "pod1"]
    assert all(allow_of(o) == [RULE] for _, o in rig.wrapper.puts)


async def test_sweep_after_expiry_deletes_grant_and_repushes_without_rule(rig):
    assert (await rig.create(ttl_seconds=1)).status_code == 201
    rig.wrapper.puts.clear()
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    await command_grant_sweep.sweep_once(rig.app)
    async with rig.pool.connection() as conn:
        assert await command_grants.list_all_live(conn, datetime.now(UTC)) == []
        cur = await conn.execute("SELECT count(*) FROM command_grants")
        assert (await cur.fetchone())[0] == 0
    assert len(rig.wrapper.puts) == 2
    assert all(RULE not in json.dumps(o) for _, o in rig.wrapper.puts)
    rig.wrapper.puts.clear()
    await command_grant_sweep.sweep_once(rig.app)  # nothing left to do
    assert rig.wrapper.puts == []


async def test_push_failure_keeps_grant_and_sweep_retries(rig):
    rig.wrapper.down = True
    r = await rig.create()
    assert r.status_code == 201 and r.json()["push"] == "failed"
    async with rig.pool.connection() as conn:
        assert len(await command_grants.list_all_live(conn, datetime.now(UTC))) == 1
    rig.wrapper.down = False
    await command_grant_sweep.sweep_once(rig.app)
    assert sorted(h for h, _ in rig.wrapper.puts) == ["pod0", "pod1"]
    assert all(allow_of(o) == [RULE] for _, o in rig.wrapper.puts)
    rig.wrapper.puts.clear()
    await command_grant_sweep.sweep_once(rig.app)  # the flag is cleared
    assert rig.wrapper.puts == []


async def grant(env, session_id, expires_in: timedelta):
    async with env.pool.connection() as conn:
        await command_grants.insert(
            conn, session_id, 7, "T-1", "git push origin main", RULE, "boss",
            datetime.now(UTC) + expires_in,
        )  # fmt: skip


@pytest.mark.parametrize(
    ("expires_in", "allowed"),
    [(timedelta(hours=1), True), (timedelta(seconds=-5), False)],
)
async def test_bootstrap_includes_only_live_grants(env, fake, expires_in, allowed):
    c = await env.session("alpha", wrapper={"managed_settings": OVERLAY})
    await grant(env, c.id, expires_in)
    puts: list[dict] = []

    class Putting(Recording):
        async def put_managed_settings(self, overlay):
            puts.append(overlay)
            return {}

    env.client_override = Putting(fake.base_url, fake.token)
    await env.rec.reconcile_once()
    (overlay,) = puts
    assert overlay["enabledPlugins"] == OVERLAY["enabledPlugins"]
    assert (RULE in json.dumps(overlay)) is allowed


async def test_bootstrap_without_preset_overlay_or_grants_does_not_put(env, fake):
    await env.session("alpha")
    rec = Recording(fake.base_url, fake.token)
    env.client_override = rec
    await env.rec.reconcile_once()
    assert "put_managed_settings" not in rec.calls


async def test_concurrent_pushes_end_with_the_latest_composition(rig):
    rig.wrapper.hold = asyncio.Event()
    hold = rig.wrapper.hold
    first = asyncio.create_task(command_grant_sweep.push_session(rig.app, rig.target.id))
    await rig.wrapper.started.wait()  # the first push has read zero grants and is mid PUT
    async with rig.pool.connection() as conn:
        await command_grants.insert(
            conn, rig.target.id, 7, "T-1", "git push origin main", RULE, "boss",
            datetime.now(UTC) + timedelta(hours=1),
        )  # fmt: skip
    second = asyncio.create_task(command_grant_sweep.push_session(rig.app, rig.target.id))
    await asyncio.sleep(0.05)
    hold.set()
    assert await first and await second
    last = {}
    for host, overlay in rig.wrapper.puts:
        last[host] = overlay
    assert sorted(last) == ["pod0", "pod1"]
    assert all(allow_of(o) == [RULE] for o in last.values())


async def test_failed_revocation_push_keeps_expired_row_until_it_takes(rig):
    assert (await rig.create(ttl_seconds=1)).status_code == 201
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    rig.wrapper.puts.clear()
    rig.wrapper.down = True
    await command_grant_sweep.sweep_once(rig.app)
    async with rig.pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM command_grants")
        assert (await cur.fetchone())[0] == 1  # the revocation is not lost
    rig.wrapper.down = False
    await command_grant_sweep.sweep_once(rig.app)
    assert len(rig.wrapper.puts) == 2
    assert all(RULE not in json.dumps(o) for _, o in rig.wrapper.puts)
    async with rig.pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM command_grants")
        assert (await cur.fetchone())[0] == 0


async def test_hook_exception_still_stores_grant_and_flags_session(rig):
    async def boom(session_id):
        raise RuntimeError("db gone")

    rig.app.state.on_grants_changed = boom
    r = await rig.create()
    assert r.status_code == 201 and r.json()["push"] == "failed"
    assert rig.target.id in rig.app.state.grant_push_failed
    async with rig.pool.connection() as conn:
        assert len(await command_grants.list_all_live(conn, datetime.now(UTC))) == 1


async def test_sweep_repush_keeps_preset_overlay_and_allow_entries(rig):
    preset = {**OVERLAY, "permissions": {"allow": ["Bash(ls)"]}}
    async with rig.pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET spec = jsonb_set(spec, '{wrapper}', %s::jsonb) WHERE id = %s",
            (json.dumps({"managed_settings": preset}), rig.target.id),
        )
    assert (await rig.create(ttl_seconds=1)).status_code == 201
    assert all(allow_of(o) == ["Bash(ls)", RULE] for _, o in rig.wrapper.puts)
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    rig.wrapper.puts.clear()
    await command_grant_sweep.sweep_once(rig.app)
    assert len(rig.wrapper.puts) == 2
    for _, o in rig.wrapper.puts:
        assert o["enabledPlugins"] == OVERLAY["enabledPlugins"]
        assert allow_of(o) == ["Bash(ls)"]


async def test_grant_expiring_during_push_is_not_deleted_and_is_revoked_next_pass(rig):
    assert (await rig.create(ttl_seconds=3600)).status_code == 201
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() + interval '1 second'")
    rig.app.state.grant_push_failed.add(rig.target.id)
    rig.wrapper.puts.clear()
    rig.wrapper.hold = asyncio.Event()
    hold = rig.wrapper.hold
    sweep = asyncio.create_task(command_grant_sweep.sweep_once(rig.app))
    await rig.wrapper.started.wait()  # the push read the grant as live
    await asyncio.sleep(1.3)  # the grant expires while the push is in flight
    hold.set()
    await sweep
    assert all(RULE in json.dumps(o) for _, o in rig.wrapper.puts)
    async with rig.pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM command_grants")
        assert (await cur.fetchone())[0] == 1  # not deleted: the pods still carry the rule
    rig.wrapper.puts.clear()
    await command_grant_sweep.sweep_once(rig.app)
    assert len(rig.wrapper.puts) == 2
    assert all(RULE not in json.dumps(o) for _, o in rig.wrapper.puts)
    async with rig.pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM command_grants")
        assert (await cur.fetchone())[0] == 0
