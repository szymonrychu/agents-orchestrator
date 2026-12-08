"""Live command grants in the wrapper managed-settings overlay (S-230 step 2): composition, the
create that only stores and wakes, the reconciler push (durable `pushed_at`, retry, expiry) and
the bootstrap PUT. The wrapper client records every PUT /v1/managed-settings."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fakes.fake_taskboard import FakeTaskboard
from test_admin_command_grants import TOKEN, approval
from test_agent_session_messaging import hive
from test_api_agent import KEY, client_for, headers, make_settings
from test_managed_settings import OVERLAY, Recording

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.command_grant_overlay import compose_overlay
from agents_orchestrator.db import command_grants
from agents_orchestrator.reconciler import command_grants as grants_mod
from agents_orchestrator.settings import Settings
from agents_orchestrator.wrapper.models import WrapperUnreachable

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


async def test_create_only_stores_the_grant_and_never_calls_a_wrapper(pool, dsn):
    base = make_settings(dsn).model_dump()
    settings = Settings(
        **{**base, "master_key": KEY, "taskboard_url": "http://tb.test", "taskboard_token": TOKEN}
    )
    app = create_app(settings, pool)
    board = FakeTaskboard(TOKEN)
    app.state.taskboard_transport = httpx.MockTransport(board.handler)
    called: list[httpx.Request] = []

    def wrapper(request: httpx.Request) -> httpx.Response:
        called.append(request)
        return httpx.Response(200, json={})

    app.state.wrapper_http = httpx.AsyncClient(transport=httpx.MockTransport(wrapper))
    boss = await hive(pool, "go-boss", superleader=True)
    target = await hive(pool, "go-target")
    board.approvals.append(approval(target))
    async with client_for(app, boss.leader_ip) as http:
        r = await http.post(
            f"{ADMIN_PREFIX}/sessions/{target.slug}/command-grants",
            headers=headers(boss.id),
            json={"approval_id": 7},
        )
    await app.state.wrapper_http.aclose()
    assert r.status_code == 201, r.text
    assert "push" not in r.json()
    assert called == []
    assert await pushed_at(pool) == [None]


class Putting(Recording):
    """Records each overlay PUT; `down` makes every PUT unreachable."""

    def __init__(self, *a, **kw) -> None:
        super().__init__(*a, **kw)
        self.puts: list[dict] = []
        self.down = False

    async def put_managed_settings(self, overlay):
        self.calls.append("put_managed_settings")
        if self.down:
            raise WrapperUnreachable("connect refused")
        self.puts.append(overlay)
        return {}

    async def aclose(self) -> None:
        """Kept open: the test reuses this one client for every pod and pass."""


async def pushed_at(pool) -> list:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT pushed_at FROM command_grants ORDER BY id")
        return [row[0] for row in await cur.fetchall()]


async def revoked(pool) -> list[bool]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT revoked_at IS NOT NULL FROM command_grants ORDER BY id")
        return [row[0] for row in await cur.fetchall()]


async def grant(env, session_id, expires_in: timedelta, approval_id: int = 7):
    async with env.pool.connection() as conn:
        await command_grants.insert(
            conn, session_id, approval_id, "T-1", "git push origin main", RULE, "boss",
            datetime.now(UTC) + expires_in,
        )  # fmt: skip


async def running(env, fake, **spec):
    """A session whose pod is up and bootstrapped, and the recording client of its wrapper."""
    c = await env.session("alpha", **spec)
    await env.rec.reconcile_once()
    client = Putting(fake.base_url, fake.token)
    env.client_override = client
    return c, client


def allowed(overlay) -> list[str]:
    return (overlay.get("permissions") or {}).get("allow") or []


async def test_reconcile_pushes_a_new_grant_and_marks_it_pushed(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(hours=1))
    await env.rec.grants.push(c)
    assert [allowed(o) for o in client.puts] == [[RULE]]
    assert (await pushed_at(env.pool))[0] is not None
    client.puts.clear()
    assert await env.rec.grants.pending(datetime.now(UTC)) == set()


async def test_reconcile_pass_pushes_pending_grants_only(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(hours=1))
    assert await env.rec.grants.pending(datetime.now(UTC)) == {c.id}
    await env.rec.reconcile_once()
    assert any(allowed(o) == [RULE] for o in client.puts)
    assert (await pushed_at(env.pool))[0] is not None


async def test_push_failure_leaves_pushed_at_null_and_next_pass_retries(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(hours=1))
    client.down = True
    await env.rec.reconcile_once()
    assert await pushed_at(env.pool) == [None]
    client.down = False
    await env.rec.reconcile_once()
    assert any(allowed(o) == [RULE] for o in client.puts)
    assert (await pushed_at(env.pool))[0] is not None


async def test_expiry_pushes_without_the_rule_then_revokes(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(hours=1))
    await env.rec.grants.push(c)
    async with env.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    client.puts.clear()
    assert await env.rec.grants.pending(datetime.now(UTC)) == {c.id}
    await env.rec.grants.push(c)
    assert client.puts == [{}]  # no preset overlay: the empty overlay replaces the rule away
    assert await revoked(env.pool) == [True]  # revoked, row kept


async def test_failed_revocation_keeps_the_expired_row_until_a_push_takes(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(seconds=-1))
    client.down = True
    await env.rec.grants.push(c)
    assert len(await pushed_at(env.pool)) == 1  # the revocation is not lost
    client.down = False
    await env.rec.grants.push(c)
    assert all(RULE not in json.dumps(o) for o in client.puts)
    assert await revoked(env.pool) == [True]  # revoked, row kept


async def test_grant_expiring_between_cutoff_and_revoke_is_kept_and_revoked_next(env, fake):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(seconds=-1))  # expired now, but live at the earlier cutoff
    await env.rec.grants.push(c, datetime.now(UTC) - timedelta(seconds=10))
    assert [allowed(o) for o in client.puts] == [[RULE]]
    assert len(await pushed_at(env.pool)) == 1  # the pods still carry the rule: not revoked
    client.puts.clear()
    assert await env.rec.grants.pending(datetime.now(UTC)) == {c.id}
    await env.rec.grants.push(c)
    assert all(RULE not in json.dumps(o) for o in client.puts)
    assert await revoked(env.pool) == [True]  # revoked, row kept


async def test_grant_inserted_between_read_and_settle_stays_unpushed(env, fake, monkeypatch):
    c, client = await running(env, fake)
    await grant(env, c.id, timedelta(hours=1))
    real = grants_mod.grants_repo.list_live

    async def read_then_insert(conn, session_id, now):
        rows = await real(conn, session_id, now)
        await grant(env, c.id, timedelta(hours=1), approval_id=8)  # lands after the read
        return rows

    monkeypatch.setattr(grants_mod.grants_repo, "list_live", read_then_insert)
    await env.rec.grants.push(c)
    monkeypatch.undo()
    pushed = await pushed_at(env.pool)
    assert pushed[0] is not None
    assert pushed[1] is None
    assert await env.rec.grants.pending(datetime.now(UTC)) == {c.id}
    await env.rec.grants.push(c)
    assert all(p is not None for p in await pushed_at(env.pool))


async def test_repush_keeps_preset_keys_and_allow_entries(env, fake):
    preset = {**OVERLAY, "permissions": {"allow": ["Bash(ls)"], "deny": ["Bash(rm *)"]}}
    c, client = await running(env, fake, wrapper={"managed_settings": preset})
    await grant(env, c.id, timedelta(hours=1))
    await env.rec.grants.push(c)
    async with env.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    await env.rec.grants.push(c)
    first, second = client.puts
    for overlay in (first, second):
        assert overlay["enabledPlugins"] == OVERLAY["enabledPlugins"]
        assert overlay["permissions"]["deny"] == ["Bash(rm *)"]
    assert allowed(first) == ["Bash(ls)", RULE]
    assert allowed(second) == ["Bash(ls)"]


@pytest.mark.parametrize(
    ("expires_in", "allowed_rule"),
    [(timedelta(hours=1), True), (timedelta(seconds=-5), False)],
)
async def test_bootstrap_includes_only_live_grants(env, fake, expires_in, allowed_rule):
    c = await env.session("alpha", wrapper={"managed_settings": OVERLAY})
    await grant(env, c.id, expires_in)
    async with env.pool.connection() as conn:  # a pushed live grant: only the bootstrap PUTs
        await conn.execute("UPDATE command_grants SET pushed_at = now()")
    client = Putting(fake.base_url, fake.token)
    env.client_override = client
    await env.rec.reconcile_once()
    assert client.puts
    for overlay in client.puts:
        assert overlay["enabledPlugins"] == OVERLAY["enabledPlugins"]
        assert (RULE in json.dumps(overlay)) is allowed_rule


async def test_bootstrap_without_preset_overlay_or_grants_does_not_put(env, fake):
    await env.session("alpha")
    rec = Recording(fake.base_url, fake.token)
    env.client_override = rec
    await env.rec.reconcile_once()
    assert "put_managed_settings" not in rec.calls
