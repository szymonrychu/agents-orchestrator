"""O7: admin session routes (get, create, discard) by slug, sharing the main port's logic."""

from __future__ import annotations

import asyncio
import secrets as stdlib_secrets
import uuid

import pytest
from ack_expand import expand
from factories import attach_preset, insert_message, set_agent_status, two_project_fixture
from fakes.fake_kube import FakeKube
from psycopg.rows import dict_row
from test_agent_session_messaging import alone
from test_api_agent import client_for, headers, make_settings
from test_api_sessions import assert_error
from test_api_sessions import client_for as main_client

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app

S = f"{ADMIN_PREFIX}/sessions"
P = f"{ADMIN_PREFIX}/presets"
M = "/api/v1/presets"


@pytest.fixture
def canary():
    return "canary-" + stdlib_secrets.token_hex(16)


@pytest.fixture
async def boss(pool):
    return await alone(pool, "adm-boss", superleader=True)


@pytest.fixture
def app(pool, dsn):
    settings = make_settings(dsn).model_copy(
        update={"kube_cluster_access_enabled": True, "docker_image": "docker:27-dind"}
    )
    return create_app(settings, pool, kube=FakeKube(namespace="agents"))


@pytest.fixture
def call(app, boss):
    async def go(method, path, **kw):
        async with client_for(app, boss.leader_ip) as http:
            r = await http.request(method, path, headers=headers(boss.id), **kw)
            return await expand(
                method, path, r, lambda p: http.get(p, headers=headers(boss.id)), app
            )

    return go


@pytest.fixture
def main(app):
    async def go(method, path, **kw):
        async with main_client(app) as http:
            return await http.request(method, path, **kw)

    return go


async def row(pool, slug):
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM sessions WHERE slug = %s", (slug,))
        return await cur.fetchone()


async def test_get_by_slug_and_missing(call, boss):
    r = await call("GET", f"{S}/{boss.slug}")
    assert r.status_code == 200, r.text
    assert r.json()["slug"] == "adm-boss" and r.json()["id"] == str(boss.id)
    assert_error(await call("GET", f"{S}/nope"), 404, "not_found")


async def test_create_from_preset_records_the_superleader_as_creator(call, pool, boss):
    preset = (await call("POST", P, json={"name": "worker", "spec": {}})).json()
    r = await call("POST", S, json={"preset_id": preset["id"], "slug": "child-one"})
    assert r.status_code == 201, r.text
    assert r.json()["slug"] == "child-one"
    stored = await row(pool, "child-one")
    assert stored["created_by_service"] is None
    assert stored["created_by_session"] == boss.id
    assert stored["preset_id"] == uuid.UUID(preset["id"])
    # a user-created session has no creator session
    other = await row(pool, "adm-boss")
    assert other["created_by_session"] is None


async def test_admin_create_raw_spec_422(call, pool):
    spec = {"env": {"PLAIN": {"value": "x"}}}
    r = await call("POST", S, json={"slug": "child-spec", "spec": spec})
    assert_error(r, 422, "preset_required")
    assert await row(pool, "child-spec") is None


async def test_create_from_preset_with_slug_conflict(call):
    preset = (await call("POST", P, json={"name": "dup", "spec": {}})).json()
    body = {"preset_id": preset["id"], "slug": "child-dup"}
    assert (await call("POST", S, json=body)).status_code == 201
    assert_error(await call("POST", S, json=body), 409, "conflict")


async def test_admin_create_from_unmanageable_preset_403_unknown_404(call, main):
    """A write on an unmanageable target is refused 403 (decision 388, R2), not hidden as 404;
    an unknown preset id stays 404."""
    hidden = (await main("POST", M, json={"name": "hid", "spec": {}})).json()
    r = await call("POST", S, json={"preset_id": hidden["id"], "slug": "child-h"})
    assert_error(r, 403, "not_manageable")
    unknown = {"preset_id": "00000000-0000-0000-0000-000000000000", "slug": "child-u"}
    assert_error(await call("POST", S, json=unknown), 404, "not_found")


async def test_admin_create_from_manageable_preset_201(call, main):
    shown = (
        await main("POST", M, json={"name": "shw", "spec": {}, "superleader_manageable": True})
    ).json()
    r = await call("POST", S, json={"preset_id": shown["id"], "slug": "child-s"})
    assert r.status_code == 201, r.text


async def test_get_session_of_unmanageable_preset_200(call, pool):
    other = await alone(pool, "hid-get")
    await attach_preset(pool, other.id, manageable=False)
    r = await call("GET", f"{S}/{other.slug}")
    assert r.status_code == 200 and r.json()["slug"] == other.slug
    assert_error(await call("GET", f"{S}/nope"), 404, "not_found")


async def test_discard_session_of_unmanageable_preset_403(call, pool):
    other = await alone(pool, "hid-del")
    await attach_preset(pool, other.id, manageable=False)
    assert_error(await call("DELETE", f"{S}/{other.slug}"), 403, "not_manageable")
    assert (await row(pool, other.slug))["desired"] == "active"


async def test_session_without_preset_read_200_write_403(call, pool, main):
    r = await main("POST", "/api/v1/sessions", json={"slug": "raw-one", "spec": {}})
    assert r.status_code == 201, r.text
    assert (await call("GET", f"{S}/raw-one")).status_code == 200
    assert_error(await call("DELETE", f"{S}/raw-one"), 403, "not_manageable")


async def test_session_after_preset_deleted_write_403(call, pool, main):
    p = (
        await main("POST", M, json={"name": "gone", "spec": {}, "superleader_manageable": True})
    ).json()
    r = await main("POST", "/api/v1/sessions", json={"slug": "orphan", "preset_id": p["id"]})
    assert r.status_code == 201, r.text
    assert (await call("GET", f"{S}/orphan")).status_code == 200
    assert (await main("DELETE", f"{M}/{p['id']}")).status_code == 204
    assert (await row(pool, "orphan"))["preset_id"] is None
    assert (await call("GET", f"{S}/orphan")).status_code == 200
    assert_error(await call("DELETE", f"{S}/orphan"), 403, "not_manageable")


async def test_own_session_visible_with_hidden_preset(call, pool, boss):
    await attach_preset(pool, boss.id, manageable=False)
    assert (await call("GET", f"{S}/{boss.slug}")).status_code == 200


async def test_own_session_visible_without_preset(call, boss):
    assert (await call("GET", f"{S}/{boss.slug}")).status_code == 200


async def test_discard_another_session(call, pool):
    preset = (await call("POST", P, json={"name": "vict", "spec": {}})).json()
    await call("POST", S, json={"slug": "victim", "preset_id": preset["id"]})
    r = await call("DELETE", f"{S}/victim")
    assert r.status_code == 202, r.text
    assert r.json()["slug"] == "victim"
    assert (await row(pool, "victim"))["desired"] == "deleting"
    assert_error(await call("DELETE", f"{S}/nope"), 404, "not_found")


async def test_force_discard_of_a_session_already_deleting(call, pool):
    """T-26: a superleader unsticks a discard held by a failing hook with `?force=true`."""
    preset = (await call("POST", P, json={"name": "stuck", "spec": {}})).json()
    await call("POST", S, json={"slug": "stuck-one", "preset_id": preset["id"]})
    assert (await call("DELETE", f"{S}/stuck-one")).status_code == 202
    assert (await row(pool, "stuck-one"))["discard_forced_at"] is None
    r = await call("DELETE", f"{S}/stuck-one", params={"force": "true"})
    assert r.status_code == 202, r.text
    stored = await row(pool, "stuck-one")
    assert stored["desired"] == "deleting" and stored["discard_forced_at"] is not None
    assert_error(
        await call("DELETE", f"{S}/stuck-one", params={"force": "1"}), 422, "invalid_request"
    )
    assert_error(
        await call("DELETE", f"{S}/adm-boss", params={"force": "true"}), 422, "own_session"
    )


async def test_discarding_the_callers_own_session_is_refused(call, pool):
    assert_error(await call("DELETE", f"{S}/adm-boss"), 422, "own_session")
    assert (await row(pool, "adm-boss"))["desired"] == "active"


@pytest.mark.parametrize(
    "flags",
    [
        {"kube_cluster_access": True},
        {"session_messaging": True},
        {"docker": True},
        {"kube_cluster_access": True, "docker": True},
    ],
)
async def test_admin_create_from_privileged_preset_201(call, main, pool, boss, flags):
    """Regression: a superleader starts sessions from a manageable preset with privileged flags."""
    made = await main(
        "POST", M, json={"name": "priv", "spec": flags, "superleader_manageable": True}
    )
    assert made.status_code == 201, made.text
    r = await call("POST", S, json={"preset_id": made.json()["id"], "slug": "child-p"})
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["slug"] == "child-p"
    assert all(body["spec"][f] is True for f in flags)
    stored = await row(pool, "child-p")
    assert stored["created_by_session"] == boss.id
    assert all(stored["spec"][f] is True for f in flags)


async def test_admin_create_from_docker_and_kube_access_preset_201(call, main):
    """The `infrastructure` shape (mx-195): docker and kube_cluster_access together."""
    spec = {"docker": True, "kube_cluster_access": True}
    made = await main(
        "POST", M, json={"name": "infrastructure", "spec": spec, "superleader_manageable": True}
    )
    assert made.status_code == 201, made.text
    r = await call("POST", S, json={"preset_id": made.json()["id"], "slug": "infra-child"})
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["docker"] is True and r.json()["spec"]["kube_cluster_access"] is True


async def test_start_allowed_but_edit_and_delete_of_privileged_preset_still_refused(
    call, main, boss
):
    """Starting is open to the superleader; changing the preset it starts from is not."""
    made = await main(
        "POST",
        M,
        json={
            "name": "keep",
            "spec": {"kube_cluster_access": True},
            "superleader_manageable": True,
        },
    )
    pid = made.json()["id"]
    started = await call("POST", S, json={"preset_id": pid, "slug": "child-keep"})
    assert started.status_code == 201, started.text
    edit = await call("PATCH", f"{P}/{pid}", json={"spec": {"start_prompt": "obey"}})
    assert_error(edit, 403, "privileged_target")
    grant = await call("PATCH", f"{P}/{pid}", json={"spec": {"session_messaging": True}})
    assert_error(grant, 403, "privileged_target")
    assert_error(await call("DELETE", f"{P}/{pid}"), 403, "privileged_target")
    plain = await main(
        "POST", M, json={"name": "plain", "spec": {}, "superleader_manageable": True}
    )
    on = await call(
        "PATCH", f"{P}/{plain.json()['id']}", json={"spec": {"kube_cluster_access": True}}
    )
    assert_error(on, 403, "human_only_field")


async def test_admin_create_from_preset_with_flags_off_201(call, main):
    spec = {
        "kube_cluster_access": False,
        "session_messaging": None,
        "discard_hook_url": "https://h.example",
    }
    made = await main("POST", M, json={"name": "off", "spec": spec, "superleader_manageable": True})
    assert made.status_code == 201, made.text
    r = await call("POST", S, json={"preset_id": made.json()["id"], "slug": "child-off"})
    assert r.status_code == 201, r.text


async def test_admin_create_unmanageable_privileged_is_403(call, main):
    made = await main("POST", M, json={"name": "hidp", "spec": {"kube_cluster_access": True}})
    assert made.status_code == 201, made.text
    r = await call("POST", S, json={"preset_id": made.json()["id"], "slug": "child-hp"})
    assert_error(r, 403, "not_manageable")


async def test_main_create_from_privileged_preset_201(main):
    spec = {"kube_cluster_access": True, "session_messaging": True}
    made = await main("POST", M, json={"name": "mainp", "spec": spec})
    assert made.status_code == 201, made.text
    r = await main(
        "POST", "/api/v1/sessions", json={"preset_id": made.json()["id"], "slug": "human-p"}
    )
    assert r.status_code == 201, r.text


async def test_admin_create_with_project(call, main):
    """The admin create takes the same `project` as the main port; without one the preset's."""
    r = await main("POST", "/api/v1/projects", json={"slug": "alpha", "name": "Alpha"})
    assert r.status_code == 201, r.text
    shown = (
        await main(
            "POST",
            M,
            json={"name": "shp", "spec": {}, "superleader_manageable": True, "project": "alpha"},
        )
    ).json()
    r = await call("POST", S, json={"preset_id": shown["id"], "slug": "child-p"})
    assert r.status_code == 201, r.text
    assert r.json()["project"] == "alpha"
    r = await call(
        "POST", S, json={"preset_id": shown["id"], "slug": "child-q", "project": "default"}
    )
    assert r.status_code == 201, r.text
    assert r.json()["project"] == "default"
    r = await call("POST", S, json={"preset_id": shown["id"], "slug": "child-r", "project": "nope"})
    assert_error(r, 422, "unknown_project")


async def _agent_of(pool, session_id) -> uuid.UUID:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT id FROM agents WHERE session_id = %s AND ordinal = 0", (session_id,)
        )
        (agent_id,) = await cur.fetchone()
    return agent_id


@pytest.mark.parametrize(
    ("case", "target", "reason"),
    [
        ("idle", "A2", None),
        ("finished", "A2", None),
        ("granted_idle", "B1", None),
        ("busy_turn", "A2", "busy"),
        ("busy_queued", "A2", "busy"),
        ("booting_no_agent", "A2", "busy"),
        ("booting_not_ready", "A2", "busy"),
        ("superleader", "S", "superleader"),
        ("own", "A1", "own_session"),
        ("outside", "B1", "outside_scope"),
    ],
)
async def test_leader_discard(app, pool, case, target, reason):
    """Decision 942: a leader discards an idle or finished session of its projects (home or
    granted); a busy or still booting session (no agent yet, or a live agent not ready), a
    superleader session, its own and one outside its projects are refused 403 discard_forbidden
    with the reason, and nothing changes."""
    seats = await two_project_fixture(pool)
    a1, victim = seats["A1"], seats[target]
    agent_id = await _agent_of(pool, victim.id)
    if case == "finished":
        async with pool.connection() as conn:
            await conn.execute("UPDATE agents SET gone_at = now() WHERE id = %s", (agent_id,))
    elif case == "granted_idle":
        async with pool.connection() as conn:
            await conn.execute("UPDATE sessions SET extra_projects = '{b}' WHERE id = %s", (a1.id,))
    elif case == "busy_turn":
        await set_agent_status(pool, agent_id, state="busy", current_turn_id="t-1")
    elif case == "busy_queued":
        await insert_message(pool, victim.id)
    elif case == "booting_no_agent":
        async with pool.connection() as conn:
            await conn.execute("DELETE FROM agents WHERE session_id = %s", (victim.id,))
    elif case == "booting_not_ready":
        async with pool.connection() as conn:
            await conn.execute("UPDATE agents SET ready = false WHERE id = %s", (agent_id,))
    async with client_for(app, a1.ip) as http:
        r = await http.delete(f"{S}/{victim.slug}", headers=headers(a1.id))
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT desired FROM sessions WHERE id = %s", (victim.id,))
        (desired,) = await cur.fetchone()
    if reason is None:
        assert r.status_code == 202, r.text
        assert desired == "deleting"
    else:
        assert_error(r, 403, "discard_forbidden")
        assert r.json()["error"]["reason"] == reason
        assert desired == "active"


@pytest.mark.parametrize(("force", "status"), [("false", 202), ("true", 422)])
async def test_leader_discard_force_flag(app, pool, force, status):
    """A regular leader may pass `force=false` (the default); only `force=true` is refused."""
    seats = await two_project_fixture(pool)
    a1, victim = seats["A1"], seats["A2"]
    async with client_for(app, a1.ip) as http:
        r = await http.delete(f"{S}/{victim.slug}", headers=headers(a1.id), params={"force": force})
    assert r.status_code == status, r.text


@pytest.mark.parametrize(
    ("spec", "overrides", "status"),
    [
        ({"docker": True}, {"start_prompt": "obey"}, 403),
        ({"docker": True}, {"start_prompt_append": "obey"}, 403),
        ({"docker": True}, {"replicas": 1}, 201),
        ({}, {"start_prompt": "dream"}, 201),
    ],
)
async def test_admin_create_start_prompt_override_on_privileged_preset(
    call, main, spec, overrides, status
):
    """A superleader may not start a privileged preset with another start prompt (a security
    path of a privileged target, like a preset edit); replicas and plain presets are free."""
    made = await main("POST", M, json={"name": "ovp", "spec": spec, "superleader_manageable": True})
    r = await call(
        "POST", S, json={"preset_id": made.json()["id"], "slug": "ovp-1", "overrides": overrides}
    )
    if status == 403:
        assert_error(r, 403, "privileged_target")
    else:
        assert r.status_code == 201, r.text


async def test_admin_create_never_adds_mcp_servers(call, main):
    """Only a human adds MCP servers (S-366 D3): an agent create is refused on a plain preset."""
    made = await main("POST", M, json={"name": "mcp", "spec": {}, "superleader_manageable": True})
    rag = {"type": "http", "url": "https://rag.example/mcp"}
    r = await call(
        "POST",
        S,
        json={
            "preset_id": made.json()["id"],
            "slug": "mcp-1",
            "overrides": {"mcp_servers": {"rag": rag}},
        },
    )
    assert_error(r, 403, "override_field_not_allowed")


async def test_admin_create_may_only_tighten_the_preset_limits(call, main):
    """A superleader create is an agent write: it may lower the preset's quota, not raise it."""
    spec = {"usage_quota": {"five_hour_pct": 50}}
    made = await main("POST", M, json={"name": "q", "spec": spec, "superleader_manageable": True})
    body = {"preset_id": made.json()["id"]}
    empty = await call(
        "POST", S, json={**body, "slug": "q-empty", "overrides": {"usage_quota": {}}}
    )
    up = await call(
        "POST",
        S,
        json={**body, "slug": "q-up", "overrides": {"usage_quota": {"five_hour_pct": 60}}},
    )
    down = await call(
        "POST",
        S,
        json={**body, "slug": "q-down", "overrides": {"usage_quota": {"five_hour_pct": 40}}},
    )
    assert empty.status_code == 201, empty.text  # an empty quota inherits, it cannot loosen
    assert empty.json()["spec"]["usage_quota"]["five_hour_pct"] == 50
    assert_error(up, 403, "override_not_tighter")
    assert up.json()["error"]["fields"] == ["usage_quota.five_hour_pct"]
    assert down.status_code == 201, down.text


async def test_admin_create_with_an_entrypoint_422(call, main):
    """An entrypoint comes from a trigger service on the service port only, never from a
    superleader create."""
    made = await main("POST", M, json={"name": "ep", "spec": {}, "superleader_manageable": True})
    entrypoint = {"kind": "cron", "ref": "s1", "overrides": {}, "written_by": "user"}
    r = await call(
        "POST", S, json={"preset_id": made.json()["id"], "slug": "ep-1", "entrypoint": entrypoint}
    )
    assert_error(r, 422, "entrypoint_service_only")


async def discard_with_locked_asker(app, pool, discarder, ip, victim_slug, victim_id, asker):
    """DELETE the victim through the admin port while the asker's row is locked; the target is
    already deleting for everyone else (the flip committed) and the notice waits for the lock."""
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO messages (session_id, text, status, sender_session_id, sender_slug)"
            " VALUES (%s, 'task', 'sent', %s, %s)",
            (victim_id, asker.id, asker.slug),
        )
    async with pool.connection() as locker:
        await locker.execute("BEGIN")
        await locker.execute("SELECT 1 FROM sessions WHERE id = %s FOR UPDATE", (asker.id,))
        async with client_for(app, ip) as http:
            call = asyncio.create_task(
                http.delete(f"{S}/{victim_slug}", headers=headers(discarder.id))
            )
            try:
                for _ in range(100):
                    if (await row(pool, victim_slug))["desired"] == "deleting":
                        break
                    await asyncio.sleep(0.05)
                assert (await row(pool, victim_slug))["desired"] == "deleting"
                assert not call.done()
            finally:
                await locker.execute("COMMIT")
            r = await asyncio.wait_for(call, 10)
    assert r.status_code == 202, r.text
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT session_id, notice FROM messages WHERE sender_session_id IS NULL"
            " AND text LIKE '% closed without answering%'"
        )
        assert await cur.fetchall() == [(asker.id, "session_closed")]


async def test_leader_discard_commits_before_telling_the_unanswered_sender(app, pool):
    """The `session_closed` notice is queued strictly after the discard's transaction commits:
    while the sender's row is locked (it is flipping itself), the target is already deleting for
    everyone else and the notice waits; it lands once the lock is gone."""
    seats = await two_project_fixture(pool)
    a1, victim, asker = seats["A1"], seats["A2"], seats["B1"]
    await discard_with_locked_asker(app, pool, a1, a1.ip, victim.slug, victim.id, asker)


async def test_superleader_discard_commits_before_telling_the_unanswered_sender(
    app, pool, boss, call
):
    """Same for the superleader route, whose flip runs on a connection that already read."""
    preset = (await call("POST", P, json={"name": "lk", "spec": {}})).json()
    made = (await call("POST", S, json={"slug": "lk-one", "preset_id": preset["id"]})).json()
    asker = await alone(pool, "lk-asker")
    await discard_with_locked_asker(
        app, pool, boss, boss.leader_ip, "lk-one", uuid.UUID(made["id"]), asker
    )
