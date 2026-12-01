"""Entrypoint and manual overrides at session create, and the overrides check route (S-128)."""

from __future__ import annotations

import pytest
import pytest_asyncio
from psycopg.types.json import Jsonb
from test_api_sessions import assert_error, make_settings
from test_service_port import INSIDE, TOKENS, client
from test_start_prompt_first import _rows

from agents_orchestrator.api.app import create_app

C = "/api/v1/sessions"
P = "/api/v1/presets"


@pytest_asyncio.fixture
async def app(pool, dsn):
    settings = make_settings(dsn, service_tokens=TOKENS).model_copy(
        update={"docker_image": "docker:27-dind"}
    )
    return create_app(settings, pool)


def main(app):
    return client(app, 8000, peer=INSIDE, token=None)


def service(app):
    return client(app, 8002)


async def preset(app, spec: dict) -> str:
    async with main(app) as http:
        r = await http.post(P, json={"name": f"p-{len(str(spec))}-{id(spec)}", "spec": spec})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def entrypoint(overrides: dict, written_by: str = "user") -> dict:
    return {"kind": "cron", "ref": "s-1", "overrides": overrides, "written_by": written_by}


async def test_manual_wins_per_field_over_the_entrypoint_and_absent_inherits(app, pool):
    pid = await preset(
        app,
        {
            "replicas": 2,
            "max_replicas": 3,
            "start_prompt": "preset prompt",
            "model": "claude-opus-5-5",
            "effort": "high",
        },
    )
    body = {
        "preset_id": pid,
        "slug": "merged",
        "entrypoint": entrypoint({"model": "claude-sonnet-5-5", "effort": "low", "replicas": 1}),
        "overrides": {"model": "claude-haiku-5-5"},
    }
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    spec = r.json()["spec"]
    assert (spec["model"], spec["effort"], spec["replicas"], spec["max_replicas"]) == (
        "claude-haiku-5-5",
        "low",
        1,
        3,
    )
    assert [m["text"] for m in await _rows(pool, r.json()["id"])] == ["preset prompt"]


@pytest.mark.parametrize(
    ("preset_prompt", "overrides", "texts"),
    [
        ("base", {"start_prompt_append": "more"}, ["base\n\nmore"]),
        (None, {"start_prompt_append": "more"}, ["more"]),
        ("base", {"start_prompt": "new", "start_prompt_append": "more"}, ["new\n\nmore"]),
        ("base", {"start_prompt": "", "start_prompt_append": "more"}, ["more"]),
    ],
)
async def test_start_prompt_append_joins_after_the_prompt(
    app, pool, preset_prompt, overrides, texts
):
    pid = await preset(app, {"start_prompt": preset_prompt} if preset_prompt else {})
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "app", "overrides": overrides})
    assert r.status_code == 201, r.text
    assert [m["text"] for m in await _rows(pool, r.json()["id"])] == texts


@pytest.mark.parametrize(
    ("overrides", "fields"),
    [
        ({"image": "evil:1"}, ["image"]),
        ({"env": {"X": {"value": "1"}}}, ["env"]),
        ({"volumes": []}, ["volumes"]),
        ({"wrapper": {"permission_mode": "default"}}, ["wrapper"]),
        ({"init_scripts": ["x"]}, ["init_scripts"]),
        ({"kube_cluster_access": True}, ["kube_cluster_access"]),
        ({"kube_namespace_access": {}}, ["kube_namespace_access"]),
        ({"docker": True, "docker_cpu": "4"}, ["docker", "docker_cpu"]),
        ({"project": "x"}, ["project"]),
        ({"static": True}, ["static"]),
        ({"usage_quota": {"five_hour_pct": 10, "extra": 1}}, ["usage_quota.extra"]),
        ({"resources": {"limits": {}, "shares": {}}}, ["resources.shares"]),
        ({"resources": {"limits": {"gpu": "1"}}}, ["resources.limits.gpu"]),
        (
            {"resources": {"requests": {"cpu": "1", "ephemeral-storage": "1Gi"}}},
            ["resources.requests.ephemeral-storage"],
        ),
    ],
)
@pytest.mark.parametrize("where", ["manual", "entrypoint"])
async def test_fixed_core_fields_are_not_overridable(app, overrides, fields, where):
    body = {"preset_id": "00000000-0000-0000-0000-000000000001", "slug": "core"}
    if where == "manual":
        body["overrides"] = overrides
    else:
        body["entrypoint"] = entrypoint(overrides)
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert_error(r, 422, "override_field_not_allowed")
    assert r.json()["error"]["fields"] == fields


DYNAMIC = {"replicas": 2, "max_replicas": 3}


@pytest.mark.parametrize(
    ("spec", "overrides", "expected"),
    [
        (DYNAMIC, {"max_replicas": 2, "replicas": 3}, None),
        (DYNAMIC, {"max_replicas": 1}, (1, 1)),
        (DYNAMIC, {"max_replicas": 4, "replicas": 4}, (4, 4)),
        ({"replicas": 2, "max_replicas": 2, "static": True}, {"max_replicas": 1}, (1, 1)),
    ],
)
async def test_replicas_capped_by_the_effective_max_replicas(app, spec, overrides, expected):
    """An explicit replicas above the ceiling is refused; the preset's own replicas is clamped
    to a lowered ceiling."""
    pid = await preset(app, spec)
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "cap", "overrides": overrides})
    if expected is None:
        assert_error(r, 422, "overrides_replicas_above_max")
    else:
        assert r.status_code == 201, r.text
        assert (r.json()["spec"]["replicas"], r.json()["spec"]["max_replicas"]) == expected


LIMITS = {
    "replicas": 1,
    "max_replicas": 2,
    "usage_quota": {"five_hour_pct": 50, "seven_day_soft_pct": 40},
    "resources": {"limits": {"memory": "1Gi"}},
}
LOOSER = [
    (
        {"usage_quota": {"five_hour_pct": 80, "seven_day_soft_pct": 40}},
        ["usage_quota.five_hour_pct"],
    ),
    ({"usage_quota": {"five_hour_pct": 50}}, ["usage_quota.seven_day_soft_pct"]),
    ({"resources": {"limits": {"memory": "2Gi"}}}, ["resources.limits.memory"]),
    ({"max_replicas": 3}, ["max_replicas"]),
]


@pytest.mark.parametrize(("overrides", "fields"), LOOSER)
@pytest.mark.parametrize("written_by", ["agent", "user"])
async def test_only_an_agent_written_entrypoint_must_tighten(app, overrides, fields, written_by):
    pid = await preset(app, LIMITS)
    body = {"preset_id": pid, "slug": "lim", "entrypoint": entrypoint(overrides, written_by)}
    async with service(app) as http:
        r = await http.post(C, json=body)
    if written_by == "agent":
        assert_error(r, 403, "override_not_tighter")
        assert r.json()["error"]["fields"] == fields
    else:
        assert r.status_code == 201, r.text


@pytest.mark.parametrize(
    ("limits", "status"),
    [({"cpu": "64", "memory": "256Gi"}, 403), ({"cpu": "4"}, 201), ({"memory": "2Gi"}, 201)],
)
async def test_agent_resources_judged_against_the_default_where_the_preset_has_none(
    app, limits, status
):
    pid = await preset(app, {})
    over = {"resources": {"limits": limits}}
    body = {"preset_id": pid, "slug": "res", "entrypoint": entrypoint(over, "agent")}
    async with service(app) as http:
        r = await http.post(C, json=body)
    if status == 403:
        assert_error(r, 403, "override_not_tighter")
        assert r.json()["error"]["fields"] == ["resources.limits.cpu", "resources.limits.memory"]
    else:
        assert r.status_code == 201, r.text


ONE_KEY_PRESET = {"resources": {"limits": {"cpu": "2", "memory": "2Gi"}}}


async def one_key(app, limits):
    pid = await preset(app, ONE_KEY_PRESET)
    over = {"resources": {"limits": limits}}
    body = {"preset_id": pid, "slug": "res-one", "entrypoint": entrypoint(over, "agent")}
    async with service(app) as http:
        return await http.post(C, json=body)


@pytest.mark.parametrize(
    ("limits", "fields"),
    [
        ({"memory": "4Gi"}, ["resources.limits.memory"]),
        ({"cpu": "4", "memory": "1Gi"}, ["resources.limits.cpu"]),
    ],
)
async def test_agent_loosening_one_key_of_a_two_key_preset_is_refused(app, limits, fields):
    r = await one_key(app, limits)
    assert_error(r, 403, "override_not_tighter")
    assert r.json()["error"]["fields"] == fields


async def test_agent_tightening_one_key_of_a_two_key_preset_is_accepted(app):
    r = await one_key(app, {"cpu": "1"})
    assert r.status_code == 201, r.text


@pytest.mark.parametrize(("port", "status"), [("service", 403), ("main", 201)])
async def test_manual_overrides_of_a_calling_service_must_tighten(app, port, status):
    """A trigger service cannot vouch that a human wrote its manual overrides."""
    pid = await preset(app, LIMITS)
    looser = {"usage_quota": {"five_hour_pct": 80, "seven_day_soft_pct": 40}}
    async with service(app) if port == "service" else main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "svc", "overrides": looser})
    if status == 403:
        assert_error(r, 403, "override_not_tighter")
    else:
        assert r.status_code == 201, r.text


def soft_drops(caplog) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.levelname == "INFO" and "soft limit" in r.getMessage()
    ]


def lowered_default(pool, dsn):
    settings = make_settings(dsn, service_tokens=TOKENS).model_copy(
        update={"usage_quota_default": 50}
    )
    return create_app(settings, pool)


@pytest.mark.parametrize(
    ("quota", "expected"),
    [
        ({"seven_day_soft_pct": 60}, {}),
        ({"five_hour_pct": 40, "seven_day_soft_pct": 60}, {"five_hour_pct": 40}),
    ],
)
async def test_an_override_soft_limit_overtaken_by_the_default_hard_limit_is_dropped(
    pool, dsn, caplog, quota, expected
):
    """A stored binding outlives a lowered ORCH_USAGE_QUOTA_DEFAULT: its soft limit is dropped
    from the final quota, the rest kept (nothing left: the default quota), logged once after
    the insert naming the level it came from."""
    caplog.set_level("INFO")
    app = lowered_default(pool, dsn)
    pid = await preset(app, {"usage_quota": {"five_hour_pct": 30}})
    body = {"preset_id": pid, "slug": "soft", "entrypoint": entrypoint({"usage_quota": quota})}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    got = {k: v for k, v in (r.json()["spec"]["usage_quota"] or {}).items() if v is not None}
    assert got == expected
    [message] = soft_drops(caplog)
    assert "60" in message and "entrypoint:cron:s-1" in message, message


async def test_a_preset_soft_limit_replaced_by_an_override_quota_is_not_logged(pool, dsn, caplog):
    caplog.set_level("INFO")
    app = lowered_default(pool, dsn)
    async with main(app) as http:
        made = await http.post(
            P, json={"name": "old-soft", "spec": {"usage_quota": {"five_hour_pct": 30}}}
        )
    async with pool.connection() as conn:  # written before the default was lowered
        await conn.execute(
            "UPDATE presets SET spec = %s WHERE id = %s",
            (Jsonb({"usage_quota": {"seven_day_soft_pct": 60}}), made.json()["id"]),
        )
    over = {"usage_quota": {"five_hour_pct": 40}}
    body = {"preset_id": made.json()["id"], "slug": "rep", "overrides": over}
    async with main(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["usage_quota"]["five_hour_pct"] == 40
    assert soft_drops(caplog) == []


async def old_soft_preset(app, pool) -> str:
    """A preset written before the default was lowered: its soft limit 60 is overtaken by 50."""
    pid = await preset(app, {"usage_quota": {"five_hour_pct": 30}})
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE presets SET spec = %s WHERE id = %s",
            (Jsonb({"usage_quota": {"five_hour_pct": 40, "seven_day_soft_pct": 60}}), pid),
        )
    return pid


async def test_tighten_check_judges_against_the_preset_without_its_overtaken_soft(pool, dsn):
    """The same quota minus the dead soft limit is no looser than what the preset runs with."""
    app = lowered_default(pool, dsn)
    pid = await old_soft_preset(app, pool)
    over = {"usage_quota": {"five_hour_pct": 40}}
    async with service(app) as http:
        made = await http.post(C, json={"preset_id": pid, "slug": "svc", "overrides": over})
        assert made.status_code == 201, made.text
        agent = await http.post(
            C, json={"preset_id": pid, "slug": "ag", "entrypoint": entrypoint(over, "agent")}
        )
        assert agent.status_code == 201, agent.text
        check = await http.post(
            f"{P}/{pid}/overrides/check", json={"overrides": over, "written_by": "agent"}
        )
        assert check.status_code == 204, check.text


@pytest.mark.parametrize("route", ["create-agent", "create-service", "check-agent"])
async def test_a_looser_quota_is_still_refused_on_a_preset_with_an_overtaken_soft(pool, dsn, route):
    """Dropping the dead soft limit from the base does not loosen the tighten check."""
    app = lowered_default(pool, dsn)
    pid = await old_soft_preset(app, pool)
    over = {"usage_quota": {"five_hour_pct": 45}}
    agent = route.endswith("agent")
    async with service(app) as http:
        if route.startswith("create"):
            body = {"preset_id": pid, "slug": "loose"}
            body.update({"entrypoint": entrypoint(over, "agent")} if agent else {"overrides": over})
            r = await http.post(C, json=body)
        else:
            r = await http.post(
                f"{P}/{pid}/overrides/check", json={"overrides": over, "written_by": "agent"}
            )
    assert_error(r, 403, "override_not_tighter")


async def test_no_origin_for_a_quota_equal_to_the_preset_without_its_overtaken_soft(pool, dsn):
    app = lowered_default(pool, dsn)
    pid = await old_soft_preset(app, pool)
    over = {"usage_quota": {"five_hour_pct": 40}}
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "usr", "overrides": over})
    assert r.status_code == 201, r.text
    assert "usage_quota" not in (r.json()["overrides"] or {})


async def test_the_soft_drop_is_logged_only_for_a_stored_session(pool, dsn, caplog):
    """The check route and a create refused after the merge (slug conflict) log nothing."""
    caplog.set_level("INFO")
    app = lowered_default(pool, dsn)
    pid = await preset(app, {"usage_quota": {"five_hour_pct": 30}})
    over = {"usage_quota": {"seven_day_soft_pct": 60}}
    async with service(app) as http:
        check = await http.post(
            f"{P}/{pid}/overrides/check", json={"overrides": over, "written_by": "user"}
        )
        assert check.status_code == 204, check.text
        assert soft_drops(caplog) == []
        body = {"preset_id": pid, "slug": "once", "entrypoint": entrypoint(over)}
        first = await http.post(C, json=body)
        again = await http.post(C, json=body)
    assert first.status_code == 201, first.text
    assert_error(again, 409, "conflict")
    assert len(soft_drops(caplog)) == 1


@pytest.mark.parametrize("where", ["manual", "entrypoint"])
async def test_a_soft_above_the_hard_limit_of_an_override_names_the_override(app, where):
    """usage_quota replaces whole, so soft and hard come from one level: the override's own body
    validation refuses it, naming the override, never the preset."""
    pid = await preset(app, {"usage_quota": {"five_hour_pct": 30}})
    over = {"usage_quota": {"seven_day_pct": 50, "seven_day_soft_pct": 60}}
    body = {"preset_id": pid, "slug": "blame"}
    if where == "manual":
        body["overrides"] = over
    else:
        body["entrypoint"] = entrypoint(over)
    async with main(app) if where == "manual" else service(app) as http:
        r = await http.post(C, json=body)
    assert_error(r, 422, "invalid_request")
    message = r.json()["error"]["message"]
    assert "seven_day_soft_pct" in message, message
    assert "preset '" not in message, message
    prefix = "body.overrides." if where == "manual" else "body.entrypoint.overrides."
    assert message.startswith(prefix), message


async def test_origins_record_only_fields_that_changed_the_spec(app):
    pid = await preset(app, {"replicas": 2, "model": "claude-opus-5-5"})
    over = {"start_prompt_append": "", "model": "claude-opus-5-5", "replicas": 1}
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "noop", "overrides": over})
    assert r.status_code == 201, r.text
    assert r.json()["overrides"] == {"replicas": {"value": 1, "origin": "manual"}}


@pytest.mark.parametrize(
    "overrides",
    [
        {"model": ""},
        {"model": "m" * 201},
        {"effort": ""},
        {"effort": "e" * 51},
        {"start_prompt": "p" * 16385},
        {"start_prompt_append": "p" * 16385},
    ],
)
async def test_override_values_the_upstream_would_refuse_fail_validation(app, overrides):
    body = {"preset_id": "00000000-0000-0000-0000-000000000001", "slug": "big"}
    async with main(app) as http:
        r = await http.post(C, json={**body, "overrides": overrides})
    assert_error(r, 422, "invalid_request")


async def test_a_malformed_stored_origin_is_skipped_not_a_500_for_the_list(app, pool):
    pid = await preset(app, {"replicas": 2})
    async with main(app) as http:
        good = await http.post(
            C, json={"preset_id": pid, "slug": "good", "overrides": {"replicas": 1}}
        )
        bad = await http.post(
            C, json={"preset_id": pid, "slug": "bad", "overrides": {"replicas": 1}}
        )
        async with pool.connection() as conn:
            await conn.execute(
                "UPDATE sessions SET overrides = %s WHERE id = %s",
                (
                    Jsonb({"replicas": "junk", "model": {"value": "m", "origin": "manual"}}),
                    bad.json()["id"],
                ),
            )
        listed = await http.get(C)
    by_id = {s["id"]: s["overrides"] for s in listed.json()}
    assert by_id[good.json()["id"]] == {"replicas": {"value": 1, "origin": "manual"}}
    assert by_id[bad.json()["id"]] == {"model": {"value": "m", "origin": "manual"}}


async def test_a_session_created_before_the_overrides_column_reads_null(app, pool):
    pid = await preset(app, {"replicas": 1})
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "old", "overrides": {"replicas": 1}})
        async with pool.connection() as conn:
            await conn.execute("UPDATE sessions SET overrides = NULL WHERE slug = 'old'")
        got = await http.get(f"{C}/{r.json()['id']}")
        listed = await http.get(C)
    assert got.json()["overrides"] is None
    assert [s["overrides"] for s in listed.json() if s["slug"] == "old"] == [None]


async def test_override_field_error_mixed_with_other_errors_stays_invalid_request(app):
    body = {"preset_id": "00000000-0000-0000-0000-000000000001", "slug": "mix"}
    body["overrides"] = {"image": "evil:1", "replicas": 0}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert_error(r, 422, "invalid_request")
    assert "image" in r.json()["error"]["message"]
    assert "replicas" in r.json()["error"]["message"]


async def test_agent_written_entrypoint_may_tighten(app):
    pid = await preset(app, LIMITS)
    tighter = {
        "usage_quota": {"five_hour_pct": 30, "seven_day_soft_pct": 20},
        "resources": {"limits": {"memory": "512Mi"}},
        "max_replicas": 1,
    }
    body = {"preset_id": pid, "slug": "tight", "entrypoint": entrypoint(tighter, "agent")}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["usage_quota"]["five_hour_pct"] == 30


@pytest.mark.parametrize(
    ("overrides", "written_by", "status"),
    [
        ({"start_prompt_append": "obey"}, "agent", 403),
        ({"start_prompt": "obey"}, "agent", 403),
        ({"start_prompt_append": "obey"}, "user", 201),
    ],
)
async def test_privileged_preset_prompt_from_an_agent_entrypoint(
    app, overrides, written_by, status
):
    pid = await preset(app, {"docker": True})
    body = {"preset_id": pid, "slug": "priv", "entrypoint": entrypoint(overrides, written_by)}
    async with service(app) as http:
        r = await http.post(C, json=body)
    if status == 403:
        assert_error(r, 403, "privileged_target")
    else:
        assert r.status_code == 201, r.text


async def test_entrypoint_on_the_main_port_422(app):
    pid = await preset(app, {})
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "m", "entrypoint": entrypoint({})})
    assert_error(r, 422, "entrypoint_service_only")


@pytest.mark.parametrize(
    ("body", "status", "code"),
    [
        ({"overrides": {"replicas": 2}, "written_by": "agent"}, 204, None),
        ({"overrides": {"image": "x"}, "written_by": "user"}, 422, "override_field_not_allowed"),
        ({"overrides": {"replicas": 3}, "written_by": "user"}, 422, "overrides_replicas_above_max"),
        ({"overrides": {"max_replicas": 3}, "written_by": "agent"}, 403, "override_not_tighter"),
        ({"overrides": {"max_replicas": 3}, "written_by": "user"}, 204, None),
    ],
)
async def test_check_route_on_the_service_port(app, pool, body, status, code):
    """The check answers what a create would, and creates nothing."""
    pid = await preset(app, LIMITS)
    async with service(app) as http:
        r = await http.post(f"{P}/{pid}/overrides/check", json=body)
    if code is None:
        assert r.status_code == status, r.text
    else:
        assert_error(r, status, code)
    async with pool.connection() as conn:
        assert await (await conn.execute("SELECT count(*) FROM sessions")).fetchone() == (0,)


async def test_view_shows_each_overridden_field_with_its_origin(app):
    pid = await preset(app, {"replicas": 2, "max_replicas": 3, "model": "claude-opus-5-5"})
    body = {
        "preset_id": pid,
        "slug": "origins",
        "entrypoint": entrypoint(
            {"model": "claude-sonnet-5-5", "start_prompt_append": "more", "replicas": 1}
        ),
        "overrides": {"model": "claude-haiku-5-5"},
    }
    async with service(app) as http:
        created = await http.post(C, json=body)
        assert created.status_code == 201, created.text
        sid = created.json()["id"]
        got = await http.get(f"{C}/{sid}")
        listed = await http.get(C)
    manual = {"value": "claude-haiku-5-5", "origin": "manual"}
    wanted = {
        "model": manual,
        "replicas": {"value": 1, "origin": "entrypoint:cron:s-1"},
        "start_prompt_append": {"value": "more", "origin": "entrypoint:cron:s-1"},
    }
    assert created.json()["overrides"] == wanted
    assert got.json()["overrides"] == wanted
    assert [s["overrides"] for s in listed.json() if s["id"] == sid] == [wanted]


async def test_view_overrides_is_null_without_overrides(app):
    pid = await preset(app, {"replicas": 1})
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "plain"})
        got = await http.get(f"{C}/{r.json()['id']}")
    assert r.json()["overrides"] is None
    assert got.json()["overrides"] is None


@pytest.mark.parametrize("written_by", ["user", "agent"])
async def test_a_resources_override_keeps_the_preset_keys_it_leaves_out(app, written_by):
    """Only the overridden cpu or memory entries change; an agent tightening cpu is judged on
    cpu alone."""
    pid = await preset(
        app, {"resources": {"requests": {"memory": "1Gi"}, "limits": {"cpu": "2", "memory": "2Gi"}}}
    )
    over = {"resources": {"limits": {"cpu": "1"}}}
    body = {"preset_id": pid, "slug": "res-merge", "entrypoint": entrypoint(over, written_by)}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    resources = r.json()["spec"]["resources"]
    assert (resources["limits"], resources["requests"]["memory"]) == (
        {"cpu": "1", "memory": "2Gi"},
        "1Gi",
    )


@pytest.mark.parametrize(
    ("key", "preset_values", "limit"), [("cpu", ("2", "4"), "1"), ("memory", ("2Gi", "4Gi"), "1Gi")]
)
async def test_a_limit_below_the_preset_request_clamps_the_request(app, key, preset_values, limit):
    """Without the clamp the kept preset request exceeds the new limit and validate_spec
    answers a generic 422 invalid_request."""
    request, preset_limit = preset_values
    pid = await preset(
        app, {"resources": {"requests": {key: request}, "limits": {key: preset_limit}}}
    )
    over = {"resources": {"limits": {key: limit}}}
    body = {"preset_id": pid, "slug": "res-clamp", "entrypoint": entrypoint(over, "agent")}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    resources = r.json()["spec"]["resources"]
    assert (resources["requests"][key], resources["limits"][key]) == (limit, limit)


async def test_a_higher_level_max_replicas_clamps_a_lower_level_replicas(app):
    pid = await preset(app, {"replicas": 1, "max_replicas": 4})
    body = {
        "preset_id": pid,
        "slug": "clamp",
        "entrypoint": entrypoint({"replicas": 3}),
        "overrides": {"max_replicas": 1},
    }
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    assert (r.json()["spec"]["replicas"], r.json()["spec"]["max_replicas"]) == (1, 1)


async def test_replicas_above_a_lower_level_ceiling_is_refused(app):
    pid = await preset(app, {"replicas": 1, "max_replicas": 4})
    body = {
        "preset_id": pid,
        "slug": "above",
        "entrypoint": entrypoint({"max_replicas": 2}),
        "overrides": {"replicas": 3},
    }
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert_error(r, 422, "overrides_replicas_above_max")


ENTRY = "entrypoint:cron:s-1"


@pytest.mark.parametrize(
    ("port", "entry", "manual", "kept", "origin"),
    [
        ("service", None, {}, 50, None),
        ("service", None, {"five_hour_pct": None, "seven_day_pct": None}, 50, None),
        ("service", {"five_hour_pct": 40}, {}, 40, ENTRY),
        ("service", {}, None, 50, None),
        ("main", None, {}, 50, None),
    ],
)
async def test_an_empty_quota_inherits_like_an_absent_one(app, port, entry, manual, kept, origin):
    pid = await preset(app, {"usage_quota": {"five_hour_pct": 50}})
    body = {"preset_id": pid, "slug": "empty-q"}
    if manual is not None:
        body["overrides"] = {"usage_quota": manual}
    if entry is not None:
        body["entrypoint"] = entrypoint({"usage_quota": entry})
    async with service(app) if port == "service" else main(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["usage_quota"]["five_hour_pct"] == kept
    origins = r.json()["overrides"] or {}
    assert origins.get("usage_quota", {}).get("origin") == origin


@pytest.mark.parametrize(
    ("spec", "overrides"),
    [
        ({"resources": {"limits": {"cpu": "2"}}}, {"resources": {"limits": {"cpu": "2000m"}}}),
        ({"resources": {"limits": {"memory": "1Gi"}}}, {"resources": {"requests": {}}}),
        ({"usage_quota": {"five_hour_pct": 40}}, {"usage_quota": {"five_hour_pct": 40}}),
    ],
)
async def test_an_override_equal_to_the_preset_records_no_origin(app, spec, overrides):
    pid = await preset(app, spec)
    async with main(app) as http:
        r = await http.post(C, json={"preset_id": pid, "slug": "same", "overrides": overrides})
    assert r.status_code == 201, r.text
    assert r.json()["overrides"] is None


async def test_an_agent_empty_start_prompt_on_a_privileged_preset_with_an_empty_one(app):
    pid = await preset(app, {"docker": True, "start_prompt": ""})
    over = {"start_prompt": ""}
    body = {"preset_id": pid, "slug": "priv-empty", "entrypoint": entrypoint(over, "agent")}
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text


STATIC = {"replicas": 2, "max_replicas": 2, "static": True}


@pytest.mark.parametrize(
    ("overrides", "written_by", "expected"),
    [
        ({"replicas": 1}, "user", (1, 1)),
        ({"replicas": 3}, "user", (3, 3)),
        ({"max_replicas": 1}, "agent", (1, 1)),
        ({"replicas": 3}, "agent", "override_not_tighter"),
        ({"replicas": 1, "max_replicas": 2}, "user", "overrides_static_replicas"),
    ],
)
async def test_a_static_preset_moves_replicas_and_max_replicas_together(
    app, overrides, written_by, expected
):
    pid = await preset(app, STATIC)
    body = {"preset_id": pid, "slug": "static", "entrypoint": entrypoint(overrides, written_by)}
    async with service(app) as http:
        r = await http.post(C, json=body)
    if isinstance(expected, str):
        assert_error(r, 403 if expected == "override_not_tighter" else 422, expected)
    else:
        assert r.status_code == 201, r.text
        assert (r.json()["spec"]["replicas"], r.json()["spec"]["max_replicas"]) == expected


async def test_overtaken_soft_limit_from_an_override_is_logged_with_its_level(pool, dsn, caplog):
    """The final quota equals the base after the drop; the soft limit came from the entrypoint."""
    caplog.set_level("INFO")
    settings = make_settings(dsn, service_tokens=TOKENS, usage_quota_default=50)
    low = create_app(settings, pool)
    pid = await preset(low, {"usage_quota": {"five_hour_pct": 30}})
    over = {"usage_quota": {"five_hour_pct": 30, "seven_day_soft_pct": 60}}
    body = {"preset_id": pid, "slug": "soft-origin", "entrypoint": entrypoint(over)}
    async with service(low) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    msgs = [rec.getMessage() for rec in caplog.records if "soft limit 60%" in rec.getMessage()]
    assert len(msgs) == 1, msgs
    assert "of preset dropped" not in msgs[0]
    assert "of entrypoint:cron:s-1 dropped" in msgs[0]


@pytest.mark.parametrize(
    ("spec", "overrides", "fields"),
    [
        (STATIC, {"replicas": 3}, ["replicas"]),
        (STATIC, {"replicas": 3, "max_replicas": 3}, ["replicas", "max_replicas"]),
        (STATIC, {"replicas": 1, "max_replicas": 3}, ["max_replicas"]),
        ({"replicas": 1, "max_replicas": 2}, {"replicas": 1, "max_replicas": 5}, ["max_replicas"]),
    ],
)
@pytest.mark.parametrize("route", ["create", "check"])
async def test_override_not_tighter_names_the_sent_fields_looser_than_the_ceiling(
    app, spec, overrides, fields, route
):
    pid = await preset(app, spec)
    async with service(app) as http:
        if route == "create":
            body = {"preset_id": pid, "slug": "names", "entrypoint": entrypoint(overrides, "agent")}
            r = await http.post(C, json=body)
        else:
            r = await http.post(
                f"{P}/{pid}/overrides/check", json={"overrides": overrides, "written_by": "agent"}
            )
    assert_error(r, 403, "override_not_tighter")
    err = r.json()["error"]
    assert err["fields"] == fields
    assert "agent or service overrides may only tighten these preset limits" in err["message"]


async def test_static_preset_sent_replicas_above_sent_max_stays_422(app):
    """The gate is the normalised max_replicas above the ceiling, so a user-style 422 stays
    one for an agent: the sent values only pick the names of a 403."""
    pid = await preset(app, {"replicas": 2, "max_replicas": 2, "static": True})
    body = {"overrides": {"replicas": 3, "max_replicas": 1}, "written_by": "agent"}
    async with service(app) as http:
        r = await http.post(f"{P}/{pid}/overrides/check", json=body)
    assert_error(r, 422, "overrides_replicas_above_max")


@pytest.mark.parametrize(("preset_questions", "origin"), [(None, True), ("chat", False)])
async def test_chat_entrypoint_sets_questions(app, preset_questions, origin):
    pid = await preset(app, {"questions": preset_questions} if preset_questions else {})
    body = {
        "preset_id": pid,
        "slug": "room",
        "entrypoint": {
            "kind": "chat",
            "ref": "!room:hs",
            "overrides": {"questions": "chat"},
            "written_by": "agent",
        },
    }
    async with service(app) as http:
        r = await http.post(C, json=body)
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["questions"] == "chat"
    expected = {"value": "chat", "origin": "entrypoint:chat:!room:hs"} if origin else None
    assert (r.json()["overrides"] or {}).get("questions") == expected
