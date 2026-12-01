"""The weekly soft limit: validated below the hard quota, refused at start and scale-up (409
`usage_soft_quota`), and shown with each session's `usage_state` on the admin usage view."""

from __future__ import annotations

import psycopg
import pytest
from factories import insert_session
from fastapi.exceptions import RequestValidationError
from test_agent_scale import replicas_of
from test_agent_session_messaging import alone
from test_api_agent import client_for as agent_client
from test_api_agent import headers
from test_api_agent import make_settings as agent_settings
from test_api_sessions import assert_error, client_for, make_settings
from test_api_usage_gate import (
    Upstream,
    close_usage_sources,  # noqa: F401
    gated,
    make_preset,
    session_count,
    windows,
)
from test_session_spec_service import _patch, _seed

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.errors import ApiError

C = "/api/v1/sessions"
P = "/api/v1/presets"
USAGE = f"{ADMIN_PREFIX}/usage"

# columns: soft, hard, ORCH_USAGE_QUOTA_DEFAULT, accepted
SOFT_VS_HARD = [
    (90, 90, 100, False),
    (95, None, 90, False),
    (80, 90, 100, True),
    (80, None, 100, True),
]


def quota(soft, hard) -> dict:
    return {"seven_day_soft_pct": soft, **({"seven_day_pct": hard} if hard else {})}


@pytest.mark.parametrize(("soft", "hard", "default", "ok"), SOFT_VS_HARD)
async def test_soft_must_be_below_hard_on_preset_create(pool, dsn, soft, hard, default, ok):
    app = gated(make_settings(dsn, usage_quota_default=default), pool, Upstream())
    async with client_for(app) as http:
        r = await http.post(P, json={"name": "p", "spec": {"usage_quota": quota(soft, hard)}})
    assert r.status_code == (201 if ok else 422), r.text
    if not ok:
        assert "seven_day_soft_pct" in r.text


@pytest.mark.parametrize(("soft", "hard", "default", "ok"), SOFT_VS_HARD)
async def test_soft_must_be_below_hard_on_session_patch(pool, dsn, soft, hard, default, ok):
    settings = agent_settings(dsn).model_copy(update={"usage_quota_default": default})
    me = await alone(pool, "soft-patch", superleader=True)
    await _seed(pool, settings, me, {})
    patch = {"usage_quota": quota(soft, hard)}
    if ok:
        await _patch(pool, settings, me, me, patch)
    else:
        if hard:
            # soft >= an explicit hard fails the body model (the route's 422 validation error)
            with pytest.raises(RequestValidationError) as caught:
                await _patch(pool, settings, me, me, patch)
            assert "seven_day_soft_pct" in str(caught.value)
        else:
            # soft >= the default hard fails validate_spec: 422 invalid_request
            with pytest.raises(ApiError) as caught:
                await _patch(pool, settings, me, me, patch)
            assert (caught.value.status, caught.value.code) == (422, "invalid_request")


async def test_create_from_preset_ignores_soft_overtaken_by_lowered_default(pool, dsn, caplog):
    caplog.set_level("INFO")
    async with client_for(gated(make_settings(dsn), pool, Upstream())) as http:
        preset = await make_preset(http, "old-soft", {"usage_quota": {"seven_day_soft_pct": 95}})
    lowered = gated(make_settings(dsn, usage_quota_default=90), pool, Upstream())
    async with client_for(lowered) as http:
        r = await http.post(C, json={"preset_id": preset["id"], "slug": "kept"})
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["usage_quota"]["seven_day_soft_pct"] is None
    assert any(
        "old-soft" in m and "95" in m and "90" in m
        for m in (rec.getMessage() for rec in caplog.records if rec.levelname == "INFO")
    )


async def test_create_from_preset_drop_keeps_five_hour_limit(pool, dsn):
    quota = {"five_hour_pct": 50, "seven_day_soft_pct": 95}
    async with client_for(gated(make_settings(dsn), pool, Upstream())) as http:
        preset = await make_preset(http, "five", {"usage_quota": quota})
    lowered = gated(make_settings(dsn, usage_quota_default=90), pool, Upstream())
    async with client_for(lowered) as http:
        r = await http.post(C, json={"preset_id": preset["id"], "slug": "kept-five"})
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["usage_quota"]["five_hour_pct"] == 50
    assert r.json()["spec"]["usage_quota"]["seven_day_soft_pct"] is None


async def test_create_refused_at_soft(pool, dsn):
    app = gated(make_settings(dsn), pool, Upstream(windows(seven_day=85.0)))
    async with client_for(app) as http:
        preset = await make_preset(http, "soft", {"usage_quota": {"seven_day_soft_pct": 80}})
        before = await session_count(pool)
        r = await http.post(C, json={"preset_id": preset["id"], "slug": "over"})
    assert_error(r, 409, "usage_soft_quota")
    assert r.json()["error"]["usage"]["limit"] == 80
    assert await session_count(pool) == before


async def test_scale_up_refused_at_soft(pool, dsn):
    spec = {"replicas": 1, "max_replicas": 3, "usage_quota": {"seven_day_soft_pct": 80}}
    c = await insert_session(pool, spec=spec)
    app = gated(make_settings(dsn), pool, Upstream(windows(seven_day=85.0)))
    async with client_for(app) as http:
        r = await http.post(f"{C}/{c['id']}/scale", json={"replicas": 2})
    assert_error(r, 409, "usage_soft_quota")
    assert await replicas_of(pool, c["id"]) == 1


async def test_admin_usage_lists_session_states(pool, dsn):
    boss = await alone(pool, "u-boss", superleader=True)
    async with pool.connection() as conn:
        await conn.execute("INSERT INTO projects (slug, name) VALUES ('other', 'Other')")
    soft = await alone(pool, "u-soft", project="other")
    await insert_session(pool, slug="u-gone", desired="deleting")
    async with pool.connection() as conn:
        await conn.execute("UPDATE sessions SET usage_state = 'soft' WHERE id = %s", (soft.id,))
        await conn.execute(
            'UPDATE sessions SET spec = spec || \'{"usage_quota": {"seven_day_soft_pct": 70,'
            ' "seven_day_pct": 95}}\' WHERE id = %s',
            (soft.id,),
        )
    app = gated(agent_settings(dsn), pool, Upstream(windows(seven_day=10)))
    async with agent_client(app, boss.leader_ip) as http:
        r = await http.get(USAGE, headers=headers(boss.id))
    assert r.status_code == 200, r.text
    by_slug = {s["slug"]: s for s in r.json()["sessions"]}
    assert by_slug["u-soft"] == {
        "id": str(soft.id),
        "slug": "u-soft",
        "preset": None,
        "seven_day_soft_pct": 70,
        "seven_day_hard_pct": 95,
        "usage_state": "soft",
    }
    assert by_slug["u-boss"]["seven_day_soft_pct"] is None
    assert by_slug["u-boss"]["seven_day_hard_pct"] == 100
    assert by_slug["u-boss"]["usage_state"] == "ok"
    assert by_slug["u-gone"]["usage_state"] == "ok"  # in its close grace: still counted


@pytest.mark.parametrize(
    ("error", "kept"),
    [(psycopg.OperationalError, True), (psycopg.ProgrammingError, False)],
    ids=["operational", "programming"],
)
async def test_admin_usage_session_read_failure_keeps_windows(pool, dsn, monkeypatch, error, kept):
    async def broken(*_):
        raise error("db gone")

    monkeypatch.setattr("agents_orchestrator.api.admin._usage_session_views", broken)
    boss = await alone(pool, "u-boss", superleader=True)
    app = gated(agent_settings(dsn), pool, Upstream(windows(seven_day=10)))
    async with agent_client(app, boss.leader_ip) as http:
        if not kept:  # a bug (not an unreachable database) is not swallowed
            with pytest.raises(error):
                await http.get(USAGE, headers=headers(boss.id))
            return
        r = await http.get(USAGE, headers=headers(boss.id))
    assert r.status_code == 200, r.text
    assert r.json()["sessions"] == []
    assert r.json()["seven_day"]["utilization_pct"] == 10.0


async def test_admin_usage_leader_sees_only_its_projects(pool, dsn):
    async with pool.connection() as conn:
        await conn.execute("INSERT INTO projects (slug, name) VALUES ('other', 'Other')")
    mine = await alone(pool, "u-mine", project="default")
    await alone(pool, "u-theirs", project="other")
    app = gated(agent_settings(dsn), pool, Upstream(windows(seven_day=10)))
    async with agent_client(app, mine.leader_ip) as http:
        r = await http.get(USAGE, headers=headers(mine.id))
    assert r.status_code == 200, r.text
    assert [s["slug"] for s in r.json()["sessions"]] == ["u-mine"]


def test_unchanged_soft_below_lowered_default_is_exempt() -> None:
    """A stored soft limit the lowered ORCH_USAGE_QUOTA_DEFAULT has overtaken does not break
    an unrelated edit; changing it, or adding it, is still validated."""
    from agents_orchestrator.settings import Settings
    from agents_orchestrator.spec import SessionSpec, SpecInvalid, UsageQuota, validate_spec

    lowered = Settings(database_url="postgresql://u:p@h/db", usage_quota_default=80)
    stored = SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=90))
    validate_spec(
        SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=90)), lowered, stored=stored
    )
    for new in (
        SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=85)),
        SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=90)),
    ):
        for old in (
            None,
            SessionSpec(),
            SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=70)),
            SessionSpec(usage_quota=UsageQuota(seven_day_soft_pct=90, seven_day_pct=95)),
        ):
            with pytest.raises(SpecInvalid):
                validate_spec(new, lowered, stored=old)


async def test_soft_drop_is_not_logged_when_the_usage_gate_refuses(pool, dsn, caplog):
    caplog.set_level("INFO")
    async with client_for(gated(make_settings(dsn), pool, Upstream())) as http:
        preset = await make_preset(http, "gated-soft", {"usage_quota": {"seven_day_soft_pct": 95}})
    lowered = gated(make_settings(dsn, usage_quota_default=90), pool, Upstream(windows(95.0)))
    async with client_for(lowered) as http:
        r = await http.post(C, json={"preset_id": preset["id"], "slug": "gated"})
    assert_error(r, 409, "usage_quota")
    assert not [rec for rec in caplog.records if "soft limit" in rec.getMessage()]
