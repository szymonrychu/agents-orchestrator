"""Session event hook routes (S-215): POST/GET/DELETE /agent/v1/hooks for the caller's own
session, POST /internal/v1/hook-events for the taskboard on the service port, the sweep step and
the session_stopped fan-out at both close sites."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from factories import attach_preset, insert_agent, insert_session, two_project_fixture
from psycopg.rows import dict_row
from test_api_agent import AGENT_PORT, KEY, headers
from test_api_sessions import assert_error
from test_usage_sweep import FakeUsage, weekly

from agents_orchestrator.api import autoclose, service_auth
from agents_orchestrator.api import sessions as sessions_api
from agents_orchestrator.api.app import create_app
from agents_orchestrator.db import hooks
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.settings import Settings

SERVICE_TOKEN = "CANARY-taskboard-service-token"
SERVICE_PORT = 8002
MAIN_PEER = ("10.1.2.3", 5555)
EVENTS = "/internal/v1/hook-events"


def _settings(dsn: str) -> Settings:
    digest = hashlib.sha256(SERVICE_TOKEN.encode()).hexdigest()
    return Settings(
        database_url=dsn,
        allowed_cidrs="10.1.2.0/24",
        agent_image="img:1",
        master_key=KEY,
        agent_port=AGENT_PORT,
        service_port=SERVICE_PORT,
        service_tokens=f"agents-taskboard:{digest}",
    )


def _soon(**delta: float) -> str:
    return (datetime.now(UTC) + timedelta(**delta)).isoformat()


class Api:
    def __init__(self, pool, dsn: str) -> None:
        self.pool = pool
        self.app = create_app(_settings(dsn), pool)

    def _agent(self, seat) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app, client=(seat.ip, 4321)),
            base_url=f"http://orch:{AGENT_PORT}",
            headers=headers(seat.id),
        )

    async def create(self, seat, **body) -> httpx.Response:
        body.setdefault("prompt", "wake up")
        async with self._agent(seat) as http:
            return await http.post("/agent/v1/hooks", json=body)

    async def list(self, seat) -> httpx.Response:
        async with self._agent(seat) as http:
            return await http.get("/agent/v1/hooks")

    async def delete(self, seat, hook_id: str) -> httpx.Response:
        async with self._agent(seat) as http:
            return await http.delete(f"/agent/v1/hooks/{hook_id}")

    async def event(self, body: dict, *, port: int = SERVICE_PORT) -> httpx.Response:
        service = port == SERVICE_PORT
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(
                app=self.app, client=("203.0.113.9", 4444) if service else MAIN_PEER
            ),
            base_url=f"http://orch:{port}",
            headers={"Authorization": f"Bearer {SERVICE_TOKEN}"} if service else {},
        ) as http:
            return await http.post(EVENTS, json=body)

    async def notices(self, session_id) -> list[str]:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT text FROM messages WHERE session_id = %s AND notice = 'hook' ORDER BY id",
                (session_id,),
            )
            return [r["text"] for r in await cur.fetchall()]


@pytest.fixture
async def seats(pool):
    return await two_project_fixture(pool)


@pytest.fixture
def api(pool, dsn):
    return Api(pool, dsn)


async def test_create_returns_the_hook_with_its_h_id(api, seats):
    at = _soon(hours=2)
    r = await api.create(seats["A2"], kind="at", at=at, prompt="check CI")
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["id"].startswith("H-") and body["kind"] == "at"
    assert body["prompt"] == "check CI" and body["once"] is True
    assert datetime.fromisoformat(body["next_fire_at"]) == datetime.fromisoformat(at)


@pytest.mark.parametrize(
    "body",
    [
        {"kind": "at", "at": _soon(hours=1), "prompt": ""},
        {"kind": "at", "at": _soon(hours=1), "prompt": "x" * 2001},
        {"kind": "at", "at": _soon(hours=-1)},
        {"kind": "at", "at": _soon(days=400)},
        {"kind": "at"},
        {"kind": "at", "at": _soon(hours=1), "interval_seconds": 60},
        {"kind": "every", "interval_seconds": 59},
        {"kind": "every", "interval_seconds": 60, "start_at": _soon(hours=-1)},
        {"kind": "every", "interval_seconds": 60, "count": 0},
        {"kind": "usage", "threshold_pct": 90},
        {"kind": "usage", "metric": "seven_day", "threshold_pct": 0},
        {"kind": "usage", "metric": "seven_day", "threshold_pct": 101},
        {"kind": "usage", "metric": "monthly", "threshold_pct": 50},
        {"kind": "session_stopped"},
        {"kind": "spec_updated", "spec": "S-1", "project": "a"},
        {"kind": "decision_answered", "task": "T-1", "project": "a"},
        {"kind": "webhook"},
        {"kind": "spec_created", "extra": 1},
    ],
    ids=[
        "empty-prompt", "long-prompt", "past-at", "far-at", "no-at", "foreign-field",
        "short-interval", "past-start", "zero-count", "no-metric", "pct-0", "pct-101",
        "bad-metric", "no-session", "spec-and-project", "task-and-project", "bad-kind",
        "unknown-field",
    ],
)  # fmt: skip
async def test_create_validation_is_422(api, seats, body):
    r = await api.create(seats["A2"], **body)
    assert r.status_code == 422, r.text


@pytest.mark.parametrize(
    "body",
    [
        {"kind": "every", "interval_seconds": 3600, "start_at": _soon(days=30), "count": 3},
        {"kind": "usage", "metric": "seven_day", "threshold_pct": 98},
        {"kind": "session_stopped", "session": "two-a1"},
        {"kind": "spec_created"},
        {"kind": "spec_updated", "spec": "S-9", "by_user": False, "once": True},
        {"kind": "decision_answered", "task": "T-4"},
        {"kind": "decision_answered", "project": "a"},
    ],
    ids=["every", "usage", "stopped", "spec-created", "spec-updated", "decision", "decision-p"],
)
async def test_create_each_kind(api, seats, body):
    r = await api.create(seats["A2"], **body)
    assert r.status_code == 201, r.text


async def test_spec_created_defaults_to_the_home_project(api, seats):
    r = await api.create(seats["A2"], kind="spec_created")
    assert r.json()["project"] == "a"


async def test_every_without_start_fires_first_after_one_interval(api, seats):
    before = datetime.now(UTC)
    r = await api.create(seats["A2"], kind="every", interval_seconds=600)
    first = datetime.fromisoformat(r.json()["next_fire_at"])
    assert before + timedelta(seconds=600) <= first <= datetime.now(UTC) + timedelta(seconds=600)


async def test_project_outside_the_caller_scope_is_403(api, seats):
    r = await api.create(seats["A2"], kind="spec_created", project="b")
    assert_error(r, 403, "project_scope")


async def test_superleader_may_hook_any_project(api, seats):
    r = await api.create(seats["S"], kind="spec_created", project="b")
    assert r.status_code == 201, r.text


@pytest.mark.parametrize(
    "slug", ["two-b1", "missing", "two-a2"], ids=["invisible", "unknown", "own"]
)
async def test_session_stopped_needs_a_visible_peer_404(api, seats, slug):
    r = await api.create(seats["A2"], kind="session_stopped", session=slug)
    assert_error(r, 404, "not_found")


async def test_cap_of_hooks_per_session_is_409(api, seats):
    for _ in range(20):
        assert (await api.create(seats["A2"], kind="spec_created")).status_code == 201
    r = await api.create(seats["A2"], kind="spec_created")
    assert_error(r, 409, "too_many_hooks")


async def test_list_and_delete_own_only(api, seats):
    hook_id = (await api.create(seats["A2"], kind="spec_created")).json()["id"]
    assert (await api.list(seats["B1"])).json() == {"hooks": []}
    assert [h["id"] for h in (await api.list(seats["A2"])).json()["hooks"]] == [hook_id]
    assert_error(await api.delete(seats["B1"], hook_id), 404, "not_found")
    assert_error(await api.delete(seats["A2"], "H-x"), 404, "not_found")
    assert (await api.delete(seats["A2"], hook_id)).status_code == 204
    assert (await api.list(seats["A2"])).json() == {"hooks": []}


async def test_hook_routes_need_agent_credentials(api, seats):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.app, client=(seats["A2"].ip, 4321)),
        base_url=f"http://orch:{AGENT_PORT}",
    ) as http:
        assert_error(await http.get("/agent/v1/hooks"), 401, "unauthorized")


def _ev(kind: str = "spec_updated", **over) -> dict:
    return {"kind": kind, "project": "a", "actor_kind": "user", **over}


def _ans(**over) -> dict:
    return _ev("decision_answered", task="T-1", **over)


def _tu(detail: str = "status", **over) -> dict:
    return _ev("task_updated", task="T-1", detail=detail, **over)


async def test_event_fires_matching_hooks_into_their_sessions(api, seats):
    h = (await api.create(seats["A2"], kind="spec_updated", spec="S-7")).json()["id"]
    r = await api.event(_ev(spec="S-7", detail="answered questions"))
    assert r.status_code == 200, r.text
    assert r.json() == {"fired": 1}
    assert await api.notices(seats["A2"].id) == [
        f"Hook {h} fired (spec_updated: S-7, project a, by user, answered questions): wake up"
    ]


@pytest.mark.parametrize(
    "hook,event,fired",
    [
        ({"kind": "spec_updated", "spec": "S-7"}, _ev(spec="S-7", actor_kind="agent"), 0),
        (
            {"kind": "spec_updated", "spec": "S-7", "by_user": False},
            _ev(spec="S-7", actor_kind="agent"),
            1,
        ),
        ({"kind": "spec_updated"}, _ev(spec="S-8"), 1),
        ({"kind": "spec_updated", "spec": "S-7"}, _ev(spec="S-8"), 0),
        ({"kind": "spec_created"}, _ev("spec_created", spec="S-9"), 1),
        ({"kind": "spec_created"}, _ev("spec_updated", spec="S-9"), 0),
        ({"kind": "decision_answered", "task": "T-3"}, _ev("decision_answered", task="T-3"), 1),
        ({"kind": "decision_answered", "task": "T-3"}, _ev("decision_answered", task="T-4"), 0),
        ({"kind": "decision_answered"}, _ev("decision_answered", task="T-4"), 1),
        ({"kind": "spec_updated", "spec": "S-7"}, _ev(spec="S-7", project="b"), 0),
        ({"kind": "spec_updated", "spec": "S-7"}, _ans(spec="S-7"), 1),
        ({"kind": "spec_updated", "spec": "S-7"}, _ans(spec="S-8"), 0),
        ({"kind": "spec_updated", "spec": "S-7"}, _ans(), 0),
        ({"kind": "spec_updated"}, _ans(spec="S-8"), 1),
        (
            {"kind": "spec_updated", "spec": "S-7"},
            _ans(spec="S-7", actor_kind="agent"),
            0,
        ),
        (
            {"kind": "spec_updated", "spec": "S-7", "by_user": False},
            _ans(spec="S-7", actor_kind="agent"),
            1,
        ),
        ({"kind": "decision_answered", "task": "T-1"}, _ans(spec="S-7"), 1),
        ({"kind": "task_updated", "task": "T-1"}, _tu("status"), 1),
        ({"kind": "task_updated", "task": "T-1"}, _tu("assignee"), 1),
        ({"kind": "task_updated", "task": "T-1"}, _tu("comment"), 1),
        ({"kind": "task_updated", "task": "T-1"}, _tu("fields"), 0),
        ({"kind": "task_updated", "task": "T-2"}, _tu("status"), 0),
        ({"kind": "task_updated"}, _tu("status"), 1),
        ({"kind": "task_updated"}, _tu("status", project="b"), 0),
    ],
    ids=[
        "by-user-skips-agent", "any-actor", "project-match", "other-spec", "created",
        "kind-mismatch", "task-match", "other-task", "decision-project", "outside-owner-scope",
        "answer-fires-spec-hook", "answer-other-spec", "answer-without-spec", "answer-project-hook",
        "answer-by-user-skips-agent", "answer-any-actor", "answer-still-fires-decision-hook",
        "task-status", "task-assignee", "task-comment", "task-fields-skipped", "task-other-key",
        "task-project", "task-outside-owner-scope",
    ],
)  # fmt: skip
async def test_event_matching(api, seats, hook, event, fired):
    assert (await api.create(seats["A2"], **hook)).status_code == 201
    assert (await api.event(event)).json() == {"fired": fired}


async def _second_superleader(pool, name: str = "boss2") -> dict:
    row = await insert_session(pool, slug=name, spec={"replicas": 1, "session_messaging": True})
    await insert_agent(pool, row["id"], ordinal=0, ready=True)
    return row


async def _all_texts(pool, session_id) -> list[str]:
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT text FROM messages WHERE session_id = %s ORDER BY id", (session_id,)
        )
        return [r["text"] for r in await cur.fetchall()]


@pytest.mark.parametrize(
    "event,text",
    [
        (_ev("spec_created", spec="S-9"), "spec_created a S-9 by user"),
        (_ev(spec="S-9", detail="status approved"), "spec_updated a S-9 status approved by user"),
        (_ans(spec="S-9"), "decision_answered a S-9 by user"),
        (_tu("fields"), "task_updated a T-1 fields by user"),
    ],
    ids=["spec-created", "spec-status", "decision-answered", "task-fields"],
)
async def test_event_notifies_every_live_superleader(api, seats, pool, event, text):
    boss2 = await _second_superleader(pool)
    assert (await api.event(event)).status_code == 200
    assert await _all_texts(pool, seats["S"].id) == [text]
    assert await _all_texts(pool, boss2["id"]) == [text]
    assert await _all_texts(pool, seats["A2"].id) == []


async def test_event_skips_superleader_notice_for_other_spec_updates(api, seats, pool):
    assert (await api.event(_ev(spec="S-9", detail="document"))).status_code == 200
    assert await _all_texts(pool, seats["S"].id) == []


async def test_event_does_not_notify_the_actor_session(api, seats, pool):
    boss2 = await _second_superleader(pool)
    r = await api.event(_tu("status", actor_session=str(seats["S"].id)))
    assert r.status_code == 200, r.text
    assert await _all_texts(pool, seats["S"].id) == []
    assert await _all_texts(pool, boss2["id"]) == ["task_updated a T-1 status by user"]


async def test_superleader_spec_hook_fires_for_any_project(api, seats):
    assert (await api.create(seats["S"], kind="spec_updated", spec="S-7")).status_code == 201
    assert (await api.event(_ev(spec="S-7", project="b"))).json() == {"fired": 1}


async def test_once_event_hook_fires_once(api, seats):
    await api.create(seats["A2"], kind="spec_created", once=True)
    assert (await api.event(_ev("spec_created"))).json() == {"fired": 1}
    assert (await api.event(_ev("spec_created"))).json() == {"fired": 0}
    assert (await api.list(seats["A2"])).json() == {"hooks": []}


async def test_event_route_is_service_port_only(api, seats):
    await api.create(seats["A2"], kind="spec_created")
    assert_error(await api.event(_ev("spec_created"), port=8000), 404, "not_found")
    assert await api.notices(seats["A2"].id) == []


def test_event_route_is_on_the_service_route_list():
    assert service_auth.route_allowed("POST", EVENTS)
    assert not service_auth.route_allowed("GET", EVENTS)


async def test_event_body_is_strict(api):
    r = await api.event({"kind": "session_stopped", "project": "a", "actor_kind": "user"})
    assert r.status_code == 422, r.text


async def test_discard_route_fires_session_stopped(api, seats):
    h = (await api.create(seats["A2"], kind="session_stopped", session="two-a1")).json()["id"]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.app, client=MAIN_PEER), base_url="http://orch"
    ) as http:
        r = await http.delete(f"/api/v1/sessions/{seats['A1'].id}")
    assert r.status_code == 202, r.text
    assert await api.notices(seats["A2"].id) == [
        f"Hook {h} fired (session_stopped: two-a1): wake up"
    ]


async def test_self_close_sweep_fires_session_stopped(api, seats, pool):
    h = (await api.create(seats["A2"], kind="session_stopped", session="two-a1")).json()["id"]
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET close_kind = 'self', close_reason = 'done',"
            " close_requested_at = now() - interval '1 hour' WHERE id = %s",
            (seats["A1"].id,),
        )
        assert await sessions_repo.discard_idle(conn, 30) == [seats["A1"].id]
    assert await api.notices(seats["A2"].id) == [
        f"Hook {h} fired (session_stopped: two-a1): wake up"
    ]


async def test_sweep_fires_due_time_and_usage_hooks(api, seats, pool, dsn):
    usage = (
        await api.create(seats["A2"], kind="usage", metric="seven_day", threshold_pct=90)
    ).json()["id"]
    at = (await api.create(seats["A2"], kind="at", at=_soon(hours=1))).json()["id"]
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE session_hooks SET next_fire_at = now() - interval '1 second' WHERE id = %s",
            (int(at.removeprefix("H-")),),
        )
    await autoclose.sweep_once(pool, _settings(dsn), FakeUsage(weekly(97.0)))
    texts = await api.notices(seats["A2"].id)
    assert sorted(t.split(" fired")[0] for t in texts) == sorted([f"Hook {usage}", f"Hook {at}"])


@pytest.mark.parametrize("hook_id", ["H-²", "H-٣", "H-1234567890123456789", "H-", "H--1", "²"])
async def test_delete_malformed_hook_id_is_404(api, seats, hook_id):
    assert_error(await api.delete(seats["A2"], hook_id), 404, "not_found")


async def test_deliver_to_is_superleader_only_403(api, seats):
    r = await api.create(seats["A2"], kind="at", at=_soon(hours=1), deliver_to="two-a1")
    assert_error(r, 403, "deliver_to_forbidden")


@pytest.mark.parametrize(
    "slug", ["missing", "two-s", "deleting"], ids=["unknown", "own", "closing"]
)
async def test_deliver_to_needs_an_active_peer_404(api, seats, pool, slug):
    if slug == "deleting":
        async with pool.connection() as conn:
            await conn.execute("UPDATE sessions SET desired = 'deleting' WHERE slug = 'two-b1'")
        slug = "two-b1"
    r = await api.create(seats["S"], kind="at", at=_soon(hours=1), deliver_to=slug)
    assert_error(r, 404, "not_found")


async def test_deliver_to_hook_is_listed_with_the_recipient(api, seats):
    r = await api.create(seats["S"], kind="at", at=_soon(hours=1), deliver_to="two-b1")
    assert r.status_code == 201, r.text
    assert r.json()["deliver_to"] == "two-b1"
    assert (await api.list(seats["S"])).json()["hooks"][0]["deliver_to"] == "two-b1"
    assert (await api.create(seats["S"], kind="spec_created")).json()["deliver_to"] is None


async def test_superleader_hook_on_one_session_stopping_reaches_another(api, seats):
    h = (
        await api.create(seats["S"], kind="session_stopped", session="two-a1", deliver_to="two-b1")
    ).json()["id"]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.app, client=MAIN_PEER), base_url="http://orch"
    ) as http:
        assert (await http.delete(f"/api/v1/sessions/{seats['A1'].id}")).status_code == 202
    assert await api.notices(seats["B1"].id) == [
        f"Hook {h} fired (session_stopped: two-a1) from two-s: wake up"
    ]
    assert await api.notices(seats["S"].id) == []


async def test_deliver_to_hook_dies_with_the_recipient(api, seats, pool):
    await api.create(seats["S"], kind="at", at=_soon(hours=1), deliver_to="two-b1")
    async with pool.connection() as conn:
        await conn.execute("DELETE FROM sessions WHERE id = %s", (seats["B1"].id,))
    assert (await api.list(seats["S"])).json() == {"hooks": []}


async def _fresh_every_hook(api, pool, seats) -> tuple[int, object]:
    """A due fresh_start `every` hook of A2 (given a preset), then A2 purged: (hook id, preset)."""
    preset = await attach_preset(pool, seats["A2"].id)
    r = await api.create(
        seats["A2"], kind="every", interval_seconds=60, fresh_start=True, prompt="resume"
    )
    assert r.status_code == 201, r.text
    assert r.json()["fresh_start"] is True
    hook_id = int(r.json()["id"].removeprefix("H-"))
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE session_hooks SET next_fire_at = now() - interval '1 second' WHERE id = %s",
            (hook_id,),
        )
        await sessions_repo.purge(conn, seats["A2"].id)
    return hook_id, preset


async def _woken(pool) -> list[dict]:
    """The sessions fresh_start hooks of A2 (`two-a2`) started."""
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM sessions WHERE slug LIKE 'two-a2-w%'")
        return list(await cur.fetchall())


async def _hook_owner(pool, hook_id: int):
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT session_id FROM session_hooks WHERE id = %s", (hook_id,))
        return (await cur.fetchone())[0]


async def test_fresh_start_hook_of_a_purged_owner_starts_a_session_with_the_prompt(
    api, seats, pool, dsn
):
    hook_id, preset = await _fresh_every_hook(api, pool, seats)
    await autoclose.sweep_once(pool, _settings(dsn), None, start=sessions_api.hook_starter(api.app))
    (woken,) = await _woken(pool)
    assert woken["slug"] == f"two-a2-w{hook_id}"
    assert (woken["preset_id"], woken["project"], woken["desired"]) == (preset, "a", "active")
    assert await api.notices(woken["id"]) == [f"Hook H-{hook_id} fired (every: every 60s): resume"]
    assert await _hook_owner(pool, hook_id) == woken["id"]


async def test_concurrent_fires_of_a_fresh_start_hook_start_one_session(api, seats, pool):
    hook_id, _ = await _fresh_every_hook(api, pool, seats)
    start = sessions_api.hook_starter(api.app)

    async def fire() -> int:
        async with pool.connection() as conn:
            return await hooks.fire_due(conn, start)

    assert sorted(await asyncio.gather(fire(), fire())) == [0, 1]
    (woken,) = await _woken(pool)
    assert len(await api.notices(woken["id"])) == 1
    assert await _hook_owner(pool, hook_id) == woken["id"]


async def test_fresh_start_event_hook_of_a_closing_owner_starts_a_session(api, seats, pool):
    await attach_preset(pool, seats["A2"].id)
    r = await api.create(seats["A2"], kind="spec_created", fresh_start=True, prompt="triage")
    hook_id = int(r.json()["id"].removeprefix("H-"))
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET desired = 'deleting' WHERE id = %s", (seats["A2"].id,)
        )
    r = await api.event(
        {"kind": "spec_created", "project": "a", "spec": "S-9", "actor_kind": "user"}
    )
    assert r.json() == {"fired": 1}, r.text
    (woken,) = await _woken(pool)
    assert await api.notices(woken["id"]) == [
        f"Hook H-{hook_id} fired (spec_created: S-9, project a, by user): triage"
    ]
    assert await api.notices(seats["A2"].id) == []


async def test_fresh_start_refusals_are_422(api, seats, pool):
    await attach_preset(pool, seats["A2"].id)
    r = await api.create(seats["A2"], kind="session_stopped", session="two-a2", fresh_start=True)
    assert_error(r, 422, "invalid_request")
    r = await api.create(seats["B1"], kind="at", at=_soon(hours=1), fresh_start=True)
    assert_error(r, 422, "invalid_request")


async def test_fresh_start_with_deliver_to_is_422(api, seats, pool):
    await attach_preset(pool, seats["S"].id)
    r = await api.create(
        seats["S"], kind="at", at=_soon(hours=1), fresh_start=True, deliver_to="two-b1"
    )
    assert_error(r, 422, "fresh_start_deliver_to")


async def test_failing_starter_does_not_stop_another_due_hook(api, seats, pool):
    await _fresh_every_hook(api, pool, seats)
    at = (await api.create(seats["B1"], kind="at", at=_soon(hours=1))).json()["id"]
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE session_hooks SET next_fire_at = now() - interval '1 second' WHERE id = %s",
            (int(at.removeprefix("H-")),),
        )

    async def boom(owner):
        raise RuntimeError("starter exploded")

    async with pool.connection() as conn:
        assert await hooks.fire_due(conn, boom) == 1
    assert len(await api.notices(seats["B1"].id)) == 1
    assert await _woken(pool) == []


async def test_fresh_start_usage_hook_of_a_purged_owner_starts_a_session(api, seats, pool):
    await attach_preset(pool, seats["A2"].id)
    r = await api.create(
        seats["A2"],
        kind="usage",
        metric="seven_day",
        threshold_pct=90,
        fresh_start=True,
        prompt="resume",
    )
    assert r.status_code == 201, r.text
    hook_id = int(r.json()["id"].removeprefix("H-"))
    async with pool.connection() as conn:
        await sessions_repo.purge(conn, seats["A2"].id)
        assert await hooks.fire_usage(conn, weekly(97.0), sessions_api.hook_starter(api.app)) == 1
    (woken,) = await _woken(pool)
    assert len(await api.notices(woken["id"])) == 1
    assert await _hook_owner(pool, hook_id) == woken["id"]


async def test_fresh_start_session_stopped_hook_of_a_purged_owner_starts_a_session(
    api, seats, pool
):
    await attach_preset(pool, seats["A2"].id)
    r = await api.create(
        seats["A2"], kind="session_stopped", session="two-a1", fresh_start=True, prompt="resume"
    )
    assert r.status_code == 201, r.text
    async with pool.connection() as conn:
        await sessions_repo.purge(conn, seats["A2"].id)
        start = sessions_api.hook_starter(api.app)
        assert await hooks.fire_session_stopped(conn, seats["A1"].id, "two-a1", start) == 1
    (woken,) = await _woken(pool)
    assert await api.notices(woken["id"]) == [
        f"Hook {r.json()['id']} fired (session_stopped: two-a1): resume"
    ]
