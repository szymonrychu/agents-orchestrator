"""The usage sweep (S-101): weekly soft and hard limits move sessions between ok, soft and hard
with one notice per transition, and a hard close is armed from the agent's delivery ACK."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from factories import insert_agent, insert_session, set_agent_status

from agents_orchestrator.api import autoclose
from agents_orchestrator.api.app import create_app
from agents_orchestrator.api.usage_gate import UsageWindow
from agents_orchestrator.db import sessions, usage_limits
from agents_orchestrator.settings import Settings

SOFT_SPEC = {"usage_quota": {"seven_day_soft_pct": 80}}
RESETS = datetime(2030, 1, 6, 12, 0, tzinfo=UTC)
PERCENT = {"ok": 10.0, "soft": 85.0, "hard": 100.0}
NOTICE = {"soft": ("usage_soft", "idle"), "hard": ("usage_hard", "interrupt")}
NOTICE["ok"] = ("usage_lifted", "idle")
RANK = {"ok": 0, "soft": 1, "hard": 2}


def weekly(percent: float, resets_at: datetime = RESETS) -> dict[str, UsageWindow]:
    return {"seven_day": UsageWindow(percent, resets_at, False)}


class FakeUsage:
    def __init__(self, windows=None) -> None:
        self.windows = windows

    async def current(self):
        return self.windows


def settings(dsn: str = "postgresql://unused/db", **kw) -> Settings:
    return Settings(database_url=dsn, agent_image="img:1", **kw)


async def _pass(pool, usage, cfg=None, transport=None) -> None:
    await autoclose.sweep_once(
        pool,
        cfg or settings(),
        usage,
        taskboard_transport=transport,
    )


async def _row(pool, session_id) -> dict:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM sessions WHERE id = %s", (session_id,))
        cols = [d.name for d in cur.description]
        return dict(zip(cols, await cur.fetchone(), strict=True))


async def _notices(pool, session_id) -> list[tuple]:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT notice, lane, text FROM messages"
            " WHERE session_id = %s AND notice IS NOT NULL ORDER BY id",
            (session_id,),
        )
        return await cur.fetchall()


async def _sql(pool, query: str, params: tuple = ()) -> None:
    async with pool.connection() as conn:
        await conn.execute(query, params)


async def _hard_session(pool, spec=None) -> dict:
    s = await insert_session(pool, spec=spec or {})
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))
    return s


@pytest.mark.parametrize(
    "path", [["soft", "hard", "ok"], ["hard", "ok"], ["hard", "soft", "ok"]], ids="-".join
)
async def test_transitions_notify_once(pool, path):
    s = await insert_session(pool, spec=SOFT_SPEC)
    usage = FakeUsage()
    expected: list[tuple[str, str]] = []
    resets, previous = RESETS, "ok"
    for state in path:
        if RANK[state] < RANK[previous]:  # usage only falls when the weekly window resets
            resets += timedelta(days=7)
        previous = state
        usage.windows = weekly(PERCENT[state], resets)
        for _ in range(3):
            await _pass(pool, usage)
        expected.append(NOTICE[state])
        row = await _row(pool, s["id"])
        assert row["usage_state"] == state and row["desired"] == "active"
        assert (row["close_kind"] == "usage") == (state == "hard")
        notices = await _notices(pool, s["id"])
        assert [(n, lane) for n, lane, _ in notices] == expected
        assert all(text.isascii() for _, _, text in notices)


@pytest.mark.parametrize(
    "windows",
    [None, {}, {"five_hour": UsageWindow(100.0, RESETS, False)}],
    ids=["none", "empty", "five-hour-only"],
)
async def test_no_windows_changes_nothing(pool, windows):
    soft = await insert_session(pool, spec=SOFT_SPEC)
    hard = await insert_session(pool, spec={"usage_quota": {"seven_day_pct": 85}})
    await _pass(pool, FakeUsage(weekly(PERCENT["soft"])))
    before = [await _notices(pool, s["id"]) for s in (soft, hard)]
    await _pass(pool, FakeUsage(windows))
    assert (await _row(pool, soft["id"]))["usage_state"] == "soft"
    assert (await _row(pool, hard["id"]))["usage_state"] == "hard"
    assert [await _notices(pool, s["id"]) for s in (soft, hard)] == before


@pytest.mark.parametrize(
    "windows",
    [weekly(95.0), {**weekly(10.0), "five_hour": UsageWindow(100.0, RESETS, False)}],
    ids=["soft-unset", "five-hour-hard"],
)
async def test_stays_ok(pool, windows):
    s = await insert_session(pool, spec={})
    await _pass(pool, FakeUsage(windows))
    assert (await _row(pool, s["id"]))["usage_state"] == "ok"
    assert await _notices(pool, s["id"]) == []


@pytest.mark.parametrize(
    ("pending", "expected"),
    [("inactivity", "usage"), ("autoclose", "usage"), ("self", "self")],
)
async def test_hard_replaces_pending_ask(pool, pending, expected):
    s = await insert_session(pool, spec={})
    await _sql(
        pool,
        "UPDATE sessions SET close_requested_at = now(), close_kind = %s, close_reason = 'r',"
        " close_deadline_at = CASE WHEN %s <> 'self' THEN now() + interval '1 hour' END"
        " WHERE id = %s",
        (pending, pending, s["id"]),
    )
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))
    row = await _row(pool, s["id"])
    assert row["close_kind"] == expected and row["close_deadline_at"] is None


async def _armed(pool, session_id):
    async with pool.connection() as conn:
        await usage_limits.arm_deadlines(conn, 300, 600)
        cur = await conn.execute(
            "SELECT s.close_deadline_at, m.delivered_at, now() FROM sessions s"
            " JOIN messages m ON m.session_id = s.id AND m.notice = 'usage_hard'"
            " WHERE s.id = %s",
            (session_id,),
        )
        return await cur.fetchone()


@pytest.mark.parametrize(
    ("status", "delivered", "asked_ago", "expected"),
    [
        ("queued", False, 300, None),
        ("queued", True, 300, None),  # re-queued: a stale delivered_at is not an ACK
        ("sent", False, 300, None),  # typed into a running turn, not yet at the model
        ("sent", True, 300, "ack"),
        ("failed", False, 10, "now"),
        ("cancelled", False, 10, "now"),
        ("sent", False, 601, "now"),
    ],
)
async def test_deadline_counts_from_ack(pool, status, delivered, asked_ago, expected):
    s = await _hard_session(pool)
    await _sql(
        pool,
        "UPDATE messages SET status = %s,"
        " delivered_at = CASE WHEN %s THEN now() - interval '20 seconds' END"
        " WHERE session_id = %s AND notice = 'usage_hard'",
        (status, delivered, s["id"]),
    )
    await _sql(
        pool,
        "UPDATE sessions SET close_requested_at = now() - make_interval(secs => %s) WHERE id = %s",
        (asked_ago, s["id"]),
    )
    deadline, delivered_at, now = await _armed(pool, s["id"])
    if expected is None:
        assert deadline is None
    elif expected == "ack":
        assert deadline == delivered_at + timedelta(seconds=300)
    else:
        assert deadline is not None and deadline <= now


async def test_failed_notice_stops_in_one_pass(pool):
    s = await _hard_session(pool)
    await _sql(
        pool,
        "UPDATE messages SET status = 'failed' WHERE session_id = %s AND notice = 'usage_hard'",
        (s["id"],),
    )
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))
    assert (await _row(pool, s["id"]))["desired"] == "deleting"


@pytest.mark.parametrize(
    ("busy", "deadline", "desired"),
    [(True, "-1 second", "deleting"), (True, "1 minute", "active"), (False, None, "active")],
)
async def test_usage_close_is_forceful(pool, busy, deadline, desired):
    s = await insert_session(pool, spec={})
    a = await insert_agent(pool, s["id"], ready=True)
    if busy:
        await set_agent_status(pool, a["id"], state="busy", current_turn_id="t1")
    else:
        await set_agent_status(pool, a["id"], state="idle")
    await _sql(
        pool,
        "UPDATE sessions SET created_at = now() - interval '1 hour',"
        " close_requested_at = now() - interval '1 hour', close_kind = 'usage',"
        " close_reason = 'usage_hard', close_deadline_at = now() + %s::interval WHERE id = %s",
        (deadline, s["id"]),
    )
    await _sql(
        pool,
        "UPDATE agent_status SET free_since = now() - interval '1 hour' WHERE agent_id = %s",
        (a["id"],),
    )
    async with pool.connection() as conn:
        await sessions.discard_idle(conn, 30)
    assert (await _row(pool, s["id"]))["desired"] == desired


async def test_lift_cancels_usage_close(pool):
    s = await _hard_session(pool)
    past = datetime.now(UTC) - timedelta(minutes=1)
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"], resets_at=past)))
    row = await _row(pool, s["id"])
    assert row["usage_state"] == "ok" and row["desired"] == "active"
    assert row["close_requested_at"] is None and row["close_kind"] is None
    assert row["close_deadline_at"] is None
    assert [n for n, _, _ in await _notices(pool, s["id"])] == ["usage_hard", "usage_lifted"]


async def test_keep_session_refused_at_hard_limit(pool):
    s = await _hard_session(pool)
    async with pool.connection() as conn:
        with pytest.raises(sessions.UsageHardLimit):
            await sessions.cancel_close(conn, s["id"])
    assert (await _row(pool, s["id"]))["close_kind"] == "usage"


async def test_self_close_answers_usage_ask(pool):
    s = await _hard_session(pool)
    async with pool.connection() as conn:
        outcome = await sessions.request_close(conn, s["id"], "handoff written")
    assert not outcome.already
    assert outcome.session.close_kind == "self" and outcome.session.close_deadline_at is None


def _taskboard(codes: list[int]):
    seen: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content))
        return httpx.Response(codes.pop(0) if codes else 201, json={})

    return seen, httpx.MockTransport(handler)


def _tb_settings() -> Settings:
    return settings(
        taskboard_url="http://taskboard",
        taskboard_token="CANARY-tb-0002",
        credential_notice_project="agents",
    )


async def test_taskboard_notice_once_per_window(pool):
    for _ in range(2):
        await insert_session(pool, spec=SOFT_SPEC)
    seen, tr = _taskboard([])
    usage = FakeUsage(weekly(PERCENT["soft"]))
    for _ in range(2):
        await _pass(pool, usage, _tb_settings(), tr)
    usage.windows = weekly(PERCENT["hard"])
    await _pass(pool, usage, _tb_settings(), tr)
    keys = [body["client_key"] for body in seen]
    assert keys == ["usage-soft-20300106T120000Z", "usage-hard-20300106T120000Z"]
    assert all(body["project"] == "agents" for body in seen)


async def test_taskboard_notice_retried_with_same_key(pool):
    await insert_session(pool, spec=SOFT_SPEC)
    seen, tr = _taskboard([503])
    usage = FakeUsage(weekly(PERCENT["soft"]))
    for _ in range(3):
        await _pass(pool, usage, _tb_settings(), tr)
    assert [body["client_key"] for body in seen] == ["usage-soft-20300106T120000Z"] * 2


async def test_sweeper_reads_usage_in_api_lifespan(dsn, pool, monkeypatch):
    monkeypatch.setattr(autoclose, "AUTOCLOSE_POLL_SECONDS", 0.1)
    s = await insert_session(pool, spec={})
    body = {"windows": {"seven_day": {"percent": 100, "resets_at": RESETS.isoformat()}}}
    body["windows"]["seven_day"]["stale"] = False
    tr = httpx.MockTransport(lambda request: httpx.Response(200, json=body))
    cfg = settings(dsn, usage_url="http://usage", usage_token="CANARY-usage-0001")
    app = create_app(cfg, usage_transport=tr)
    async with app.router.lifespan_context(app):
        for _ in range(50):
            if (await _row(pool, s["id"]))["usage_state"] == "hard":
                break
            await asyncio.sleep(0.1)
    assert (await _row(pool, s["id"]))["usage_state"] == "hard"


async def _ack_hard(pool, session_id, ago: int) -> None:
    await _sql(
        pool,
        "UPDATE messages SET status = 'sent', delivered_at = now() - make_interval(secs => %s)"
        " WHERE session_id = %s AND notice = 'usage_hard'",
        (ago, session_id),
    )


async def _clear_close(pool, session_id) -> None:
    await _sql(pool, f"UPDATE sessions SET {sessions.CLEAR_CLOSE} WHERE id = %s", (session_id,))


@pytest.mark.parametrize(
    ("notice", "desired"),
    [("acked-20s-ago", "active"), ("unacked-601s-ago", "deleting"), ("unacked", "active")],
)
async def test_hard_close_reasserted_once_cleared(pool, notice, desired):
    s = await _hard_session(pool)
    await _clear_close(pool, s["id"])
    if notice == "acked-20s-ago":
        await _ack_hard(pool, s["id"], 20)
    elif notice == "unacked-601s-ago":
        await _sql(
            pool,
            "UPDATE messages SET created_at = now() - interval '601 seconds'"
            " WHERE session_id = %s AND notice = 'usage_hard'",
            (s["id"],),
        )
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))
    row = await _row(pool, s["id"])
    assert row["usage_state"] == "hard" and row["desired"] == desired
    assert row["close_kind"] == "usage"
    assert [n for n, _, _ in await _notices(pool, s["id"])] == ["usage_hard"]


async def test_reask_past_ack_deadline_arms_from_now(pool):
    s = await _hard_session(pool)
    await _ack_hard(pool, s["id"], 400)
    await _clear_close(pool, s["id"])
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))
    row = await _row(pool, s["id"])
    assert row["desired"] == "active" and row["close_kind"] == "usage"
    left = row["close_deadline_at"] - datetime.now(UTC)
    assert timedelta(seconds=290) < left <= timedelta(seconds=300)


@pytest.mark.parametrize(("hard_pct", "state"), [(95, "hard"), (97, "ok")], ids=["stale", "raised"])
async def test_stale_reading_never_moves_down(pool, hard_pct, state):
    s = await insert_session(pool, spec={"usage_quota": {"seven_day_pct": 95}})
    fresh = FakeUsage(weekly(96.0))
    await _pass(pool, fresh)
    await _ack_hard(pool, s["id"], 20)
    await _pass(pool, fresh)
    armed = (await _row(pool, s["id"]))["close_deadline_at"]
    assert armed is not None
    await _sql(
        pool,
        "UPDATE sessions SET spec = jsonb_set(spec, '{usage_quota,seven_day_pct}', %s::jsonb)"
        " WHERE id = %s",
        (str(hard_pct), s["id"]),
    )
    for _ in range(2):
        await _pass(pool, FakeUsage(weekly(94.0)))
    row = await _row(pool, s["id"])
    assert row["usage_state"] == state
    notices = [n for n, _, _ in await _notices(pool, s["id"])]
    if state == "hard":
        assert row["close_deadline_at"] == armed and notices == ["usage_hard"]
    else:
        assert row["close_kind"] is None and notices == ["usage_hard", "usage_lifted"]


async def test_future_ack_arms_from_now(pool):
    s = await _hard_session(pool)
    await _ack_hard(pool, s["id"], -3600)  # a pod clock an hour fast
    deadline, _, now = await _armed(pool, s["id"])
    assert deadline <= now + timedelta(seconds=300)


async def test_move_committed_before_taskboard_post(pool):
    s = await insert_session(pool, spec=SOFT_SPEC)
    seen_state: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen_state.append((await _row(pool, s["id"]))["usage_state"])
        return httpx.Response(201, json={})

    await _pass(
        pool,
        FakeUsage(weekly(PERCENT["soft"])),
        _tb_settings(),
        transport=httpx.MockTransport(handler),
    )
    assert seen_state == ["soft"]


async def test_taskboard_key_one_per_window_minute(pool):
    seen, tr = _taskboard([])
    for jitter in (3, 41):
        await insert_session(pool, spec=SOFT_SPEC)
        usage = FakeUsage(weekly(PERCENT["soft"], RESETS + timedelta(seconds=jitter)))
        await _pass(pool, usage, _tb_settings(), tr)
    assert [body["client_key"] for body in seen] == ["usage-soft-20300106T120000Z"]


async def test_expired_window_notice_not_posted(pool):
    seen, tr = _taskboard([])
    past = datetime.now(UTC) - timedelta(minutes=1)
    await _sql(pool, "INSERT INTO usage_notices (level, window_at) VALUES ('hard', %s)", (past,))
    await _pass(pool, FakeUsage(weekly(PERCENT["ok"])), _tb_settings(), tr)
    assert seen == [] and await _notice_rows(pool) == [("hard", "expired")]


async def test_one_notice_row_when_window_straddles_a_minute(pool):
    for resets in (RESETS + timedelta(seconds=-2), RESETS + timedelta(seconds=2)):
        await insert_session(pool, spec=SOFT_SPEC)
        await _pass(pool, FakeUsage(weekly(PERCENT["soft"], resets)))
    assert await _notice_rows(pool) == [("soft", "pending")]


async def test_notice_row_kept_until_the_real_reset_minute_ends(pool):
    now = datetime.now(UTC)
    early = now - timedelta(seconds=30)  # window_at is the minute of a reset up to 59 s ahead
    late = now - timedelta(seconds=90)
    await _sql(pool, "INSERT INTO usage_notices (level, window_at) VALUES ('soft', %s)", (early,))
    await _sql(pool, "INSERT INTO usage_notices (level, window_at) VALUES ('hard', %s)", (late,))
    async with pool.connection() as conn:
        pending = await usage_limits.pending_notices(conn)
    assert pending == [("soft", early)]
    assert await _notice_rows(pool) == [("hard", "expired"), ("soft", "pending")]


@pytest.mark.parametrize("superleader", [False, True], ids=["leader", "superleader"])
async def test_soft_notice_asks_self_close_for_leader_and_superleader(pool, superleader):
    s = await insert_session(pool, spec={**SOFT_SPEC, "session_messaging": superleader})
    await _pass(pool, FakeUsage(weekly(PERCENT["soft"])))
    [(notice, _, text)] = await _notices(pool, s["id"])
    assert notice == "usage_soft"
    assert "orchestrator_self_close" in text


async def test_high_water_reading_kept_across_limit_change(pool):
    s = await insert_session(pool, spec=SOFT_SPEC)
    for percent in (85.0, 96.0):
        await _pass(pool, FakeUsage(weekly(percent)))
    await _sql(
        pool,
        "UPDATE sessions SET spec = jsonb_set(spec, '{usage_quota,seven_day_soft_pct}', '90')"
        " WHERE id = %s",
        (s["id"],),
    )
    for _ in range(2):
        await _pass(pool, FakeUsage(weekly(86.0)))  # another replica's stale cache
    assert (await _row(pool, s["id"]))["usage_state"] == "soft"
    assert [n for n, _, _ in await _notices(pool, s["id"])] == ["usage_soft"]


async def test_past_window_reading_not_rewritten(pool):
    s = await insert_session(pool, spec=SOFT_SPEC)
    past = datetime.now(UTC) - timedelta(hours=1)
    for _ in range(2):
        await _pass(pool, FakeUsage(weekly(PERCENT["ok"], past)))
    row = await _row(pool, s["id"])
    assert row["usage_percent"] is None and row["usage_resets_at"] is None


async def _notice_rows(pool) -> list[tuple]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT level, status FROM usage_notices ORDER BY level")
        return await cur.fetchall()


@pytest.mark.parametrize("level", ["soft", "hard"])
async def test_owner_notice_survives_restart(pool, level):
    await insert_session(pool, spec=SOFT_SPEC)
    usage = FakeUsage(weekly(PERCENT[level]))
    seen, down = _taskboard([503] * 5)
    await _pass(pool, usage, _tb_settings(), down)
    assert seen and await _notice_rows(pool) == [(level, "pending")]  # failed post stays pending
    seen, up = _taskboard([])  # the process restarts: nothing is held in memory
    await _pass(pool, usage, _tb_settings(), up)
    assert [body["client_key"] for body in seen] == [f"usage-{level}-20300106T120000Z"]
    assert await _notice_rows(pool) == [(level, "sent")]


async def test_hard_notice_posted_after_hard_sessions_discarded(pool):
    s = await insert_session(pool, spec=SOFT_SPEC)
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])))  # no taskboard: the row stays pending
    await _sql(pool, "UPDATE sessions SET desired = 'deleting' WHERE id = %s", (s["id"],))
    seen, tr = _taskboard([])
    await _pass(pool, FakeUsage(weekly(PERCENT["hard"])), _tb_settings(), tr)
    assert [body["client_key"] for body in seen] == ["usage-hard-20300106T120000Z"]


async def test_two_sessions_crossing_in_one_window_make_one_row(pool):
    for _ in range(2):
        await insert_session(pool, spec=SOFT_SPEC)
    await _pass(pool, FakeUsage(weekly(PERCENT["soft"])))
    assert await _notice_rows(pool) == [("soft", "pending")]


async def test_usage_fetched_before_taking_a_connection(pool):
    await insert_session(pool, spec=SOFT_SPEC)
    in_use: list[int] = []

    class Probe(FakeUsage):
        async def current(self):
            stats = pool.get_stats()
            in_use.append(stats["pool_size"] - stats["pool_available"])
            return await super().current()

    await _pass(pool, Probe(weekly(PERCENT["soft"])))
    assert in_use == [0]
