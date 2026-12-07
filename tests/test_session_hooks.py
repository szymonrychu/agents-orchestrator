"""Session event hooks (S-215), the table and its firing: time hooks claimed by a guarded update,
usage hooks edge-triggered, session_stopped and taskboard event hooks fanned out, each delivered
as a `hook` notice into the owning session."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from factories import attach_preset, insert_session
from psycopg.rows import dict_row

from agents_orchestrator.api.usage_gate import UsageWindow
from agents_orchestrator.db import hooks, sessions


async def _hook(pool, session_id, **fields) -> hooks.Hook:
    fields.setdefault("kind", "at")
    fields.setdefault("prompt", "wake up")
    if fields["kind"] == "at":
        fields.setdefault("next_fire_at", datetime.now(UTC) + timedelta(hours=1))
    async with pool.connection() as conn:
        return await hooks.create(conn, session_id, hooks.NewHook(**fields))


async def _due(pool, hook_id: int, ago: timedelta = timedelta(seconds=5)) -> datetime:
    """Move a time hook's next fire into the past; returns the new value."""
    async with pool.connection() as conn:
        cur = await conn.execute(
            "UPDATE session_hooks SET next_fire_at = now() - %s WHERE id = %s"
            " RETURNING next_fire_at",
            (ago, hook_id),
        )
        return (await cur.fetchone())[0]


async def _rows(pool, sql: str, params: tuple = ()) -> list[dict]:
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(sql, params)
        return list(await cur.fetchall())


async def _notices(pool, session_id) -> list[str]:
    rows = await _rows(
        pool,
        "SELECT text, lane FROM messages WHERE session_id = %s AND notice = 'hook' ORDER BY id",
        (session_id,),
    )
    assert all(r["lane"] == "regular" for r in rows)
    return [r["text"] for r in rows]


async def _hook_row(pool, hook_id: int) -> dict | None:
    rows = await _rows(pool, "SELECT * FROM session_hooks WHERE id = %s", (hook_id,))
    return rows[0] if rows else None


async def _fire_due(pool) -> int:
    async with pool.connection() as conn:
        return await hooks.fire_due(conn)


def _window(percent: float, *, stale: bool = False) -> UsageWindow:
    return UsageWindow(
        percent=percent, resets_at=datetime.now(UTC) + timedelta(days=2), stale=stale
    )


async def _fire_usage(pool, **windows: UsageWindow) -> int:
    async with pool.connection() as conn:
        return await hooks.fire_usage(conn, windows)


async def test_at_hook_fires_once_then_is_deleted(pool):
    s = await insert_session(pool)
    h = await _hook(pool, s["id"], prompt="check the deploy")
    assert await _fire_due(pool) == 0
    await _due(pool, h.id)
    assert await _fire_due(pool) == 1
    assert await _fire_due(pool) == 0
    (text,) = await _notices(pool, s["id"])
    assert text.startswith(f"Hook H-{h.id} fired (at: ")
    assert text.endswith("): check the deploy")
    assert await _hook_row(pool, h.id) is None


async def test_every_hook_skips_missed_periods_without_bursting(pool):
    s = await insert_session(pool)
    h = await _hook(
        pool, s["id"], kind="every", interval_seconds=60, next_fire_at=datetime.now(UTC)
    )
    seen = await _due(pool, h.id, timedelta(seconds=150))
    assert await _fire_due(pool) == 1
    row = await _hook_row(pool, h.id)
    # 150 s late on a 60 s interval: the next fire is the first period after now, not a backlog
    assert row["next_fire_at"] == seen + timedelta(seconds=180)
    assert row["fire_count"] == 1 and row["remaining_count"] is None
    assert len(await _notices(pool, s["id"])) == 1


async def test_every_hook_with_count_is_deleted_after_the_last_fire(pool):
    s = await insert_session(pool)
    h = await _hook(
        pool,
        s["id"],
        kind="every",
        interval_seconds=60,
        next_fire_at=datetime.now(UTC),
        remaining_count=2,
    )
    await _due(pool, h.id)
    assert await _fire_due(pool) == 1
    assert (await _hook_row(pool, h.id))["remaining_count"] == 1
    await _due(pool, h.id)
    assert await _fire_due(pool) == 1
    assert await _hook_row(pool, h.id) is None
    assert len(await _notices(pool, s["id"])) == 2


@pytest.mark.parametrize("kind", ["at", "every"])
async def test_guarded_claim_does_not_double_fire(pool, kind):
    """Two replicas read the same due row; the second claim, guarded on the value it read, finds
    the row already advanced or deleted and fires nothing."""
    s = await insert_session(pool)
    extra = {"interval_seconds": 60, "next_fire_at": datetime.now(UTC)} if kind == "every" else {}
    h = await _hook(pool, s["id"], kind=kind, **extra)
    seen = await _due(pool, h.id)
    async with pool.connection() as conn:
        assert await hooks.claim_time(conn, h.id, seen) is True
        assert await hooks.claim_time(conn, h.id, seen) is False
    assert len(await _notices(pool, s["id"])) == 1


async def test_time_hook_of_a_closing_session_does_not_fire(pool):
    s = await insert_session(pool, desired="deleting")
    h = await _hook(pool, s["id"])
    await _due(pool, h.id)
    assert await _fire_due(pool) == 0
    assert await _notices(pool, s["id"]) == []


async def test_usage_hook_is_edge_triggered_and_rearms_below_the_threshold(pool):
    s = await insert_session(pool)
    h = await _hook(pool, s["id"], kind="usage", metric="seven_day", threshold_pct=95)
    assert await _fire_usage(pool, seven_day=_window(90)) == 0
    assert await _fire_usage(pool, seven_day=_window(96.4)) == 1
    assert await _fire_usage(pool, seven_day=_window(99)) == 0  # still above: no repeat
    assert (await _hook_row(pool, h.id))["armed"] is False
    assert await _fire_usage(pool, seven_day=_window(40)) == 0  # dropped: re-armed
    assert (await _hook_row(pool, h.id))["armed"] is True
    assert await _fire_usage(pool, seven_day=_window(95)) == 1
    texts = await _notices(pool, s["id"])
    assert len(texts) == 2
    assert texts[0] == f"Hook H-{h.id} fired (usage: seven_day at 96%, threshold 95%): wake up"


@pytest.mark.parametrize(
    "windows",
    [{"five_hour": _window(99)}, {"seven_day": _window(99, stale=True)}, {}],
    ids=["other-metric", "stale", "unknown"],
)
async def test_usage_hook_ignores_other_metrics_and_unknown_readings(pool, windows):
    s = await insert_session(pool)
    await _hook(pool, s["id"], kind="usage", metric="seven_day", threshold_pct=50)
    assert await _fire_usage(pool, **windows) == 0


async def test_once_usage_hook_is_deleted_after_firing(pool):
    s = await insert_session(pool)
    h = await _hook(pool, s["id"], kind="usage", metric="five_hour", threshold_pct=80, once=True)
    assert await _fire_usage(pool, five_hour=_window(81)) == 1
    assert await _hook_row(pool, h.id) is None


async def test_session_stopped_fires_once_into_the_watching_session(pool):
    watcher = await insert_session(pool)
    target = await insert_session(pool, slug="target-1")
    h = await _hook(pool, watcher["id"], kind="session_stopped", target_session_id=target["id"])
    async with pool.connection() as conn:
        assert await hooks.fire_session_stopped(conn, target["id"], "target-1") == 1
        assert await hooks.fire_session_stopped(conn, target["id"], "target-1") == 0
    assert await _notices(pool, watcher["id"]) == [
        f"Hook H-{h.id} fired (session_stopped: target-1): wake up"
    ]


async def test_hooks_cascade_with_their_session_and_their_target(pool):
    owner = await insert_session(pool)
    target = await insert_session(pool)
    own = await _hook(pool, owner["id"])
    watch = await _hook(pool, owner["id"], kind="session_stopped", target_session_id=target["id"])
    async with pool.connection() as conn:
        await conn.execute("DELETE FROM sessions WHERE id = %s", (target["id"],))
    assert await _hook_row(pool, watch.id) is None
    assert await _hook_row(pool, own.id) is not None
    async with pool.connection() as conn:
        await sessions.purge(conn, owner["id"])
    assert await _hook_row(pool, own.id) is None


async def test_purge_keeps_fresh_start_hooks_without_an_owner(pool):
    owner = await insert_session(pool, slug="fresh-owner", project="default")
    preset = await attach_preset(pool, owner["id"])
    plain = await _hook(pool, owner["id"])
    fresh = await _hook(pool, owner["id"], fresh_start=True)
    async with pool.connection() as conn:
        await sessions.purge(conn, owner["id"])
    assert await _hook_row(pool, plain.id) is None
    row = await _hook_row(pool, fresh.id)
    assert row["session_id"] is None
    assert (row["owner_preset_id"], row["owner_project"], row["owner_slug"]) == (
        preset,
        "default",
        "fresh-owner",
    )


async def test_create_caps_hooks_per_session(pool):
    s = await insert_session(pool)
    for _ in range(hooks.MAX_PER_SESSION):
        await _hook(pool, s["id"])
    with pytest.raises(hooks.TooManyHooks):
        await _hook(pool, s["id"])


async def test_list_and_delete_touch_only_own_hooks(pool):
    mine = await insert_session(pool)
    theirs = await insert_session(pool)
    h = await _hook(pool, mine["id"])
    other = await _hook(pool, theirs["id"])
    async with pool.connection() as conn:
        assert [x.id for x in await hooks.list_own(conn, mine["id"])] == [h.id]
        assert await hooks.delete_own(conn, mine["id"], other.id) is False
        assert await hooks.delete_own(conn, mine["id"], h.id) is True
        assert await hooks.list_own(conn, mine["id"]) == []
    assert await _hook_row(pool, other.id) is not None


@pytest.mark.parametrize("recipient_desired", ["active", "deleting"])
async def test_deliver_to_fires_into_the_recipient_only_while_it_is_active(pool, recipient_desired):
    owner = await insert_session(pool, slug="owner")
    recipient = await insert_session(pool, slug="recipient")
    h = await _hook(pool, owner["id"], deliver_to_session_id=recipient["id"], prompt="go")
    await _due(pool, h.id)
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET desired = %s WHERE id = %s", (recipient_desired, recipient["id"])
        )
    assert await _fire_due(pool) == (1 if recipient_desired == "active" else 0)
    assert await _notices(pool, owner["id"]) == []
    got = await _notices(pool, recipient["id"])
    if recipient_desired == "active":
        assert len(got) == 1
        assert got[0].startswith(f"Hook H-{h.id} fired (at: ")
        assert got[0].endswith(") from owner: go")
    else:
        assert got == []
        assert await _hook_row(pool, h.id) is not None
