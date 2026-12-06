"""The stuck-row watchdog (`handoff.watchdog`, spec 5.11): an open handoff row without progress
is reported once to the log and to the user's taskboard, and nothing is cleared, moved or closed;
and the chat_activity pruning that runs with it."""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from factories import insert_agent, insert_session, set_agent_status
from fakes.fake_taskboard import FakeTaskboard
from psycopg.types.json import Jsonb
from test_handoff_pass import KEY

from agents_orchestrator import handoff_texts
from agents_orchestrator import handover_transcript as ht
from agents_orchestrator.db import chat_activity, handoffs, leadership, queue
from agents_orchestrator.dispatcher import handoff, hive
from agents_orchestrator.settings import Settings
from agents_orchestrator.wrapper.models import Inflight

TB_TOKEN = "tb-test-token"
STUCK = 1800
OLD = timedelta(seconds=STUCK + 60)
FRESH = timedelta(seconds=60)


@pytest.fixture
def tb() -> FakeTaskboard:
    return FakeTaskboard(token=TB_TOKEN)


@pytest.fixture
def settings(dsn) -> Settings:
    return Settings(
        database_url=dsn, master_key=KEY, taskboard_url="http://taskboard", taskboard_token=TB_TOKEN
    )


async def _open(pool, phase="submitted", *, progress=OLD, discuss=None):
    session = await insert_session(pool)
    agent = await insert_agent(pool, session["id"])
    now = datetime.now(UTC)
    async with pool.connection() as conn:
        row = await handoffs.insert(conn, session["id"], agent["id"], "pressure", phase)
        await conn.execute(
            "UPDATE agent_handoffs SET progress_at = %s, discuss_since = %s WHERE id = %s",
            (now - progress, None if discuss is None else now - discuss, row.id),
        )
    return session, agent, row


async def _run(pool, settings, tb, fetch=None) -> list[str]:
    async with pool.connection() as conn:
        return await handoff.watchdog(
            conn, settings, transport=httpx.MockTransport(tb.handler), fetch=fetch
        )


async def _row(pool, agent_id) -> handoffs.Handoff:
    async with pool.connection() as conn:
        row = await handoffs.open_row(conn, agent_id)
    assert row is not None
    return row


async def test_stuck_row_reported_once(pool, settings, tb, caplog):
    session, agent, row = await _open(pool, "moving")
    before = await _row(pool, agent["id"])
    with caplog.at_level(logging.WARNING, logger="agents_orchestrator.dispatcher.handoff"):
        assert await _run(pool, settings, tb) == [f"stuck:{row.id}"]
        assert await _run(pool, settings, tb) == []
    lines = [r for r in caplog.records if r.getMessage().startswith("handoff_stuck")]
    assert len(lines) == 1 and lines[0].levelno == logging.WARNING
    text = lines[0].getMessage()
    assert f"row={row.id} session={session['slug']} phase=moving since=" in text
    (task,) = tb.created
    assert task["client_key"] == f"handoff-stuck-{row.id}" and session["slug"] in task["body"]
    after = await _row(pool, agent["id"])
    assert after.stuck_reported_at is not None
    # reporting only: the phase and the progress stamp stay, nothing is cleared or queued
    assert (after.phase, after.progress_at) == ("moving", before.progress_at)
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM commands WHERE agent_id = %s", (agent["id"],)
        )
        assert (await cur.fetchone())[0] == 0
        cur = await conn.execute("SELECT count(*) FROM leadership_requests")
        assert (await cur.fetchone())[0] == 0


async def test_progressing_row_not_reported(pool, settings, tb):
    _, agent, _ = await _open(pool, "pressuring", progress=FRESH)
    assert await _run(pool, settings, tb) == []
    assert tb.created == [] and tb.comments == []
    assert (await _row(pool, agent["id"])).stuck_reported_at is None


async def test_closed_row_ignored(pool, settings, tb):
    _, agent, row = await _open(pool, "submitted")
    async with pool.connection() as conn:
        assert await handoffs.close(conn, row.id, "cancelled", "compacted")
    assert await _run(pool, settings, tb) == []
    assert tb.created == []


async def test_discussing_row_keys_on_discuss_since(pool, settings, tb):
    # progress is bumped by every inventory change, so a churning ex-leader has a fresh
    # progress_at but an old discuss_since: reported
    _, churning, row = await _open(pool, "discussing", progress=FRESH, discuss=OLD)
    # a long idle progress_at but a recent move is not stuck
    _, recent, _ = await _open(pool, "discussing", progress=OLD, discuss=FRESH)
    assert await _run(pool, settings, tb) == [f"stuck:{row.id}"]
    assert (await _row(pool, churning["id"])).phase == "discussing"
    assert (await _row(pool, recent["id"])).stuck_reported_at is None


async def test_report_retried_while_taskboard_down(pool, settings, tb, caplog):
    _, agent, row = await _open(pool, "clearing")
    tb.down = True
    assert await _run(pool, settings, tb) == []
    assert (await _row(pool, agent["id"])).stuck_reported_at is None
    tb.down = False
    assert await _run(pool, settings, tb) == [f"stuck:{row.id}"]


async def test_stuck_without_taskboard_still_logged_and_marked(pool, dsn, tb, caplog):
    bare = Settings(database_url=dsn, master_key=KEY)
    _, agent, row = await _open(pool, "submitted")
    with caplog.at_level(logging.WARNING, logger="agents_orchestrator.dispatcher.handoff"):
        assert await _run(pool, bare, tb) == [f"stuck:{row.id}"]
    assert any(r.getMessage().startswith("handoff_stuck") for r in caplog.records)
    assert (await _row(pool, agent["id"])).stuck_reported_at is not None


async def _stuck_limit_move(pool, *, turn: bool):
    """A two-agent hive whose leader's `moving` row (with its queued `limit` request) made no
    progress; the leader in a turn or idle, the peer idle with room."""
    session = await insert_session(pool, spec={"replicas": 2, "max_replicas": 2})
    lead, peer = [
        await insert_agent(
            pool,
            session["id"],
            ordinal=i,
            ready=True,
            wrapper_session_id=f"s{i}",
            url=f"http://agent-{i}",
        )
        for i in range(2)
    ]
    for a in (lead, peer):
        await set_agent_status(pool, a["id"], state="idle")
    async with pool.connection() as conn:
        await leadership.leadership_pass(conn, session["id"])
        request = await leadership.insert_request(
            conn, session["id"], "handover", lead["id"], None, handoffs.LIMIT_REASON, 1
        )
        row = await handoffs.insert(conn, session["id"], lead["id"], "pressure", "moving")
        await conn.execute(
            "UPDATE agent_handoffs SET leadership_request_id = %s, progress_at = %s WHERE id = %s",
            (request, datetime.now(UTC) - OLD, row.id),
        )
    if turn:
        await set_agent_status(pool, lead["id"], state="busy", current_turn_id="t1")
    return session, lead, row


async def _messages(pool, agent_id) -> list[str]:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT text FROM messages WHERE target_agent_id = %s ORDER BY id", (agent_id,)
        )
        return [t for (t,) in await cur.fetchall()]


async def _steering(pool, settings, agent_id) -> str:
    """The level-2 text of the pressure policy the next push puts to the agent's wrapper."""
    async with pool.connection() as conn:
        targets = await hive._pressure_targets(conn, settings, hive.HiveState())
    (body,) = [t.body for t in targets if t.agent_id == agent_id]
    return body["texts"]["l2"]["full"]


async def _run_listening(
    pool, settings, tb, *, channel=leadership.CHANNEL, fetch=None
) -> tuple[list[str], list[str]]:
    """One watchdog call, with the NOTIFYs on `channel` it sent."""
    listener = await psycopg.AsyncConnection.connect(settings.database_url, autocommit=True)
    try:
        await listener.execute(f"LISTEN {channel}")
        out = await _run(pool, settings, tb, fetch)
        heard = [n.payload async for n in listener.notifies(timeout=1.0)]
    finally:
        await listener.close()
    return out, heard


@pytest.mark.parametrize(
    ("rejected", "hold"), [(None, "not_at_boundary"), ("no_headroom", "rejected:no_headroom")]
)
async def test_stuck_moving_row_held_by_its_turn_steers_it_once(
    pool, settings, tb, caplog, rejected, hold
):
    # decision 1026: the watchdog names why the move (or, for a rejected request, the solo
    # clear) waits and steers the holding agent's running turn through its pressure policy:
    # no message is queued, no NOTIFY sent, nothing on the next call
    _, lead, row = await _stuck_limit_move(pool, turn=True)
    if rejected:
        async with pool.connection() as conn:
            await conn.execute(
                "UPDATE leadership_requests SET status = 'rejected', reject_reason = %s"
                " WHERE id = (SELECT leadership_request_id FROM agent_handoffs WHERE id = %s)",
                (rejected, row.id),
            )
    nudge = handoff_texts.stuck_nudge_text()
    assert await _steering(pool, settings, lead["id"]) != nudge
    with caplog.at_level(logging.WARNING, logger="agents_orchestrator.dispatcher.handoff"):
        assert await _run_listening(pool, settings, tb) == ([f"stuck:{row.id}"], [])
        assert await _run(pool, settings, tb) == []
    (line,) = [r.getMessage() for r in caplog.records if r.getMessage().startswith("handoff_")]
    assert line.endswith(f"hold={hold}")
    (task,) = tb.created
    assert hold in task["body"]
    assert await _steering(pool, settings, lead["id"]) == nudge
    assert (await _row(pool, lead["id"])).inflight[handoffs.STUCK_HOLD] == hold
    assert await _messages(pool, lead["id"]) == []


async def test_stuck_moving_row_whose_request_would_apply_reruns_the_pass(pool, settings, tb):
    # a request the next pass would apply is a missed wake: NOTIFY, never a nudge
    session, lead, row = await _stuck_limit_move(pool, turn=False)
    out, heard = await _run_listening(pool, settings, tb)
    assert out == [f"stuck:{row.id}"]
    assert heard == [json.dumps({"session_id": str(session["id"])})]
    (task,) = tb.created
    assert "woken to retry" in task["body"] and "held: none" not in task["body"]
    assert await _steering(pool, settings, lead["id"]) != handoff_texts.stuck_nudge_text()
    assert handoffs.STUCK_HOLD not in ((await _row(pool, lead["id"])).inflight or {})
    assert await _messages(pool, lead["id"]) == []


async def test_stuck_move_acts_on_the_hold_as_of_the_act(pool, settings, tb, monkeypatch):
    # the hold is judged again where the watchdog acts: a turn that ended while the notice was
    # posted is no hold any more, so the pass is woken and the agent is not steered
    session, lead, row = await _stuck_limit_move(pool, turn=True)
    post = handoff._post_user_notice

    async def post_then_idle(*args, **kwargs):
        key = await post(*args, **kwargs)
        await set_agent_status(pool, lead["id"], state="idle", current_turn_id=None)
        return key

    monkeypatch.setattr(handoff, "_post_user_notice", post_then_idle)
    out, heard = await _run_listening(pool, settings, tb)
    assert out == [f"stuck:{row.id}"]
    assert heard == [json.dumps({"session_id": str(session["id"])})]
    assert handoffs.STUCK_HOLD not in ((await _row(pool, lead["id"])).inflight or {})


@pytest.mark.parametrize("lands", ["before_the_act", "after_the_nudge"])
async def test_stuck_nudge_never_outlives_the_move(pool, settings, tb, monkeypatch, lands):
    # I1: the move lands after the hold was computed, either before the watchdog acts (it then
    # records nothing) or after the nudge was recorded (leaving `moving` drops it)
    session, lead, row = await _stuck_limit_move(pool, turn=True)

    async def move() -> None:
        await set_agent_status(pool, lead["id"], state="idle")
        async with pool.connection() as conn:
            await leadership.leadership_pass(conn, session["id"])

    if lands == "before_the_act":
        post = handoff._post_user_notice

        async def post_then_move(*args, **kwargs):
            key = await post(*args, **kwargs)
            await move()
            return key

        monkeypatch.setattr(handoff, "_post_user_notice", post_then_move)
    assert await _run(pool, settings, tb) == [f"stuck:{row.id}"]
    if lands == "after_the_nudge":
        assert (await _row(pool, lead["id"])).inflight == {handoffs.STUCK_HOLD: "not_at_boundary"}
        await move()
    got = await _row(pool, lead["id"])
    assert got.phase == "discussing"
    assert handoffs.STUCK_HOLD not in (got.inflight or {})
    assert await _messages(pool, lead["id"]) == []


async def test_stale_inventory_write_keeps_the_stuck_nudge(pool, settings, tb):
    # review 3 I2: a pass that read the `moving` row before the watchdog recorded the nudge
    # writes its new inventory from that stale row; the nudge survives the write
    session, lead, row = await _stuck_limit_move(pool, turn=True)
    stale = await _row(pool, lead["id"])
    assert await _run(pool, settings, tb) == [f"stuck:{row.id}"]
    assert (await _row(pool, lead["id"])).inflight == {handoffs.STUCK_HOLD: "not_at_boundary"}
    async with pool.connection() as conn:
        run = handoff._Pass(
            conn, {"id": session["id"], "desired": "active"},
            handoff.HandoffPolicy.from_settings(settings), settings, {},
        )  # fmt: skip
        assert await run.store_inflight(stale, {"subagents": 1})
    got = await _row(pool, lead["id"])
    assert got.inflight == {"subagents": 1, handoffs.STUCK_HOLD: "not_at_boundary"}
    nudge = handoff_texts.stuck_nudge_text()
    assert await _steering(pool, settings, lead["id"]) == nudge
    async with pool.connection() as conn:  # the same inventory again is no change, no progress
        run = handoff._Pass(
            conn, {"id": session["id"], "desired": "active"},
            handoff.HandoffPolicy.from_settings(settings), settings, {},
        )  # fmt: skip
        assert not await run.store_inflight(got, {"subagents": 1})


def test_stuck_text_has_no_time_words():
    text = handoff_texts.stuck_text("s", "agent-s-0", "moving", "2026-11-16T10:00:00+00:00", None)
    assert "agent-s-0" in text and "nothing was cleared or moved" in text.lower()
    assert not re.search(r"minute|deadline|second", text, re.I)
    assert text.isascii() and handoff_texts.stuck_title("s", "agent-s-0").isascii()


async def test_prune_chat_activity(pool):
    session = await insert_session(pool)
    agent = await insert_agent(pool, session["id"])
    old = datetime.now(UTC) - timedelta(days=chat_activity.RETENTION_DAYS + 5)
    async with pool.connection() as conn:
        for direction in ("in", "out", "out", "in"):
            await chat_activity.record(conn, session["id"], agent["id"], direction)
        await conn.execute(
            "UPDATE chat_activity SET created_at = %s WHERE id IN"
            " (SELECT id FROM chat_activity ORDER BY id LIMIT 3)",
            (old,),
        )
        # the two old rows go; the newest outbound post survives however old (`last_out`)
        assert await chat_activity.prune(conn) == 2
        cur = await conn.execute("SELECT direction FROM chat_activity ORDER BY id")
        assert [d for (d,) in await cur.fetchall()] == ["out", "in"]
        assert await chat_activity.last_out(conn, session["id"]) == old
        assert await chat_activity.prune(conn) == 0


# ---------------------------------------------------------------- successor check (T-1118)

CHECKED = timedelta(seconds=900 + 60)  # past handoff_successor_check_seconds


async def _accepted(pool, phase, *, inflight=None):
    """A leader's accepted handoff `CHECKED` ago, now in `phase`, with its peer as successor."""
    session = await insert_session(pool, spec={"replicas": 2, "max_replicas": 2})
    lead, peer = [
        await insert_agent(
            pool, session["id"], ordinal=i, wrapper_session_id=f"s{i}", url=f"http://agent-{i}"
        )
        for i in range(2)
    ]
    now = datetime.now(UTC)
    async with pool.connection() as conn:
        row = await handoffs.insert(conn, session["id"], lead["id"], "pressure", phase)
        await conn.execute(
            "UPDATE agent_handoffs SET submitted_at = %s, discuss_since = %s,"
            " successor_agent_id = %s, inflight = %s WHERE id = %s",
            (now - CHECKED, now - FRESH, peer["id"], Jsonb(inflight), row.id),
        )
    return session, lead, peer, row


async def _statuses(pool, agent_id) -> list[str]:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT status FROM messages WHERE target_agent_id = %s ORDER BY id", (agent_id,)
        )
        return [s for (s,) in await cur.fetchall()]


@pytest.mark.parametrize(
    ("status", "after"), [("failed", "queued"), ("sent", "sent"), ("verifying", "verifying")]
)
async def test_successor_check_requeues_a_failed_handover_notice_once(
    pool, settings, tb, status, after
):
    session, _, peer, _ = await _accepted(pool, "discussing")
    async with pool.connection() as conn:
        msg = await queue.enqueue_message(
            conn, session["id"], "handover", peer["id"], notice="handover"
        )
        await conn.execute("UPDATE messages SET status = %s WHERE id = %s", (status, msg))
    await _run(pool, settings, tb)
    assert await _statuses(pool, peer["id"]) == [after]
    async with pool.connection() as conn:
        await conn.execute("UPDATE messages SET status = %s WHERE id = %s", (status, msg))
    await _run(pool, settings, tb)  # once per submit: a second run does nothing
    assert await _statuses(pool, peer["id"]) == [status]


async def test_successor_check_nudges_a_blocked_submit_once(pool, settings, tb):
    _, lead, _, _ = await _accepted(pool, "submitted", inflight={"waiting_on": ["subagent a1"]})
    await _run(pool, settings, tb)
    await _run(pool, settings, tb)
    (text,) = await _messages(pool, lead["id"])
    assert "still waiting on: subagent a1." in text
    # delivered, not cancelled by the handoff gate: a claim picks it for the agent
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agents SET ready = true, url = 'http://a', wrapper_session_id = 'w'"
            " WHERE id = %s",
            (lead["id"],),
        )
    await set_agent_status(pool, lead["id"], state="idle")
    async with pool.connection() as conn:
        claim = await queue.claim_and_pick(conn)
    assert claim is not None
    assert claim.agent_id == lead["id"]
    assert "still waiting on: subagent a1." in claim.text


def _inventory(inflight: Inflight | None):
    async def fetch(session_id, url, wrapper_session_id):
        return inflight

    return fetch


@pytest.mark.parametrize(
    ("fresh", "nudge"),
    [
        (Inflight(subagents=1, subagent_ids=["b2"]), ["still waiting on: subagent:b2 running."]),
        (Inflight(), []),
    ],
)
async def test_successor_check_judges_a_blocked_submit_on_a_fresh_inventory(
    pool, settings, tb, fresh, nudge
):
    # the stored waiting_on may be stale: the nudge names what blocks now, and a submit that
    # nothing blocks any more gets no nudge but a wake of the handoff pass
    session, lead, _, _ = await _accepted(
        pool, "submitted", inflight={"waiting_on": ["subagent:a1 running"]}
    )
    _, heard = await _run_listening(pool, settings, tb, fetch=_inventory(fresh))
    texts = await _messages(pool, lead["id"])
    assert len(texts) == len(nudge) and all(n in t for n, t in zip(nudge, texts, strict=True))
    assert heard == ([] if nudge else [json.dumps({"session_id": str(session["id"])})])


async def test_successor_check_ignores_a_gone_agent_when_judging_a_blocked_submit(
    pool, settings, tb
):
    # a gone submitter cannot be read: its row is left out, so the stored waiting_on stands
    _, lead, _, _ = await _accepted(
        pool, "submitted", inflight={"waiting_on": ["subagent:a1 running"]}
    )
    async with pool.connection() as conn:
        await conn.execute("UPDATE agents SET gone_at = now() WHERE id = %s", (lead["id"],))
    await _run(pool, settings, tb, fetch=_inventory(Inflight()))
    (text,) = await _messages(pool, lead["id"])
    assert "still waiting on: subagent:a1 running." in text


async def test_raising_inventory_fetch_does_not_stop_the_stuck_row_pass(pool, settings, tb):
    await _accepted(pool, "submitted", inflight={"waiting_on": ["subagent:a1 running"]})
    _, _, stuck = await _open(pool, "moving")

    async def fetch(session_id, url, wrapper_session_id):
        raise RuntimeError("wrapper down")

    assert await _run(pool, settings, tb, fetch=fetch) == [f"stuck:{stuck.id}"]


async def test_successor_check_wakes_the_pass_for_an_accepted_submit_once(pool, settings, tb):
    session, lead, _, _ = await _accepted(pool, "submitted")
    _, heard = await _run_listening(pool, settings, tb)
    assert heard == [json.dumps({"session_id": str(session["id"])})]
    assert await _run_listening(pool, settings, tb) == ([], [])
    assert await _messages(pool, lead["id"]) == []


@pytest.mark.parametrize("turn", [True, False])
async def test_successor_check_acts_on_a_held_move_once(pool, settings, tb, turn):
    # before the stuck report: a move held by the leader's turn steers it, one the next pass
    # would apply wakes the pass
    session, lead, row = await _stuck_limit_move(pool, turn=turn)
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agent_handoffs SET submitted_at = %s, progress_at = now() WHERE id = %s",
            (datetime.now(UTC) - CHECKED, row.id),
        )
    out, heard = await _run_listening(pool, settings, tb)
    assert out == [] and tb.created == []
    hold = (await _row(pool, lead["id"])).inflight or {}
    if turn:
        assert (heard, hold.get(handoffs.STUCK_HOLD)) == ([], "not_at_boundary")
    else:
        assert heard == [json.dumps({"session_id": str(session["id"])})]
        assert handoffs.STUCK_HOLD not in hold
    assert await _run_listening(pool, settings, tb) == ([], [])


@pytest.mark.parametrize(("served", "woken"), [(False, True), (True, False)])
async def test_successor_check_wakes_the_handover_sweeper_for_a_missing_notice_once(
    pool, settings, tb, served, woken
):
    # a leader change whose handover notice was never queued re-drives the api sweeper (the
    # single writer of handover notices) at once; a served change is left alone
    session, lead, peer, _ = await _accepted(pool, "discussing")
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason,"
            " previous_agent_id) VALUES (%s, %s, 2, now(), 'limit', %s)",
            (session["id"], peer["id"], lead["id"]),
        )
        if served:
            await conn.execute(
                "UPDATE sessions SET handover_notice_epoch = 2 WHERE id = %s", (session["id"],)
            )
    _, heard = await _run_listening(pool, settings, tb, channel=ht.SWEEP_CHANNEL)
    assert heard == ([json.dumps({"session_id": str(session["id"])})] if woken else [])
    assert await _run_listening(pool, settings, tb, channel=ht.SWEEP_CHANNEL) == ([], [])
    assert await _statuses(pool, peer["id"]) == []
