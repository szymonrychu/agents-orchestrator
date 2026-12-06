"""Ingester (D5): one SSE subscription per agent session, stored events and live status."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import psycopg
import pytest
import pytest_asyncio
from factories import (
    insert_agent,
    insert_event,
    insert_message,
    insert_session,
    set_agent_status,
)
from fakes.fake_chat import FakeChat
from fakes.fake_wrapper import FakeWrapper
from psycopg import sql
from psycopg.types.json import Jsonb

from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import queue, status
from agents_orchestrator.db.leadership import CHANNEL as LEADERSHIP_CHANNEL
from agents_orchestrator.ingester import Ingester
from agents_orchestrator.ingester.loop import map_state
from agents_orchestrator.reconciler.wrapper_sessions import WrapperSessionBootstrapper
from agents_orchestrator.settings import Settings
from agents_orchestrator.spec import SessionSpec
from agents_orchestrator.tokens import derive_tokens
from agents_orchestrator.wrapper import Snapshot, WrapperClient

pytestmark = pytest.mark.critical

MASTER_KEY = "k" * 40
OLD_SINCE = "2001-02-03T04:05:06+00:00"


# --------------------------------------------------------------------------- helpers


async def wait_until(pred: Callable[[], Any], timeout: float = 20.0, interval: float = 0.02):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        result = pred()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return result
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(interval)


async def fetch(pool, query: str, params: tuple = ()) -> list[dict[str, Any]]:
    async with pool.connection() as conn:
        cur = await conn.execute(query, params)
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r, strict=True)) for r in await cur.fetchall()]


async def status_row(pool, agent_id: uuid.UUID) -> dict[str, Any] | None:
    rows = await fetch(pool, "SELECT * FROM agent_status WHERE agent_id=%s", (agent_id,))
    return rows[0] if rows else None


async def events_rows(pool, agent_id: uuid.UUID) -> list[dict[str, Any]]:
    return await fetch(pool, "SELECT * FROM events WHERE agent_id=%s ORDER BY id", (agent_id,))


async def db_now(pool) -> datetime:
    return (await fetch(pool, "SELECT now() AS n"))[0]["n"]


class Listener:
    """Collects NOTIFY payloads on a dedicated autocommit connection."""

    def __init__(self) -> None:
        self.got: list[tuple[str, dict[str, Any]]] = []

    def on(self, channel: str) -> list[dict[str, Any]]:
        return [p for c, p in self.got if c == channel]


@pytest_asyncio.fixture
async def listener(dsn: str) -> AsyncIterator[Listener]:
    lst = Listener()
    conn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    for ch in ("events", "status", "agent_free", "envelope_outbox", LEADERSHIP_CHANNEL):
        await conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(ch)))

    async def pump() -> None:
        async for n in conn.notifies():
            lst.got.append((n.channel, json.loads(n.payload)))

    task = asyncio.create_task(pump())
    try:
        yield lst
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        await conn.close()


class RecordingClient(WrapperClient):
    """A real client that records the Last-Event-ID of every stream it opens and the state of
    every session snapshot it reads.

    `replay_from` holds Last-Event-IDs that the next streams use instead of the ingester's own,
    one per stream, as a wrapper replaying older events would.
    """

    def __init__(
        self,
        *a: Any,
        opened: list[Any],
        gets: list[str | None] | None = None,
        replay_all: bool = False,
        replay_from: list[int] | None = None,
        **kw: Any,
    ) -> None:
        super().__init__(*a, **kw)
        self._opened = opened
        self._gets = gets if gets is not None else []
        self._replay_all = replay_all
        self._replay_from = replay_from if replay_from is not None else []

    async def get_session(self, session_id: str) -> Snapshot:
        snap = await super().get_session(session_id)
        self._gets.append(snap.state)
        return snap

    async def events(self, wrapper_session_id: str, last_event_id: int | str | None = None):
        if self._replay_all:
            last_event_id = 0
        elif self._replay_from:
            last_event_id = self._replay_from.pop(0)
        self._opened.append(last_event_id)
        async for env in super().events(wrapper_session_id, last_event_id):
            yield env


class Harness:
    """A session, a fake wrapper with one session, an agent row and a running Ingester."""

    def __init__(self, pool, dsn: str) -> None:
        self.pool, self.dsn = pool, dsn
        self.opened: list[Any] = []
        self.gets: list[str | None] = []
        self.sleeps: list[float] = []
        self.replay_all = False
        self.replay_from: list[int] = []
        self.client_cls: type[RecordingClient] = RecordingClient
        self.ingester: Ingester | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop: asyncio.Event | None = None

    async def setup(self, peers: dict[str, Any] | None = None) -> Harness:
        self.session = await insert_session(self.pool)
        self.session_id = self.session["id"]
        token = derive_tokens(MASTER_KEY.encode(), self.session_id).auth
        self.fake = FakeWrapper(token=token)
        if peers is not None:
            self.fake.peers = peers
        await self.fake.start()
        self.client = WrapperClient(self.fake.base_url, token)
        snap = await self.client.create_session("a0", "w")
        self.wrapper_session_id = snap.wrapper_session_id
        self.agent = await insert_agent(
            self.pool,
            self.session_id,
            url=self.fake.base_url,
            wrapper_session_id=self.wrapper_session_id,
            ready=True,
        )
        self.agent_id = self.agent["id"]
        return self

    def settings(self) -> Settings:
        return Settings(database_url=self.dsn, master_key=MASTER_KEY, ingest_refresh_seconds=0.05)

    def factory(self, url: str, session_id: uuid.UUID) -> WrapperClient:
        token = derive_tokens(MASTER_KEY.encode(), session_id).auth
        return self.client_cls(
            url,
            token,
            opened=self.opened,
            gets=self.gets,
            replay_all=self.replay_all,
            replay_from=self.replay_from,
        )

    async def fast_sleep(self, delay: float) -> None:
        self.sleeps.append(delay)
        await asyncio.sleep(0.02)

    async def start(self, *, factory: bool = True) -> Ingester:
        self.ingester = Ingester(
            self.pool,
            self.settings(),
            self.factory if factory else None,
            sleep=self.fast_sleep,
        )
        self._stop = asyncio.Event()
        self._task = asyncio.create_task(self.ingester.run(self._stop))
        return self.ingester

    async def stop(self) -> None:
        if self._task is not None and self._stop is not None:
            self._stop.set()
            await asyncio.wait_for(self._task, 20)
            self._task = None

    async def close(self) -> None:
        await self.stop()
        await self.client.aclose()
        await self.fake.stop()

    async def stored_through(self, seq: int) -> None:
        async def done() -> bool:
            row = await status_row(self.pool, self.agent_id)
            return row is not None and (row["last_seq"] or 0) >= seq

        await wait_until(done)

    def last_fake_seq(self) -> int:
        return self.fake.sessions[self.wrapper_session_id].events[-1]["seq"]

    async def state(self) -> str | None:
        row = await status_row(self.pool, self.agent_id)
        return row["state"] if row is not None else None

    def shut_down(self) -> int:
        """The wrapper's SIGTERM path: the session stops and `session_closed` ends its streams.

        Returns the seq of the `session_closed` event.
        """
        self.fake.set_session_state("stopped", has_transcript=True)
        self.fake.emit("session_closed", {})
        return self.last_fake_seq()

    async def resume(self) -> None:
        """The reconciler's successful resume: the wrapper continues seq, the row records it."""
        snap = await self.client.resume_session(self.wrapper_session_id)
        async with self.pool.connection() as conn:
            await agents_repo.set_wrapper_session(
                conn, self.agent_id, snap.wrapper_session_id, snap.created_at, resumed=True
            )

    def emit_at(self, type: str, ts: str, data: dict[str, Any] | None = None) -> None:
        """Emit an event stamped with the wrapper time `ts` instead of now.

        The fake serialises an envelope only when its stream next reads it, after an await, so
        rewriting the returned envelope here is what the ingester receives.
        """
        self.fake.emit(type, data)["ts"] = ts


class _IdleRelay:
    """The envelope relay always runs with the ingester; these tests pin the projection, so
    queued rows stay queued."""

    def __init__(self, *_a: Any, **_k: Any) -> None:
        pass

    async def run(self, stop: asyncio.Event) -> None:
        await stop.wait()


@pytest_asyncio.fixture
async def harness(pool, dsn: str, monkeypatch) -> AsyncIterator[Callable[..., Any]]:
    from agents_orchestrator.ingester import loop as loop_mod

    monkeypatch.setattr(loop_mod, "EnvelopeRelay", _IdleRelay)
    made: list[Harness] = []

    async def make(peers: dict[str, Any] | None = None) -> Harness:
        h = await Harness(pool, dsn).setup(peers)
        made.append(h)
        return h

    try:
        yield make
    finally:
        for h in made:
            await h.close()


# --------------------------------------------------------------------------- tests


def test_state_mapping() -> None:
    assert map_state("ready") == "idle"
    assert map_state("busy") == "busy"
    assert map_state("creating") == "booting"
    for s in ("stopped", "failed", "dead"):
        assert map_state(s) == "dead"
    assert map_state("something-new") == "unknown"


async def test_attach_seeds_status_from_snapshot(harness, pool) -> None:
    h = await harness()
    h.fake.set_context(used_tokens=50_000, window_tokens=200_000)
    idle_since = h.fake.sessions[h.wrapper_session_id].idle_since
    before = await db_now(pool)
    await h.start()
    await h.stored_through(h.last_fake_seq())

    row = await status_row(pool, h.agent_id)
    assert row["state"] == "idle"
    assert row["wrapper_idle_since"] == datetime.fromisoformat(idle_since)
    assert row["free_since"] is not None and row["free_since"] >= before
    assert row["context_used_tokens"] == 50_000
    assert row["context_window_tokens"] == 200_000
    assert row["context_pct"] == pytest.approx(25.0)
    assert h.opened[0] == 0  # a fresh session streams from the start

    # a null snapshot context clears the columns on the next attach
    await h.stop()
    h.fake.set_context()
    await h.start()
    await wait_until(lambda: len(h.opened) >= 2)

    async def cleared() -> bool:
        r = await status_row(pool, h.agent_id)
        return r["context_used_tokens"] is None

    await wait_until(cleared)
    row = await status_row(pool, h.agent_id)
    assert row["context_window_tokens"] is None and row["context_pct"] is None


async def test_attach_maps_creating_to_booting(harness, pool) -> None:
    h = await harness()
    # the log is already stored, so the stream replays nothing and the snapshot decides
    for env in h.fake.sessions[h.wrapper_session_id].events:
        await insert_event(
            pool,
            h.session_id,
            h.agent_id,
            wrapper_session_id=h.wrapper_session_id,
            seq=env["seq"],
            type=env["type"],
            data=env["data"],
        )
    await set_agent_status(pool, h.agent_id, state="idle", free_since=None)
    h.fake.sessions[h.wrapper_session_id].state = "creating"
    await h.start()

    async def booting() -> bool:
        r = await status_row(pool, h.agent_id)
        return r["state"] == "booting"

    await wait_until(booting)
    row = await status_row(pool, h.agent_id)
    assert row["free_since"] is None
    assert row["wrapper_idle_since"] is None
    assert row["last_seq"] == h.last_fake_seq()
    await wait_until(lambda: h.opened)
    assert h.opened == [h.last_fake_seq()]


async def test_events_stored_and_notified(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    h.fake.emit("assistant_text", {"text": "hello there"})
    await h.stored_through(h.last_fake_seq())

    rows = await events_rows(pool, h.agent_id)
    fake_events = h.fake.sessions[h.wrapper_session_id].events
    assert [r["seq"] for r in rows] == [e["seq"] for e in fake_events]
    assert [r["type"] for r in rows] == [e["type"] for e in fake_events]
    assert rows[-1]["data"] == {"text": "hello there"}
    assert all(
        r["session_id"] == h.session_id and r["wrapper_session_id"] == h.wrapper_session_id
        for r in rows
    )

    await wait_until(lambda: rows[-1]["id"] in [p["max_id"] for p in listener.on("events")])
    assert all(p["session_id"] == str(h.session_id) for p in listener.on("events"))


async def test_resume_uses_last_event_id_no_duplicates(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("assistant_text", {"text": "one"})
    first_seq = h.last_fake_seq()
    await h.stored_through(first_seq)

    h.fake.drop_streams()
    await wait_until(lambda: len(h.opened) >= 2)
    h.fake.emit("assistant_text", {"text": "two"})
    await h.stored_through(h.last_fake_seq())

    assert h.opened[0] == 0
    assert h.opened[1] == first_seq

    # a fresh ingester process resumes from the stored last_seq too
    await h.stop()
    h.fake.emit("assistant_text", {"text": "three"})
    await h.start()
    await h.stored_through(h.last_fake_seq())
    assert h.opened[-1] == first_seq + 1

    rows = await events_rows(pool, h.agent_id)
    seqs = [r["seq"] for r in rows]
    assert seqs == sorted(set(seqs))
    assert seqs == [e["seq"] for e in h.fake.sessions[h.wrapper_session_id].events]


async def test_gap_row_on_seq_hole(harness, pool) -> None:
    h = await harness()
    await h.start()
    before = h.last_fake_seq()
    await h.stored_through(before)

    h.fake.skip_seq(3)
    h.fake.emit("assistant_text", {"text": "after the hole"})
    after = h.last_fake_seq()
    await h.stored_through(after)

    gaps = [r for r in await events_rows(pool, h.agent_id) if r["type"] == "gap"]
    assert len(gaps) == 1
    assert gaps[0]["data"] == {"after_seq": before, "before_seq": after}
    rows = await events_rows(pool, h.agent_id)
    # the gap row is written before the event that revealed it
    assert [r["type"] for r in rows][-2:] == ["gap", "assistant_text"]


async def test_idle_sets_free_since_and_notifies_agent_free(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    h.fake.emit("session_state", {"state": "busy", "since": OLD_SINCE})
    await h.stored_through(h.last_fake_seq())
    busy = await status_row(pool, h.agent_id)
    assert busy["state"] == "busy"
    assert busy["wrapper_idle_since"] is None
    listener.got.clear()

    before = await db_now(pool)
    h.fake.emit("session_state", {"state": "ready", "since": OLD_SINCE})
    await h.stored_through(h.last_fake_seq())
    after = await db_now(pool)

    row = await status_row(pool, h.agent_id)
    assert row["state"] == "idle"
    assert before <= row["free_since"] <= after  # the database clock
    assert row["free_since"] != datetime.fromisoformat(OLD_SINCE)
    assert row["wrapper_idle_since"] == datetime.fromisoformat(OLD_SINCE)

    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: listener.on("agent_free"))
    assert listener.on("agent_free") == [want]
    await wait_until(lambda: listener.on("status"))
    assert all(p["session_id"] == str(h.session_id) for p in listener.on("status"))


async def test_repeated_idle_does_not_move_free_since(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    first = await status_row(pool, h.agent_id)
    assert first["state"] == "idle"
    listener.got.clear()

    # a repeated idle event (e.g. a restart notice) while already idle
    h.fake.emit("session_state", {"state": "ready", "since": OLD_SINCE})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["free_since"] == first["free_since"]
    assert row["wrapper_idle_since"] == first["wrapper_idle_since"]

    # a replay of the whole log (a fresh process whose stream starts at seq 0)
    await h.stop()
    h.replay_all = True
    await h.start()
    await wait_until(lambda: len(h.opened) >= 2)
    h.fake.emit("assistant_text", {"text": "marker"})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["free_since"] == first["free_since"]
    assert listener.on("agent_free") == []

    # and the repository rule on its own
    async with pool.connection() as conn:
        change = await status.set_state(conn, h.agent_id, "idle", since=OLD_SINCE)
    assert not change.became_idle
    assert (await status_row(pool, h.agent_id))["free_since"] == first["free_since"]


async def test_context_event_updates_status(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    listener.got.clear()

    ctx = {
        "used_tokens": 120_000,
        "window_tokens": 200_000,
        "used_percentage": 60.0,
        "model": "claude-sonnet-4-5",
        "source": "statusline",
        "updated_at": datetime.now(UTC).isoformat(),
    }
    h.fake.emit("context", ctx)
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert (row["context_used_tokens"], row["context_window_tokens"]) == (120_000, 200_000)
    assert row["context_pct"] == pytest.approx(60.0)
    await wait_until(lambda: listener.on("status"))

    # compaction resets the gauge: the wrapper sends nulls
    h.fake.emit("context", {**dict.fromkeys(("used_tokens", "window_tokens", "used_percentage"))})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["context_used_tokens"] is None
    assert row["context_window_tokens"] is None
    assert row["context_pct"] is None


T1 = "2026-10-20T10:00:00.000+00:00"
T2 = "2026-10-20T11:00:00.000+00:00"


async def compaction_at(pool, agent_id: uuid.UUID) -> datetime | None:
    return (await status_row(pool, agent_id))["compaction_at"]


async def test_compacting_sets_compaction_at(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) is None
    listener.got.clear()

    h.emit_at("compacting", T1, {"trigger": "auto"})
    await h.stored_through(h.last_fake_seq())

    # the event's own time (the wrapper's clock), not the ingest time
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T1)
    assert [r["type"] for r in await events_rows(pool, h.agent_id)][-1] == "compacting"
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: want in listener.on("status"))
    assert listener.on(LEADERSHIP_CHANNEL) == []  # an advisory only: no leadership wake


async def test_compacted_moves_compaction_at(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    h.emit_at("compacting", T1, {"trigger": "manual"})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T1)
    listener.got.clear()

    h.emit_at("compacted", T2, {"trigger": "manual"})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: want in listener.on("status"))
    assert listener.on(LEADERSHIP_CHANNEL) == []

    # no other event type writes it, whatever its time
    later = "2026-10-20T12:00:00.000+00:00"
    listener.got.clear()
    h.emit_at("context", later, dict.fromkeys(("used_tokens", "window_tokens", "used_percentage")))
    h.emit_at("assistant_text", later, {"text": "after the compaction"})
    h.emit_at("user_message", later, {"turn_id": None, "origin": "command", "text": "/compact"})
    h.emit_at("session_state", later, {"state": "busy"})
    h.emit_at("session_state", later, {"state": "ready", "since": later})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)
    assert listener.on(LEADERSHIP_CHANNEL) == []


async def test_late_compaction_event_keeps_its_time(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    # a late event on an empty column sets its own (old) time, never a later one
    h.emit_at("compacted", T1, {"trigger": "auto"})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T1)

    h.emit_at("compacted", T2, {"trigger": "auto"})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)

    # an older compaction ingested after a newer one never moves it backwards
    h.emit_at("compacting", T1, {"trigger": "auto"})
    h.emit_at("compacted", OLD_SINCE, {"trigger": "auto"})
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)

    # a replayed stream (already stored rows) is not re-projected and changes nothing
    await h.stop()
    h.replay_all = True
    await h.start()
    await wait_until(lambda: len(h.opened) >= 2)
    await h.stored_through(h.last_fake_seq())
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)

    # and the repository rule on its own
    async with pool.connection() as conn:
        await status.set_compaction(conn, h.agent_id, T1)
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T2)


async def test_turn_projection(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    accepted = await h.client.submit_turn(h.wrapper_session_id, "do the thing")
    turn_id = accepted.turn_id
    await h.stored_through(h.last_fake_seq())
    running = (await fetch(pool, "SELECT * FROM turns WHERE turn_id=%s", (turn_id,)))[0]
    assert running["agent_id"] == h.agent_id
    assert running["origin"] == "client"
    assert running["status"] == "running"
    assert running["completed_at"] is None
    assert (await status_row(pool, h.agent_id))["current_turn_id"] == turn_id

    await h.fake.complete_turn(turn_id, "all done")
    await h.stored_through(h.last_fake_seq())
    done = (await fetch(pool, "SELECT * FROM turns WHERE turn_id=%s", (turn_id,)))[0]
    assert done["status"] == "completed"
    assert done["final_text"] == "all done"
    assert done["completed_at"] is not None
    assert done["started_at"] == running["started_at"]
    assert (await status_row(pool, h.agent_id))["current_turn_id"] is None

    # usage travels on the terminal record; a failed turn projects too
    record = {
        "turn_id": "turn-failed-1",
        "session_id": h.wrapper_session_id,
        "origin": "peer",
        "state": "interrupted",
        "text": "x",
        "final_text": "partial",
        "usage": {"input_tokens": 10, "output_tokens": 3},
        "started_at": "2026-10-23T10:00:00+00:00",
        "completed_at": "2026-10-23T10:00:05+00:00",
    }
    h.fake.emit("turn_failed", {"record": record})
    h.fake.emit(
        "turn_completed", {"record": {**record, "turn_id": "turn-ok-1", "state": "completed"}}
    )
    await h.stored_through(h.last_fake_seq())
    failed = (await fetch(pool, "SELECT * FROM turns WHERE turn_id='turn-failed-1'"))[0]
    assert failed["status"] == "interrupted"
    assert failed["origin"] == "peer"
    assert failed["final_text"] == "partial"
    assert failed["usage"] == {"input_tokens": 10, "output_tokens": 3}
    assert failed["started_at"] == datetime.fromisoformat(record["started_at"])
    assert failed["completed_at"] == datetime.fromisoformat(record["completed_at"])
    ok = (await fetch(pool, "SELECT * FROM turns WHERE turn_id='turn-ok-1'"))[0]
    assert ok["status"] == "completed" and ok["usage"] == {"input_tokens": 10, "output_tokens": 3}


async def test_user_message_stored_as_event_row(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    h.fake.emit(
        "user_message",
        {"turn_id": "turn-peer-1", "origin": "peer", "text": "hi from b", "files": []},
    )
    h.fake.emit(
        "user_message", {"turn_id": None, "origin": "command", "text": "/compact", "files": []}
    )
    h.fake.emit("user_message", {"turn_id": "turn-r", "origin": "restart", "text": "continue"})
    await h.stored_through(h.last_fake_seq())

    rows = [r for r in await events_rows(pool, h.agent_id) if r["type"] == "user_message"]
    assert [r["data"]["origin"] for r in rows] == ["peer", "command", "restart"]
    assert rows[0]["data"]["text"] == "hi from b"
    assert rows[0]["turn_id"] == "turn-peer-1"
    assert rows[1]["turn_id"] is None
    assert await fetch(pool, "SELECT * FROM turns WHERE agent_id=%s", (h.agent_id,)) == []


async def test_reconnect_backoff_after_disconnect(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    await h.fake.set_unreachable(True)
    await wait_until(lambda: len(h.sleeps) >= 4)
    assert h.sleeps[:4] == [1.0, 2.0, 4.0, 8.0]
    await wait_until(lambda: len(h.sleeps) >= 7)
    assert h.sleeps[5:7] == [30.0, 30.0]  # capped

    opened = len(h.opened)
    await h.fake.set_unreachable(False)
    await wait_until(lambda: len(h.opened) > opened)
    h.fake.emit("assistant_text", {"text": "back"})
    await h.stored_through(h.last_fake_seq())

    # a received event reset the backoff: the next drop waits 1 s again
    n = len(h.sleeps)
    h.fake.drop_streams()
    await wait_until(lambda: len(h.sleeps) > n)
    assert h.sleeps[n] == 1.0


async def test_agent_removed_stops_stream(harness, pool) -> None:
    h = await harness()
    ingester = await h.start()
    await h.stored_through(h.last_fake_seq())
    assert h.agent_id in ingester.agent_ids()
    ses = h.fake.sessions[h.wrapper_session_id]
    await wait_until(lambda: len(ses.subscribers) == 1)

    async with pool.connection() as conn:
        await conn.execute("UPDATE agents SET gone_at=now() WHERE id=%s", (h.agent_id,))
    await wait_until(lambda: h.agent_id not in ingester.agent_ids())
    await wait_until(lambda: len(ses.subscribers) == 0)

    seq = h.last_fake_seq()
    h.fake.emit("assistant_text", {"text": "nobody listens"})
    await asyncio.sleep(0.3)
    assert (await status_row(pool, h.agent_id))["last_seq"] == seq
    assert ingester.agent_ids() == set()


class StubbornClient(RecordingClient):
    """A client whose stream absorbs the first cancellation, as a shielded close can."""

    async def events(self, wrapper_session_id: str, last_event_id: int | str | None = None):
        async for env in super().events(wrapper_session_id, last_event_id):
            yield env
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.Event().wait()  # the next cancel ends it


async def test_cancel_retried_when_stream_absorbs_it(harness, pool) -> None:
    h = await harness()
    h.client_cls = StubbornClient
    ingester = await h.start()
    ingester.cancel_grace = 0.05
    await h.stored_through(h.last_fake_seq())
    h.fake.drop_streams()  # the stream ends and parks in the stubborn wait
    await asyncio.sleep(0.1)

    async with pool.connection() as conn:
        await conn.execute("UPDATE agents SET gone_at=now() WHERE id=%s", (h.agent_id,))
    await wait_until(lambda: h.agent_id not in ingester.agent_ids(), timeout=3)

    # the refresh loop is not wedged: a new agent still gets its stream
    snap = await h.client.create_session("a1", "w")
    other = await insert_agent(
        pool,
        h.session_id,
        url=h.fake.base_url,
        wrapper_session_id=snap.wrapper_session_id,
        ready=True,
    )
    await wait_until(lambda: other["id"] in ingester.agent_ids(), timeout=3)
    await asyncio.wait_for(h.stop(), 3)


async def test_new_session_restarts_stream(harness, pool) -> None:
    h = await harness()
    ingester = await h.start()
    await h.stored_through(h.last_fake_seq())

    snap = await h.client.create_session("a0-again", "w")
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agents SET wrapper_session_id=%s WHERE id=%s",
            (snap.wrapper_session_id, h.agent_id),
        )

    async def stored_new() -> bool:
        rows = await fetch(
            pool,
            "SELECT count(*) AS n FROM events WHERE wrapper_session_id=%s",
            (snap.wrapper_session_id,),
        )
        return rows[0]["n"] >= 2

    await wait_until(stored_new)
    assert ingester.agent_ids() == {h.agent_id}


async def test_session_closed_marks_dead_and_stops(harness, pool, listener) -> None:
    """A session_closed whose wrapper snapshot is dead ends the stream and leaves the agent dead.

    Amended for deploy-safe-agent-sessions D3: the old rule was "no reconnect until the
    reconciler records a new session". A resume of the same wrapper session now re-attaches, so a
    close is honoured only when the wrapper's live snapshot maps to dead. The first D3 rule,
    "no resume recorded after the stored close, by database order", was wrong: a close the
    wrapper emitted before a resume is stored after it when the ingester was down across the
    resume, so database order honoured it for every later attach. `agents.wrapper_resumed_at`
    is a re-attach trigger only; a recorded resume with a stopped snapshot still ends the task.
    """
    h = await harness()
    ingester = await h.start()
    await h.stored_through(h.last_fake_seq())
    opened = len(h.opened)
    listener.got.clear()

    # the session stops without a session_state event: the close and its snapshot mark it dead
    h.fake.sessions[h.wrapper_session_id].state = "stopped"
    h.fake.emit("session_closed", {})
    await h.stored_through(h.last_fake_seq())

    async def dead() -> bool:
        return await h.state() == "dead"

    await wait_until(dead)
    assert h.gets[-1] == "stopped"
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: want in listener.on("status"))
    await asyncio.sleep(0.3)
    assert len(h.opened) == opened  # no reconnect: the wrapper says the session is dead
    assert h.agent_id in ingester.agent_ids()

    # a recorded resume does not lift it while the snapshot is stopped, also for a fresh
    # ingester process
    await h.stop()
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agents SET wrapper_resumed_at = clock_timestamp() WHERE id = %s",
            (h.agent_id,),
        )
    gets = len(h.gets)
    ingester = await h.start()
    await wait_until(lambda: len(h.gets) > gets)
    await asyncio.sleep(0.3)
    assert h.gets[gets:] == ["stopped"]
    assert await h.state() == "dead"
    assert len(h.opened) == opened  # honoured on attach: no stream opened


async def test_close_replayed_after_resume_not_honoured(harness, pool, listener) -> None:
    """The incident path: the ingester was down across the shutdown and the resume.

    The close the wrapper emitted before the resume reaches the ingester only on the replay
    after it, so it is stored after `wrapper_resumed_at`. The live snapshot decides: the
    resumed session is live, so the stream re-attaches from the close seq with the backoff
    reset, and the resumed `session_state ready` frees the agent.
    """
    h = await harness()
    await h.start()
    stored = h.last_fake_seq()  # M: the stored log ends before the shutdown
    await h.stored_through(stored)
    await h.stop()
    closed_seq = h.shut_down()  # N, never streamed: the ingester is down
    await h.resume()  # N + 1, session_state ready
    opened, sleeps = len(h.opened), len(h.sleeps)
    listener.got.clear()

    ingester = await h.start()
    await h.stored_through(closed_seq + 1)

    async def idle() -> bool:
        return await h.state() == "idle"

    await wait_until(idle)
    assert h.opened[opened:] == [stored, closed_seq]
    assert h.sleeps[sleeps:] == [1.0]  # the received events reset the backoff
    seqs = [r["seq"] for r in await events_rows(pool, h.agent_id)]
    assert closed_seq in seqs and closed_seq + 1 in seqs
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: listener.on("agent_free"))
    await asyncio.sleep(0.3)
    assert listener.on("agent_free") == [want]

    # the stream runs: a live event is stored
    h.fake.emit("assistant_text", {"text": "live"})
    await h.stored_through(h.last_fake_seq())
    assert (await events_rows(pool, h.agent_id))[-1]["data"] == {"text": "live"}
    assert h.agent_id in ingester.agent_ids()


async def test_wrapper_resume_after_an_honoured_close_reattaches(harness, pool) -> None:
    """A busy pod deleted by hand (kind e2e AC6, CI run 40676464845).

    Its wrapper's graceful shutdown stops the session and emits `session_closed`; the snapshot
    is stopped, so the ingester honours the close, marks the agent dead and ends the task. The
    new pod's wrapper resumes the session itself (`sessions.resume_on_start`, D5) and continues
    the turn, so nothing the ingester watches changes. The reconciler's bootstrap then lists the
    stored session live; its adopt of a dead agent records the resume marker, so the ingester
    re-attaches from the close seq and the continued turn completes.
    """
    h = await harness()
    await h.start()
    accepted = await h.client.submit_turn(h.wrapper_session_id, "a long task")
    await h.stored_through(h.last_fake_seq())
    closed_seq = h.shut_down()
    await h.stored_through(closed_seq)

    async def state_is(want: str) -> bool:
        return await h.state() == want

    await wait_until(lambda: state_is("dead"))
    opened = len(h.opened)

    await h.client.resume_session(h.wrapper_session_id)  # the wrapper's own: nothing recorded
    h.fake.set_session_state("busy")
    h.fake.sessions[h.wrapper_session_id].current_turn_id = accepted.turn_id
    await asyncio.sleep(0.3)
    assert await h.state() == "dead" and len(h.opened) == opened  # nothing re-attaches by itself

    async with pool.connection() as conn:
        agent = await agents_repo.get_agent(conn, h.agent_id)
    assert agent is not None
    boot = WrapperSessionBootstrapper(pool, lambda url, token: WrapperClient(url, token))
    token = derive_tokens(MASTER_KEY.encode(), h.session_id).auth
    assert await boot.bootstrap(agent, SessionSpec(), token) is None

    await wait_until(lambda: state_is("busy"))  # the attach projects the snapshot first
    await wait_until(lambda: len(h.opened) > opened)
    assert h.opened[opened:] == [closed_seq]
    assert (await status_row(pool, h.agent_id))["current_turn_id"] == accepted.turn_id
    await h.fake.complete_turn(accepted.turn_id, "continued")
    await h.stored_through(h.last_fake_seq())
    (turn,) = await fetch(
        pool, "SELECT status, final_text FROM turns WHERE turn_id=%s", (accepted.turn_id,)
    )
    assert turn == {"status": "completed", "final_text": "continued"}
    assert await h.state() == "idle"


async def test_resume_reattaches_from_last_stored_seq(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    closed_seq = h.shut_down()
    await h.stored_through(closed_seq)
    assert await h.state() == "dead"
    opened = len(h.opened)

    await h.resume()
    await wait_until(lambda: len(h.opened) > opened)
    assert h.opened[opened] == closed_seq  # from the last stored seq, the close itself
    h.fake.emit("assistant_text", {"text": "after the resume"})
    await h.stored_through(h.last_fake_seq())

    rows = await events_rows(pool, h.agent_id)
    seqs = [r["seq"] for r in rows]
    assert seqs == [e["seq"] for e in h.fake.sessions[h.wrapper_session_id].events]
    assert seqs[-1] > closed_seq + 1  # the resume's session_state and the later event
    assert rows[-1]["data"] == {"text": "after the resume"}


async def test_closed_before_resume_not_honoured(harness, pool) -> None:
    h = await harness()
    closed_seq = h.shut_down()
    # a stored log that ends with the close, as the ingester left it before the pod roll
    for env in h.fake.sessions[h.wrapper_session_id].events:
        await insert_event(
            pool,
            h.session_id,
            h.agent_id,
            wrapper_session_id=h.wrapper_session_id,
            seq=env["seq"],
            type=env["type"],
            data=env["data"],
        )
    await set_agent_status(pool, h.agent_id, state="dead", free_since=None, last_seq=closed_seq)
    await h.resume()  # recorded after the close was stored

    ingester = await h.start()
    await h.stored_through(h.last_fake_seq())
    assert await h.state() == "idle"
    assert h.opened == [closed_seq]

    # the stream runs: a live event is stored
    h.fake.emit("assistant_text", {"text": "live"})
    await h.stored_through(h.last_fake_seq())
    assert (await events_rows(pool, h.agent_id))[-1]["data"] == {"text": "live"}
    assert h.agent_id in ingester.agent_ids()


async def test_reattach_marks_idle_and_notifies(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    await h.stored_through(h.shut_down())
    assert await h.state() == "dead"
    message = await insert_message(pool, h.session_id, text="queued while dead")
    async with pool.connection() as conn:
        assert await queue.claim_and_pick(conn) is None  # a dead agent takes nothing
    listener.got.clear()

    before = await db_now(pool)
    await h.resume()

    async def idle() -> bool:
        return await h.state() == "idle"

    await wait_until(idle)
    row = await status_row(pool, h.agent_id)
    assert row["free_since"] >= before  # the database clock, at the re-attach
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    await wait_until(lambda: listener.on("agent_free"))
    assert listener.on("agent_free") == [want]

    # the dispatcher's claim now delivers the queued message to the agent
    async with pool.connection() as conn:
        claim = await queue.claim_and_pick(conn)
    assert claim is not None
    assert (claim.message_id, claim.agent_id) == (message["id"], h.agent_id)


async def test_reattach_does_not_reproject_replayed_events(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    h.emit_at("compacting", T1, {"trigger": "auto"})
    compacting_seq = h.last_fake_seq()
    await h.stored_through(compacting_seq)
    assert await compaction_at(pool, h.agent_id) == datetime.fromisoformat(T1)
    closed_seq = h.shut_down()
    await h.stored_through(closed_seq)
    await wait_until(lambda: h.gets[-1:] == ["stopped"])  # the fresh close read the snapshot
    # cleared, so a re-projected compacting event would show here again
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agent_status SET compaction_at = NULL WHERE agent_id = %s", (h.agent_id,)
        )
    opened, gets = len(h.opened), len(h.gets)
    listener.got.clear()

    # the first re-attach stream replays from before the compaction through the stored close
    h.replay_from.append(compacting_seq - 1)
    await h.resume()
    await wait_until(lambda: len(h.opened) >= opened + 2)
    await h.stored_through(h.last_fake_seq())
    assert h.opened[opened : opened + 2] == [compacting_seq - 1, closed_seq]

    assert await compaction_at(pool, h.agent_id) is None
    assert listener.on(LEADERSHIP_CHANNEL) == []
    assert await h.state() == "idle"
    # the replayed close was not projected: the agent became free once, at the first attach
    await asyncio.sleep(0.3)
    want = {"session_id": str(h.session_id), "agent_id": str(h.agent_id)}
    assert listener.on("agent_free") == [want]
    seqs = [r["seq"] for r in await events_rows(pool, h.agent_id)]
    assert seqs == sorted(set(seqs))
    # one snapshot per attach and no further stream: the replayed, already stored close reads
    # no snapshot
    assert h.opened[opened:] == [compacting_seq - 1, closed_seq]
    assert h.gets[gets:] == ["ready", "ready"]


async def test_peers_view_recorded(harness, pool) -> None:
    members = [
        {
            "instance": "agent-0",
            "url": "http://agent-0:8080",
            "sessions": [{"session_id": "s0", "name": "a0", "cwd": "/w"}],
            "last_seen_at": "2026-10-23T10:00:00Z",
            "missed": 0,
        },
        {
            "instance": "agent-1",
            "url": "http://agent-1:8080",
            "sessions": [],
            "last_seen_at": None,
            "missed": 2,
        },
    ]
    view = {"enabled": True, "self": {"instance": "agent-0", "url": "http://a0"}}
    h = await harness(peers={**view, "members": members})
    await h.start()
    await h.stored_through(h.last_fake_seq())

    async def recorded() -> bool:
        return len((await status_row(pool, h.agent_id))["peers"]) == 2

    await wait_until(recorded)
    assert (await status_row(pool, h.agent_id))["peers"] == members

    # peers are refreshed on a transition into idle; a disabled mesh counts 0 even when the
    # view still lists members
    h.fake.peers = {"enabled": False, "self": None, "members": members}
    h.fake.emit("session_state", {"state": "busy", "since": OLD_SINCE})
    h.fake.emit("session_state", {"state": "ready", "since": OLD_SINCE})

    async def zero() -> bool:
        return (await status_row(pool, h.agent_id))["peers"] == []

    await wait_until(zero)
    assert status.peer_count({"enabled": False}) == 0
    assert status.peer_count({"enabled": False, "members": members}) == 0
    assert status.peer_count({"enabled": True, "members": members}) == 2


# --------------------------------------------------------------------------- attention, bootstrap


def _step(step: str, status: str, message: str | None = None) -> dict[str, Any]:
    return {
        "step": step,
        "status": status,
        "message": message,
        "started_at": "2026-11-01T10:00:00+00:00",
        "finished_at": None if status == "running" else "2026-11-01T10:00:05+00:00",
    }


async def test_attach_seeds_waiting_and_bootstrap_from_snapshot(harness, pool) -> None:
    h = await harness()
    h.fake.set_snapshot_waiting("question", "2026-11-01T10:01:00+00:00")
    h.fake.set_bootstrap_steps(
        [_step("session_dir", "succeeded"), _step("install_plugins", "failed", "boom")]
    )
    await h.start()
    await h.stored_through(h.last_fake_seq())

    row = await status_row(pool, h.agent_id)
    assert row["waiting_reason"] == "question"
    assert row["waiting_since"] == datetime.fromisoformat("2026-11-01T10:01:00+00:00")
    assert row["bootstrap_step"]["step"] == "install_plugins"
    assert row["bootstrap_failure"]["message"] == "boom"

    # a cleared snapshot clears the columns on the next attach
    await h.stop()
    h.fake.set_snapshot_waiting(None)
    h.fake.set_bootstrap_steps([])
    await h.start()

    async def cleared() -> bool:
        r = await status_row(pool, h.agent_id)
        return r["waiting_reason"] is None and r["bootstrap_step"] is None

    await wait_until(cleared)
    row = await status_row(pool, h.agent_id)
    assert row["waiting_since"] is None and row["bootstrap_failure"] is None


async def test_attach_seeds_permission_mode_state_from_snapshot(harness, pool) -> None:
    h = await harness()
    h.fake.set_snapshot_permission_mode("unavailable", "plan")
    await h.start()
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert (row["permission_mode_state"], row["permission_mode_reason"]) == ("unavailable", "plan")

    await h.stop()
    h.fake.set_snapshot_permission_mode(None)
    await h.start()

    async def cleared() -> bool:
        return (await status_row(pool, h.agent_id))["permission_mode_state"] is None

    await wait_until(cleared)
    assert (await status_row(pool, h.agent_id))["permission_mode_reason"] is None


async def test_permission_mode_unavailable_event_projects_and_notifies(
    harness, pool, listener
) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["permission_mode_state"] is None
    mark = len(listener.on("status"))

    h.fake.emit(
        "permission_mode_unavailable", {"reason": "unavailable for this model", "tail": "screen"}
    )
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["permission_mode_state"] == "unavailable"
    assert row["permission_mode_reason"] == "unavailable for this model"
    assert len(listener.on("status")) > mark
    # the event itself is in the stored feed
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT count(*) FROM events WHERE agent_id = %s"
            " AND type = 'permission_mode_unavailable'",
            (h.agent_id,),
        )
        assert (await cur.fetchone())[0] == 1


async def test_waiting_events_project_and_notify(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    mark = len(listener.on("status"))

    h.fake.emit("waiting_started", {"reason": "permission", "since": "2026-11-01T10:02:00+00:00"})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["waiting_reason"] == "permission"
    assert row["waiting_since"] == datetime.fromisoformat("2026-11-01T10:02:00+00:00")
    assert row["state"] == "idle"  # the lifecycle state is untouched
    assert len(listener.on("status")) > mark

    # a reason change is ended(old) then started(new)
    h.fake.emit("waiting_ended", {"reason": "permission"})
    h.fake.emit("waiting_started", {"reason": "dialog", "since": "2026-11-01T10:03:00+00:00"})
    await h.stored_through(h.last_fake_seq())
    assert (await status_row(pool, h.agent_id))["waiting_reason"] == "dialog"

    # an end for a reason that is no longer current does not clear the new one
    h.fake.emit("waiting_ended", {"reason": "permission"})
    h.fake.emit("waiting_ended", {"reason": "dialog"})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["waiting_reason"] is None and row["waiting_since"] is None


async def test_dead_clears_waiting(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("waiting_started", {"reason": "question", "since": OLD_SINCE})
    await h.stored_through(h.last_fake_seq())
    h.fake.emit("session_state", {"state": "failed", "since": OLD_SINCE})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["state"] == "dead" and row["waiting_reason"] is None


async def test_bootstrap_step_events_keep_latest_and_failure(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    h.fake.emit("bootstrap_step", _step("install_plugins", "running"))
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["bootstrap_step"]["status"] == "running"
    assert row["bootstrap_failure"] is None

    long = "x" * 1000
    h.fake.emit("bootstrap_step", _step("install_plugins", "failed", long))
    h.fake.emit("bootstrap_step", _step("render_settings", "running"))
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["bootstrap_step"]["step"] == "render_settings"
    assert row["bootstrap_failure"]["step"] == "install_plugins"
    assert len(row["bootstrap_failure"]["message"]) <= status.BOOTSTRAP_MESSAGE_MAX

    # the same step succeeding later clears the failure
    h.fake.emit("bootstrap_step", _step("install_plugins", "succeeded"))
    await h.stored_through(h.last_fake_seq())
    assert (await status_row(pool, h.agent_id))["bootstrap_failure"] is None


async def background(pool, agent_id: uuid.UUID) -> dict[str, str]:
    return (await status_row(pool, agent_id))["background_subagents"]


async def test_subagent_started_projects_background(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    mark = len(listener.on("status"))

    before = await db_now(pool)
    h.emit_at("subagent_started", T1, {"agent_id": "sa1", "agent_type": "general-purpose"})
    await h.stored_through(h.last_fake_seq())
    stored = await background(pool, h.agent_id)
    assert list(stored) == ["sa1"]
    # S-114 review: stamped with the database clock at ingest, never the wrapper's event time
    assert before <= datetime.fromisoformat(stored["sa1"]) <= await db_now(pool)
    assert len(listener.on("status")) > mark
    assert listener.on(LEADERSHIP_CHANNEL) == []


async def test_subagent_stopped_clears_entry(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.emit_at("subagent_started", T1, {"agent_id": "sa1", "agent_type": "x"})
    h.emit_at("subagent_started", T2, {"agent_id": "sa2", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    assert set(await background(pool, h.agent_id)) == {"sa1", "sa2"}

    h.fake.emit("subagent_stopped", {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    assert set(await background(pool, h.agent_id)) == {"sa2"}


async def test_stop_wakes_leadership_pass(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("subagent_started", {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    h.fake.emit("subagent_stopped", {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    await wait_until(lambda: listener.on(LEADERSHIP_CHANNEL))
    assert listener.on(LEADERSHIP_CHANNEL) == [{"session_id": str(h.session_id)}]


async def test_restart_clears_background_and_wakes_leadership(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("subagent_started", {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    assert set(await background(pool, h.agent_id)) == {"sa1"}
    assert listener.on(LEADERSHIP_CHANNEL) == []

    h.fake.emit(
        "session_state",
        {"state": "idle", "since": T1, "restart": {"count": 1, "resumed": True}},
    )
    await h.stored_through(h.last_fake_seq())
    assert await background(pool, h.agent_id) == {}
    await wait_until(lambda: listener.on(LEADERSHIP_CHANNEL))
    assert listener.on(LEADERSHIP_CHANNEL) == [{"session_id": str(h.session_id)}]


async def test_state_change_without_restart_keeps_background(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("subagent_started", {"agent_id": "sa1", "agent_type": "x"})
    h.fake.emit("session_state", {"state": "busy", "since": T1})
    await h.stored_through(h.last_fake_seq())
    assert set(await background(pool, h.agent_id)) == {"sa1"}


async def test_attach_with_zero_outstanding_clears(harness, pool) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await status.set_background(conn, h.agent_id, "stale", running=True)
    assert set(await background(pool, h.agent_id)) == {"stale"}
    h.fake.set_outstanding_subagents(0)
    await h.start()
    await h.stored_through(h.last_fake_seq())

    async def cleared() -> bool:
        return await background(pool, h.agent_id) == {}

    await wait_until(cleared)


async def test_attach_with_outstanding_keeps_map(harness, pool) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await status.set_background(conn, h.agent_id, "sa1", running=True)
    h.fake.set_outstanding_subagents(1)
    await h.start()
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["state"] == "idle"
    assert set(row["background_subagents"]) == {"sa1"}


# --------------------------------------------------------------------------- pod shutdown


async def stopping_since(pool, agent_id: uuid.UUID) -> datetime | None:
    row = await status_row(pool, agent_id)
    return row["stopping_since"] if row is not None else None


async def test_shutdown_started_sets_stopping(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    assert await stopping_since(pool, h.agent_id) is None
    listener.got.clear()

    h.fake.emit("shutdown_started", {})
    await h.stored_through(h.last_fake_seq())
    assert await stopping_since(pool, h.agent_id) is not None
    want = {"session_id": str(h.session_id)}
    await wait_until(lambda: want in listener.on(LEADERSHIP_CHANNEL))  # the pass reacts at once

    # the handoff is stored as an event like any other and wakes the pass again
    listener.got.clear()
    data = {"turn_id": "t-9", "status": "completed", "final_text": "my handoff"}
    h.fake.emit("shutdown_handoff", data)
    await h.stored_through(h.last_fake_seq())
    rows = await events_rows(pool, h.agent_id)
    assert (rows[-1]["type"], rows[-1]["data"]) == ("shutdown_handoff", data)
    await wait_until(lambda: want in listener.on(LEADERSHIP_CHANNEL))

    # a dropped stream re-attaches to the same (dying) pod: still stopping
    opened = len(h.opened)
    h.fake.drop_streams()
    await wait_until(lambda: len(h.opened) > opened)
    h.fake.emit("assistant_text", {"text": "still the old pod"})
    await h.stored_through(h.last_fake_seq())
    assert await stopping_since(pool, h.agent_id) is not None


async def test_reattach_clears_stopping(harness, pool, listener) -> None:
    # the old pod stops its session (session_closed), the next pod resumes it: the attach to the
    # resumed session clears the mark
    h = await harness()
    await h.start()
    h.fake.emit("shutdown_started", {})
    await h.stored_through(h.last_fake_seq())
    first = await stopping_since(pool, h.agent_id)
    assert first is not None
    await h.stored_through(h.shut_down())
    assert await h.state() == "dead"
    assert await stopping_since(pool, h.agent_id) == first
    listener.got.clear()

    await h.resume()

    async def cleared() -> bool:
        return await stopping_since(pool, h.agent_id) is None

    await wait_until(cleared)
    want = {"session_id": str(h.session_id)}
    await wait_until(lambda: want in listener.on(LEADERSHIP_CHANNEL))


async def test_reattach_to_wrapper_resumed_session_clears_stopping(harness, pool) -> None:
    # the old task re-attaches by itself to the next pod, whose wrapper resumed the session on
    # start (nothing recorded): the stored log ends with the close and the snapshot is live
    h = await harness()
    await h.start()
    h.fake.emit("shutdown_started", {})
    await h.stored_through(h.last_fake_seq())
    assert await stopping_since(pool, h.agent_id) is not None
    await h.stop()
    closed_seq = h.shut_down()
    # the close was stored, but its snapshot was never read (the old pod was already gone)
    await insert_event(
        pool,
        h.session_id,
        h.agent_id,
        wrapper_session_id=h.wrapper_session_id,
        seq=closed_seq,
        type="session_closed",
        data={},
    )
    await h.client.resume_session(h.wrapper_session_id)  # the wrapper's own: nothing recorded
    await h.start()

    async def cleared() -> bool:
        return await stopping_since(pool, h.agent_id) is None

    await wait_until(cleared)


async def test_replayed_shutdown_started_after_resume_does_not_set_stopping(harness, pool) -> None:
    # the ingester was down across the pod shutdown and the resume: the old pod's
    # shutdown_started is replayed after the attach to the next pod and must not mark it
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    await h.stop()
    h.emit_at("shutdown_started", "2020-01-01T00:00:00+00:00")
    h.emit_at("shutdown_handoff", "2020-01-01T00:00:01+00:00", {"final_text": "old"})
    # the killed pod never got to emit session_closed: the log has no close, the next pod resumes
    h.fake.set_session_state("stopped", has_transcript=True)
    await h.resume()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    async def idle() -> bool:
        return await h.state() == "idle"

    await wait_until(idle)
    types = [r["type"] for r in await events_rows(pool, h.agent_id)]
    assert "shutdown_started" in types  # replayed and stored
    assert await stopping_since(pool, h.agent_id) is None


async def test_stopping_mark_older_than_the_pod_grace_is_cleared_on_attach(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("shutdown_started", {})
    await h.stored_through(h.last_fake_seq())
    await h.stop()
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE agent_status SET stopping_since = now() - interval '421 seconds'"
            " WHERE agent_id = %s",
            (h.agent_id,),
        )
    await h.start()

    async def cleared() -> bool:
        return await stopping_since(pool, h.agent_id) is None

    await wait_until(cleared)


async def activity_at(pool, agent_id: uuid.UUID) -> datetime | None:
    return (await status_row(pool, agent_id))["activity_at"]


async def test_tool_events_stamp_activity(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) is None
    # the attach and the idle transition each refresh the peers view and NOTIFY after the events
    # are stored: let those land before counting, or one arrives after the clear
    seen = -1
    while seen != len(listener.got):
        seen = len(listener.got)
        await asyncio.sleep(0.3)
    listener.got.clear()

    h.emit_at("tool_call", T1, {"tool_name": "Bash", "tool_use_id": "u1"})
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) == datetime.fromisoformat(T1)

    h.emit_at("tool_result", T2, {"tool_name": "Bash", "tool_use_id": "u1"})
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) == datetime.fromisoformat(T2)
    assert listener.on("status") == []  # nothing reacts to it: no NOTIFY


async def test_old_tool_event_keeps_activity(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    h.emit_at("tool_call", T2, {"tool_name": "Bash", "tool_use_id": "u1"})
    await h.stored_through(h.last_fake_seq())
    h.emit_at("tool_result", T1, {"tool_name": "Bash", "tool_use_id": "u1"})
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) == datetime.fromisoformat(T2)


async def test_subagent_events_stamp_activity(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    h.emit_at("subagent_started", T1, {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) == datetime.fromisoformat(T1)
    h.emit_at("subagent_stopped", T2, {"agent_id": "sa1", "agent_type": "x"})
    await h.stored_through(h.last_fake_seq())
    assert await activity_at(pool, h.agent_id) == datetime.fromisoformat(T2)
    assert await background(pool, h.agent_id) == {}


# --------------------------------------------------------------------------- auth state (T-225)


async def test_snapshot_auth_failed_stored(harness, pool) -> None:
    h = await harness()
    h.fake.set_snapshot_auth("failed", "revoked")
    await h.start()
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["auth_state"] == "failed"
    assert row["auth_reason"] == "revoked"
    assert row["auth_failed_at"] is not None


async def test_snapshot_unknown_auth_state_is_not_stored(harness, pool) -> None:
    h = await harness()
    h.fake.set_snapshot_auth("CANARY-weird", "x" * 100)
    await h.start()
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert (row["auth_state"], row["auth_reason"], row["auth_failed_at"]) == (None, None, None)


async def test_snapshot_without_auth_clears(harness, pool) -> None:
    h = await harness()
    h.fake.set_snapshot_auth("failed", "revoked")
    await h.start()
    await h.stored_through(h.last_fake_seq())
    await h.stop()
    h.fake.set_snapshot_auth(None)
    await h.start()

    async def cleared() -> bool:
        return (await status_row(pool, h.agent_id))["auth_state"] is None

    await wait_until(cleared)
    row = await status_row(pool, h.agent_id)
    assert (row["auth_reason"], row["auth_failed_at"]) == (None, None)


async def test_auth_failed_event_sets_state_and_notifies(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    assert (await status_row(pool, h.agent_id))["auth_state"] is None
    listener.got.clear()

    h.fake.emit("auth_failed", {"reason": "expired", "tail": "x"})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert (row["auth_state"], row["auth_reason"]) == ("failed", "expired")
    assert row["auth_failed_at"] is not None
    want = {"session_id": str(h.session_id)}
    await wait_until(lambda: want in listener.on(LEADERSHIP_CHANNEL))
    assert listener.on(LEADERSHIP_CHANNEL).count(want) == 1
    # the screen tail is never copied into the status row
    assert "x" not in {str(v) for k, v in row.items() if k.startswith("auth_") and v}


async def test_auth_failed_event_keeps_first_failed_at(harness, pool) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    h.fake.emit("auth_failed", {"reason": "expired"})
    await h.stored_through(h.last_fake_seq())
    first = (await status_row(pool, h.agent_id))["auth_failed_at"]
    assert first is not None
    h.fake.emit("auth_failed", {"reason": "expired again"})
    await h.stored_through(h.last_fake_seq())
    row = await status_row(pool, h.agent_id)
    assert row["auth_failed_at"] == first
    assert row["auth_reason"] == "expired again"


# ------------------------------------------------------------------ envelope projection


async def outbox_rows(pool, agent_id: uuid.UUID) -> list[dict[str, Any]]:
    return await fetch(
        pool, "SELECT * FROM envelope_outbox WHERE agent_id=%s ORDER BY id", (agent_id,)
    )


TEXT = (
    "thinking\n"
    '<chat-send room="!r:x" reply_to="m3" files="a/b.png,c.txt">hello\nworld</chat-send>\n'
    '<chat-react to="m4" key="thumbsup"/>\n'
    "<chat-status>bad</chat-status>\n"
)


async def test_assistant_text_projects_queued_and_invalid_rows(harness, pool, listener) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())

    h.fake.emit("assistant_text", {"text": TEXT, "turn_id": "t-1", "sidechain": False})
    seq = h.last_fake_seq()
    await h.stored_through(seq)

    rows = await outbox_rows(pool, h.agent_id)
    assert [(r["envelope_index"], r["kind"], r["status"]) for r in rows] == [
        (1, "send", "queued"),
        (2, "react", "queued"),
        (3, "send", "invalid"),
    ]
    send, react, bad = rows
    assert (send["room"], send["reply_to"], send["files"], send["body"]) == (
        "!r:x",
        "m3",
        ["a/b.png", "c.txt"],
        "hello\nworld",
    )
    assert (react["reply_to"], react["react_key"], react["body"]) == ("m4", "thumbsup", None)
    assert bad["error_code"] == "parse_error" and bad["error"]
    for r in rows:
        assert r["event_seq"] == seq and r["turn_id"] == "t-1"
        assert r["wrapper_session_id"] == h.wrapper_session_id and r["session_id"] == h.session_id
    await wait_until(lambda: listener.on("envelope_outbox"))
    assert listener.on("envelope_outbox")[0] == {"session_id": str(h.session_id)}


async def test_plain_text_makes_no_rows(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("assistant_text", {"text": "just talking, no tags"})
    await h.stored_through(h.last_fake_seq())
    assert await outbox_rows(pool, h.agent_id) == []


async def test_sidechain_and_subagent_text_not_parsed(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("assistant_text", {"text": TEXT, "sidechain": True})
    h.fake.emit("assistant_text", {"text": TEXT, "agent_id": "sub-1"})
    await h.stored_through(h.last_fake_seq())
    assert await outbox_rows(pool, h.agent_id) == []


async def test_old_wrapper_without_turn_id_or_sidechain(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("assistant_text", {"text": "<chat-send>hi</chat-send>", "agent_id": None})
    await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert len(rows) == 1 and rows[0]["turn_id"] is None and rows[0]["status"] == "queued"


MIXED = TEXT + (
    '<session-send to="platform" handled="41,42" lane="idle">done</session-send>\n'
    '<project-post to="a,b" reply_to="p12" project="proj">pin bumped</project-post>\n'
    "<session-foo>x</session-foo>\n"
)


async def test_mixed_chat_and_hive_rows_have_unique_indices_and_replay_once(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit("assistant_text", {"text": MIXED})
    await h.stored_through(h.last_fake_seq())
    before = await outbox_rows(pool, h.agent_id)
    assert [(r["envelope_index"], r["kind"], r["status"]) for r in before] == [
        (1, "send", "queued"),
        (2, "react", "queued"),
        (4, "session", "queued"),
        (5, "project_post", "queued"),
        (3, "send", "invalid"),
        (6, "session", "invalid"),
    ]
    session, post = before[2], before[3]
    assert (session["target"], session["handled"], session["lane"], session["body"]) == (
        "platform",
        [41, 42],
        "idle",
        "done",
    )
    assert (post["target"], post["reply_to"], post["project"], post["body"]) == (
        "a,b",
        "12",
        "proj",
        "pin bumped",
    )
    await h.stop()
    h.replay_all = True
    await h.start()
    h.fake.emit("assistant_text", {"text": "after"})
    await h.stored_through(h.last_fake_seq())
    assert await outbox_rows(pool, h.agent_id) == before


async def test_non_leader_gets_not_leader_rows_and_queues_agent_send(harness, pool) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET spec = %s WHERE id = %s",
            (Jsonb({"replicas": 3}), h.session_id),
        )
    other = await insert_agent(pool, h.session_id, ordinal=1, ready=True)
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 1, now(), 'start')",
            (h.session_id, other["id"]),
        )
    await h.start()
    h.fake.emit(
        "assistant_text",
        {
            "text": '<session-send to="other">a</session-send>\n<chat-send>b</chat-send>\n'
            '<agent-send to="leader">c</agent-send>\n'
        },
    )
    await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert [(r["kind"], r["status"], r["error_code"]) for r in rows] == [
        ("session", "invalid", "not_leader"),
        ("send", "invalid", "not_leader"),
        ("agent", "queued", None),
    ]
    assert (rows[2]["target"], rows[2]["body"]) == ("leader", "c")


async def test_turn_end_sends_one_idle_notice_for_notify_idle_agent_rows(harness, pool) -> None:
    h = await harness()
    sender = await insert_agent(pool, h.session_id, ordinal=1, pod_name="hive-1", ready=True)
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO messages (session_id, text, status, agent_id, turn_id, channel,"
            " sender_agent_id, sender_slug, notify, envelope_ref)"
            " VALUES (%s, 'x', 'sent', %s, 'turn-n', 'agent', %s, 'hive-1', 'idle', 'a4')",
            (h.session_id, h.agent_id, sender["id"]),
        )
    await h.start()
    record = {"turn_id": "turn-n", "session_id": h.wrapper_session_id, "state": "completed"}
    h.fake.emit("turn_completed", {"record": record})
    h.fake.emit("turn_completed", {"record": record})
    await h.stored_through(h.last_fake_seq())
    notices = await fetch(
        pool,
        "SELECT text, target_agent_id, lane FROM messages WHERE channel = 'session'",
    )
    pod = h.agent["pod_name"]
    assert notices == [
        {
            "text": f'<message-in channel="notice" from="{pod}" for="a4" status="idle"/>\n',
            "target_agent_id": sender["id"],
            "lane": "idle",
        }
    ]


async def test_leader_of_a_hive_queues(harness, pool) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET spec = %s WHERE id = %s",
            (Jsonb({"replicas": 3}), h.session_id),
        )
        await conn.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 1, now(), 'start')",
            (h.session_id, h.agent_id),
        )
    await h.start()
    h.fake.emit("assistant_text", {"text": "<chat-send>hi</chat-send>"})
    await h.stored_through(h.last_fake_seq())
    assert [r["status"] for r in await outbox_rows(pool, h.agent_id)] == ["queued"]


async def test_parse_error_before_valid_envelope_shares_index_space(harness, pool) -> None:
    h = await harness()
    await h.start()
    h.fake.emit(
        "assistant_text",
        {"text": "<chat-status>bad</chat-status>\n<chat-send>ok</chat-send>\n"},
    )
    await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert len(rows) == 2
    assert sorted(r["status"] for r in rows) == ["invalid", "queued"]
    assert len({r["envelope_index"] for r in rows}) == 2


async def test_chat_session_link_to_approvals_page_is_invalid(harness, pool, monkeypatch) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await conn.execute(
            'UPDATE sessions SET spec = spec || \'{"questions": "chat"}\' WHERE id = %s',
            (h.session_id,),
        )
    hosts = Settings(database_url=h.dsn, master_key=MASTER_KEY, chat_link_hosts="lab.example.org")
    monkeypatch.setattr(h, "settings", lambda: hosts)
    await h.start()
    text = (
        "<chat-send>open https://lab.example.org/approvals</chat-send>\n"
        "<chat-send>PR https://github.com/o/r/pull/1</chat-send>\n"
    )
    h.fake.emit("assistant_text", {"text": text, "turn_id": "t-1"})
    await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert [(r["status"], r["error_code"]) for r in rows] == [
        ("invalid", "link_not_allowed"),
        ("queued", None),
    ]


async def test_links_session_chat_send_without_a_lab_page_link_is_invalid(
    harness, pool, monkeypatch
) -> None:
    h = await harness()
    async with pool.connection() as conn:
        await conn.execute(
            'UPDATE sessions SET spec = spec || \'{"questions": "links"}\' WHERE id = %s',
            (h.session_id,),
        )
    hosts = Settings(database_url=h.dsn, master_key=MASTER_KEY, chat_link_hosts="lab.example.org")
    monkeypatch.setattr(h, "settings", lambda: hosts)
    await h.start()
    text = "<chat-send>see https://lab.example.org/sessions/x</chat-send>"
    h.fake.emit("assistant_text", {"text": text, "turn_id": "t-1"})
    await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert [(r["status"], r["error_code"]) for r in rows] == [("invalid", "links_only")]
    assert "one short neutral sentence" in rows[0]["error"]


async def test_invalid_envelope_without_turn_id_warns_and_refuses(harness, pool, caplog) -> None:
    h = await harness()
    await h.start()
    with caplog.at_level("WARNING", logger="agents_orchestrator.ingester.envelopes"):
        h.fake.emit("assistant_text", {"text": "<chat-status>secret body</chat-status>"})
        await h.stored_through(h.last_fake_seq())
    rows = await outbox_rows(pool, h.agent_id)
    assert [(r["status"], r["turn_id"]) for r in rows] == [("invalid", None)]
    warns = [r for r in caplog.records if "without turn_id" in r.getMessage()]
    assert len(warns) == 1
    msg = warns[0].getMessage()
    assert str(h.agent_id) in msg and "parse_error" in msg
    assert "secret body" not in msg

    async def notice_sent() -> bool:
        found = await fetch(pool, "SELECT 1 FROM messages WHERE session_id=%s", (h.session_id,))
        return bool(found)

    # the notice goes out after the event's commit, so last_seq alone does not prove it exists
    await wait_until(notice_sent)
    notices = await fetch(pool, "SELECT text FROM messages WHERE session_id=%s", (h.session_id,))
    [slug] = [
        r["slug"]
        for r in await fetch(pool, "SELECT slug FROM sessions WHERE id=%s", (h.session_id,))
    ]
    assert [n["text"] for n in notices] == [
        f'<message-in channel="notice" from="{slug}" for="a{rows[0]["id"]}"'
        ' status="refused" reason="parse_error"/>\n'
    ]

    # a replay of the same invalid event stores nothing new and sends no second notice
    await h.stop()
    h.replay_all = True
    await h.start()
    await wait_until(lambda: len(h.opened) >= 2)
    # events are processed in order, so the marker proves the replayed invalid event was handled
    h.fake.emit("assistant_text", {"text": "marker"})
    await h.stored_through(h.last_fake_seq())
    after = await fetch(pool, "SELECT id FROM messages WHERE session_id=%s", (h.session_id,))
    assert len(after) == 1
    assert len(await outbox_rows(pool, h.agent_id)) == len(rows)


async def test_invalid_envelope_with_turn_id_does_not_warn(harness, pool, caplog) -> None:
    h = await harness()
    await h.start()
    with caplog.at_level("WARNING", logger="agents_orchestrator.ingester.envelopes"):
        h.fake.emit(
            "assistant_text",
            {"text": "<chat-status>bad</chat-status>", "turn_id": str(uuid.uuid4())},
        )
        await h.stored_through(h.last_fake_seq())
    assert [r["status"] for r in await outbox_rows(pool, h.agent_id)] == ["invalid"]
    assert not [r for r in caplog.records if "without turn_id" in r.getMessage()]


async def test_envelope_relay_crash_is_restarted_with_backoff(pool, dsn, monkeypatch) -> None:
    from agents_orchestrator.ingester import loop as loop_mod
    from agents_orchestrator.settings import Settings

    runs: list[int] = []

    class Flaky:
        def __init__(self, *_a: Any, **_k: Any) -> None:
            pass

        async def run(self, stop: asyncio.Event) -> None:
            runs.append(1)
            if len(runs) == 1:
                raise RuntimeError("db blip")
            await stop.wait()

    monkeypatch.setattr(loop_mod, "EnvelopeRelay", Flaky)
    sleeps: list[float] = []

    async def fast_sleep(delay: float) -> None:
        sleeps.append(delay)
        await asyncio.sleep(0.01)

    settings = Settings(
        database_url=dsn, master_key="k" * 40, chat_url="https://chat.test", chat_token="t"
    )
    ing = Ingester(pool, settings, sleep=fast_sleep)
    stop = asyncio.Event()
    task = asyncio.create_task(ing.run(stop))
    try:
        await wait_until(lambda: len(runs) >= 2)
    finally:
        stop.set()
        await asyncio.wait_for(task, 20)
    assert sleeps and sleeps[0] == ing.backoff_initial


async def delivered_at(pool, message_id: int) -> datetime | None:
    return (await fetch(pool, "SELECT delivered_at FROM messages WHERE id = %s", (message_id,)))[0][
        "delivered_at"
    ]


@pytest.mark.parametrize("message_status", ["dispatching", "sent"])
async def test_prompt_delivered_marks_message(harness, pool, message_status) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    m = await insert_message(pool, h.session_id, status=message_status, agent_id=h.agent_id)

    h.emit_at("prompt_delivered", T1, {"message_id": f"orch-{m['id']}", "lane": "idle"})
    await h.stored_through(h.last_fake_seq())
    assert await delivered_at(pool, m["id"]) == datetime.fromisoformat(T1)

    # a second event for the same message keeps the first value
    h.emit_at("prompt_delivered", T2, {"message_id": f"orch-{m['id']}", "lane": "idle"})
    await h.stored_through(h.last_fake_seq())
    assert await delivered_at(pool, m["id"]) == datetime.fromisoformat(T1)


@pytest.mark.parametrize("foreign", ["not-ours", "orch-abc", "other-session"])
async def test_prompt_delivered_foreign_id_changes_nothing(harness, pool, foreign) -> None:
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    mine = await insert_message(pool, h.session_id, status="sent", agent_id=h.agent_id)
    other_session = (await insert_session(pool))["id"]
    theirs = await insert_message(pool, other_session, status="sent")
    message_id = f"orch-{theirs['id']}" if foreign == "other-session" else foreign

    h.emit_at("prompt_delivered", T1, {"message_id": message_id, "lane": "idle"})
    await h.stored_through(h.last_fake_seq())

    assert await delivered_at(pool, mine["id"]) is None
    assert await delivered_at(pool, theirs["id"]) is None


@pytest.mark.parametrize("new_turn", [True, False])
async def test_prompt_delivered_follows_the_turn_that_took_the_text(
    harness, pool, new_turn
) -> None:
    """Claude ran the typed-in text as a turn of its own (new_turn): the message belongs to that
    turn, so its idle notice and hop count follow it."""
    h = await harness()
    await h.start()
    await h.stored_through(h.last_fake_seq())
    m = await insert_message(
        pool, h.session_id, status="sent", agent_id=h.agent_id, turn_id="turn-running"
    )
    turn_id = "turn-new" if new_turn else "turn-running"
    h.emit_at(
        "prompt_delivered",
        T1,
        {"message_id": f"orch-{m['id']}", "lane": "idle", "turn_id": turn_id, "new_turn": new_turn},
    )
    await h.stored_through(h.last_fake_seq())
    row = (await fetch(pool, "SELECT turn_id FROM messages WHERE id = %s", (m["id"],)))[0]
    assert row["turn_id"] == turn_id


class _AckRig:
    """Dispatcher, fake wrapper and ingester together (the delivery ACK end to end): agent A
    runs a turn, so an idle-lane text targeted at it is typed into that turn (202 queued), and
    agent B is a second agent of the session on its own wrapper session."""

    def __init__(self, h: Harness, pool: Any, dsn: str) -> None:
        self.h, self.pool = h, pool
        self.settings = Settings(
            database_url=dsn,
            master_key=MASTER_KEY,
            wrapper_send_timeout_seconds=0.5,
            ambiguous_settle_seconds=1.0,
            ambiguous_deadline_seconds=2.0,
        )
        from agents_orchestrator.dispatcher import Dispatcher

        self.dispatcher = Dispatcher(pool, self.settings)

        async def no_verify() -> int:
            return 0

        self.dispatcher.verify_pending = no_verify  # the verifier runs only where a test says
        self.running = ""
        self.other = ""

    async def setup(self) -> _AckRig:
        h = self.h
        self.other = (await h.client.create_session("a1", "w")).wrapper_session_id
        await insert_agent(
            self.pool, h.session_id, url=h.fake.base_url, wrapper_session_id=self.other, ready=True
        )
        await h.start()
        self.running = (await h.client.submit_turn(h.wrapper_session_id, "work")).turn_id
        await h.stored_through(h.last_fake_seq())
        return self

    async def message(self, text: str) -> int:
        m = await insert_message(
            self.pool, self.h.session_id, text=text, target_agent_id=self.h.agent_id
        )
        return m["id"]

    async def row(self, mid: int) -> dict[str, Any]:
        return (await fetch(self.pool, "SELECT * FROM messages WHERE id = %s", (mid,)))[0]

    async def send(self, mid: int) -> None:
        """One dispatcher pass: the text is typed into A's running turn, not ACKed yet."""
        await self.dispatcher.drain()
        r = await self.row(mid)
        assert (r["status"], r["turn_id"], r["delivered_at"]) == ("sent", self.running, None)

    async def ack(self, mid: int, session: str | None = None) -> datetime:
        """The wrapper's prompt_delivered for `mid` (default on A), once ingested."""
        env = self.h.fake.deliver_queued(f"orch-{mid}", session or self.h.wrapper_session_id)

        async def projected() -> bool:
            got = await fetch(
                self.pool,
                "SELECT 1 FROM agent_status s JOIN agents a ON a.id = s.agent_id"
                " WHERE a.wrapper_session_id = %s AND s.last_seq >= %s",
                (env["session_id"], env["seq"]),
            )
            return bool(got)

        await wait_until(projected)
        return datetime.fromisoformat(env["ts"])


@pytest_asyncio.fixture
async def ack_rig(harness, pool, dsn) -> AsyncIterator[_AckRig]:
    rig = await _AckRig(await harness(), pool, dsn).setup()
    try:
        yield rig
    finally:
        await rig.dispatcher.aclose()


async def test_queued_send_is_acked_by_its_own_agent(ack_rig) -> None:
    mid = await ack_rig.message("one")
    await ack_rig.send(mid)
    ack_rig.h.fake.queued_message_ids.append(f"orch-{mid}")  # as if B had it typed in too
    await ack_rig.ack(mid, ack_rig.other)  # a late event of another agent (or pod)
    assert (await ack_rig.row(mid))["delivered_at"] is None
    acked_at = await ack_rig.ack(mid)
    assert (await ack_rig.row(mid))["delivered_at"] == acked_at


async def test_acked_ambiguous_send_is_sent_once(ack_rig, pool) -> None:
    """An ambiguous send the wrapper ACKed is carried by no turn's metadata (it was typed into
    the running turn), yet it reached the model: sent, never sent a second time."""
    mid = await ack_rig.message("two")
    ack_rig.h.fake.reset_connection_after_receive()
    await ack_rig.dispatcher.drain()
    ack_rig.h.fake.reset_connection_after_receive(False)
    assert (await ack_rig.row(mid))["status"] == "verifying"
    acked_at = await ack_rig.ack(mid)
    async with pool.connection() as conn:  # past the settle window
        await conn.execute(
            "UPDATE messages SET ambiguous_at = now() - interval '1.5 seconds' WHERE id = %s",
            (mid,),
        )
    from agents_orchestrator.dispatcher.verify import Verifier

    assert await Verifier(pool, ack_rig.settings, WrapperClient).verify_once() == 1
    await ack_rig.dispatcher.drain()
    r = await ack_rig.row(mid)
    assert (r["status"], r["attempts"], r["delivered_at"]) == ("sent", 0, acked_at)
    assert ack_rig.h.fake.queued_messages.count("two") == 1


async def test_retried_message_waits_for_its_own_ack(ack_rig, pool) -> None:
    mid = await ack_rig.message("three")
    await ack_rig.send(mid)
    first_ack = await ack_rig.ack(mid)
    async with pool.connection() as conn:  # the turn was lost; the user retries the message
        await conn.execute(
            "UPDATE messages SET status = 'failed', error = 'lost' WHERE id = %s", (mid,)
        )
        assert await queue.retry_message(conn, mid) is True
    await ack_rig.send(mid)
    assert ack_rig.h.fake.queued_messages.count("three") == 2
    retried_at = await ack_rig.ack(mid)
    assert retried_at > first_ack
    assert (await ack_rig.row(mid))["delivered_at"] == retried_at


# ------------------------------------------- owner DM guard in the ingester (S-252)

OWNER_ROOM = "!owner-dm:example.org"
OTHER_ROOM = "!room:hs"
LAB = "https://lab.example.org"
PROSE = f"S-249 has 3 decisions for you {LAB}/specs/S-249"
LINK = f"S-249 {LAB}/specs/S-249"


async def guarded_ingester(h, monkeypatch, *, bound: str) -> FakeChat:
    """The harness ingester with the chat upstream (a `FakeChat`, the session bound to `bound`)
    and the owner DM guard on."""
    from agents_orchestrator.ingester import loop as loop_mod

    fake = FakeChat("chat-token")
    fake.rooms = [{**fake.rooms[0], "room_id": bound, "bound": True}]
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=fake.app), base_url="http://chat")
    monkeypatch.setattr(loop_mod.forward, "new_client", lambda: client)
    guarded = Settings(
        database_url=h.dsn,
        master_key=MASTER_KEY,
        chat_url="http://chat.test:9001",
        chat_token="chat-token",
        chat_link_hosts="lab.example.org",
        chat_link_owner_rooms=OWNER_ROOM,
    )
    monkeypatch.setattr(h, "settings", lambda: guarded)
    async with h.pool.connection() as conn:
        await conn.execute(
            'UPDATE sessions SET spec = spec || \'{"questions": "tasks"}\' WHERE id = %s',
            (h.session_id,),
        )
    return fake


async def emit_send(h, pool, attrs: str, body: str) -> dict[str, Any]:
    h.fake.emit("assistant_text", {"text": f"<chat-send{attrs}>{body}</chat-send>", "turn_id": "t"})
    await h.stored_through(h.last_fake_seq())
    return (await outbox_rows(pool, h.agent_id))[-1]


async def test_ingester_refuses_reply_to_owner_room_and_file_only_posts(
    harness, pool, monkeypatch
) -> None:
    h = await harness()
    await guarded_ingester(h, monkeypatch, bound=OWNER_ROOM)
    await h.start()
    reply = await emit_send(h, pool, ' reply_to="m1"', PROSE)
    assert (reply["status"], reply["error_code"]) == ("invalid", "links_only")
    files = await emit_send(h, pool, f' room="{OWNER_ROOM}" files="a.png"', "")
    assert (files["status"], files["error_code"]) == ("invalid", "links_only")


async def test_ingester_looks_the_bound_room_up_once_per_stream(harness, pool, monkeypatch) -> None:
    h = await harness()
    fake = await guarded_ingester(h, monkeypatch, bound=OTHER_ROOM)
    await h.start()
    for _ in range(3):
        row = await emit_send(h, pool, "", LINK)
        assert row["status"] == "queued"
    gets = [c for c in fake.calls if c.method == "GET" and c.path.endswith("/rooms")]
    assert len(gets) == 1


async def test_ingester_retries_a_failed_room_lookup_on_the_next_send(
    harness, pool, monkeypatch
) -> None:
    h = await harness()
    fake = await guarded_ingester(h, monkeypatch, bound=OWNER_ROOM)
    fake.refuse("GET /chat/v1/rooms", 503, "chat_unavailable")
    await h.start()
    down = await emit_send(h, pool, "", PROSE)
    assert down["status"] == "queued"  # a single failed lookup stays fail open
    fake.allow("GET /chat/v1/rooms")
    up = await emit_send(h, pool, "", PROSE)
    assert (up["status"], up["error_code"]) == ("invalid", "links_only")
