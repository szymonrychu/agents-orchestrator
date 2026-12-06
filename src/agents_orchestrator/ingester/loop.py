"""The ingester (D5): one SSE subscription per agent session, stored and projected.

`Ingester.run(stop)` keeps one task per agent row with a session, a URL and no `gone_at`,
refreshing that set every `settings.ingest_refresh_seconds`. Each task attaches (snapshot and
peers into `agent_status`), then streams events from `Last-Event-ID = last_seq` of the session,
storing every envelope with `insert_events` and projecting state, context and turns. A dropped
stream reconnects with backoff (1 s doubling to 30 s, reset by a received event).

`session_closed` ends the task only when the wrapper's live snapshot maps to `dead`
(deploy-safe-agent-sessions D3): the wrapper is the authority on whether a session is closed.
On attach, a last stored (non-gap) event `session_closed` with a dead snapshot marks the agent
dead and ends the task. A fresh `session_closed` in the stream is stored but not projected; the
task then reads the snapshot: dead marks the agent dead and ends the task, live returns to
re-attach from the close seq with the backoff reset. Database order cannot decide this: when
the ingester is down across a shutdown and a resume, the close the wrapper emitted before the
resume is stored after it, on the replay.

Re-attach after a resume: `AgentRef` carries `agents.wrapper_resumed_at`, which the reconciler
writes on every successful resume and when it finds the stored session of a dead agent live (the
wrapper resumed it itself on start), so `refresh` restarts the task of a resumed session as it
does for a new one; the marker is a re-attach trigger only. The attach projects the snapshot (a
resumed `ready` becomes `idle` and notifies `agent_free`, so the dispatcher delivers) and
streams from the last stored seq: the wrapper continues seq across a resume, and a replay stops
at a replayed close, so streaming after it reads the resumed events. Replayed events at or below
the last stored seq are never re-projected, so a replayed, already stored close reads no
snapshot.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx
from psycopg_pool import AsyncConnectionPool

from agents_orchestrator.api import chat_core, forward
from agents_orchestrator.db import events, leadership, queue, status
from agents_orchestrator.db.pool import notify
from agents_orchestrator.envelope_outbox.worker import EnvelopeRelay
from agents_orchestrator.ingester import envelopes
from agents_orchestrator.settings import Settings
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper import Envelope, WrapperClient, WrapperError, WrapperUnreachable

_ROOMS_TTL = 30.0

log = logging.getLogger(__name__)

WrapperFactory = Callable[[str, uuid.UUID], WrapperClient]
Sleep = Callable[[float], Awaitable[Any]]

_STATE_MAP = {
    "ready": "idle",
    "busy": "busy",
    "creating": "booting",
    "stopped": "dead",
    "failed": "dead",
    "dead": "dead",
}
_TURN_END = ("turn_completed", "turn_failed")
_COMPACTION = ("compacting", "compacted")
# Tool and subagent events are activity: the quiet clock counts them (agent_status.activity_at).
_ACTIVITY = ("tool_call", "tool_result", "subagent_started", "subagent_stopped")


def map_state(wrapper_state: str | None) -> str:
    """Wrapper public state -> agent_status.state; anything unrecognised is `unknown`."""
    return _STATE_MAP.get(wrapper_state or "", "unknown")


@dataclass(frozen=True)
class AgentRef:
    agent_id: uuid.UUID
    session_id: uuid.UUID
    wrapper_session_id: str
    url: str
    resumed_at: datetime | None


@dataclass(frozen=True)
class _Projected:
    became_idle: bool = False
    closed: bool = False
    refused: list[dict[str, Any]] = field(default_factory=list)


class _AgentStream:
    """The attach/stream/reconnect loop of one agent session."""

    def __init__(self, ingester: Ingester, ref: AgentRef) -> None:
        self.ing = ingester
        self.ref = ref
        self.last_seq = 0
        self._rooms_lookup: chat_core.RoomLookup | None = None
        self._rooms_at = 0.0
        self.delay = ingester.backoff_initial

    async def run(self) -> None:
        client = self.ing.wrapper_factory(self.ref.url, self.ref.session_id)
        try:
            while True:
                try:
                    if await self._attach_and_stream(client):
                        log.info(
                            "agent %s session %s closed",
                            self.ref.agent_id,
                            self.ref.wrapper_session_id,
                        )
                        return
                    log.info("agent %s stream ended; reconnecting", self.ref.agent_id)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # any failure: back off and attach again
                    log.warning("agent %s stream failed: %s", self.ref.agent_id, exc)
                delay = self.delay
                self.delay = min(delay * 2, self.ing.backoff_max)
                await self.ing.sleep(delay)
        finally:
            with contextlib.suppress(Exception):
                await client.aclose()

    # ------------------------------------------------------------------ attach

    async def _attach_and_stream(self, client: WrapperClient) -> bool:
        """Attach, then stream until the stream ends. True when the session is closed."""
        ref = self.ref
        snap = await client.get_session(ref.wrapper_session_id)
        async with self.ing.pool.connection() as conn:
            self.last_seq = await events.last_seq(conn, ref.agent_id, ref.wrapper_session_id)
            stored_closed = await self._stored_closed(conn)
            closed = map_state(snap.state) == "dead" and stored_closed
            state = "dead" if closed else map_state(snap.state)
            change = await status.upsert_status(
                conn,
                ref.agent_id,
                state=state,
                wrapper_idle_since=snap.idle_since,
                context=snap.context.model_dump() if snap.context is not None else None,
                current_turn_id=None if closed else snap.current_turn_id,
                last_seq=self.last_seq,
                waiting=(snap.waiting.reason, snap.waiting.since) if snap.waiting else None,
                permission_mode=(snap.permission_mode_state, snap.permission_mode_reason),
                auth=("failed", (snap.auth_reason or None) and snap.auth_reason[:64])
                if snap.auth_state == "failed"
                else (None, None),
                outstanding_subagents=snap.outstanding_subagents,
                bootstrap=status.bootstrap_from_steps(
                    [st.model_dump(mode="json") for st in snap.bootstrap.steps]
                    if snap.bootstrap
                    else []
                ),
            )
            if change.became_idle:
                await status.notify_agent_free(conn, ref.session_id, ref.agent_id)
            if (
                not closed
                and await self._next_pod(conn, stored_closed)
                and await status.clear_stopping(conn, ref.agent_id)
            ):
                await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        if closed:
            return True
        await self._refresh_peers(client)

        async for env in client.events(ref.wrapper_session_id, self.last_seq):
            self.delay = self.ing.backoff_initial  # a received event resets the backoff
            projected = await self._store(env)
            if projected.became_idle:
                await self._refresh_peers(client)
            if projected.closed:
                return await self._closed(client)
        return False

    async def _closed(self, client: WrapperClient) -> bool:
        """A fresh `session_closed` was stored: the live snapshot decides. True when dead."""
        ref = self.ref
        snap = await client.get_session(ref.wrapper_session_id)
        if map_state(snap.state) != "dead":
            # resumed since the close: re-attach from the close seq
            self.delay = self.ing.backoff_initial
            return False
        async with self.ing.pool.connection() as conn:
            change = await status.set_state(conn, ref.agent_id, "dead")
            if change.changed:
                await status.notify_status(conn, ref.session_id, ref.agent_id)
        return True

    async def _next_pod(self, conn: Any, stored_closed: bool) -> bool:
        """This live attach is to the agent's next pod, not the one that announced its shutdown:
        the stored log ends with the close and the session is live again (resumed since; the
        dying pod never reopens a session), a resume was recorded after the mark, or the mark
        is older than the pod grace. A re-attach to the dying pod keeps it."""
        return stored_closed or await status.stopping_over(
            conn,
            self.ref.agent_id,
            self.ref.resumed_at,
            self.ing.settings.agent_termination_grace_seconds,
        )

    def _predates_resume(self, env: Envelope) -> bool:
        """The event was emitted before the recorded resume, so by a previous pod."""
        resumed_at = self.ref.resumed_at
        if resumed_at is None:
            return False
        try:
            ts = datetime.fromisoformat(env.ts)
        except ValueError:
            return False
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        return ts < resumed_at

    async def _stored_closed(self, conn: Any) -> bool:
        """The last stored event, gaps aside, is `session_closed`."""
        cur = await conn.execute(
            "SELECT type = 'session_closed' FROM events"
            " WHERE agent_id = %s AND wrapper_session_id = %s AND type <> 'gap'"
            " ORDER BY seq DESC LIMIT 1",
            (self.ref.agent_id, self.ref.wrapper_session_id),
        )
        row = await cur.fetchone()
        return row is not None and bool(row[0])

    async def _refresh_peers(self, client: WrapperClient) -> None:
        try:
            view = await client.peers()
        except (WrapperError, WrapperUnreachable) as exc:
            log.warning("agent %s peers view unavailable: %s", self.ref.agent_id, exc)
            return
        async with self.ing.pool.connection() as conn:
            await status.set_peers(conn, self.ref.agent_id, view.model_dump(mode="json"))
            await status.notify_status(conn, self.ref.session_id, self.ref.agent_id)

    # ------------------------------------------------------------------ envelopes

    def _rooms(self) -> chat_core.RoomLookup:
        """The room lookup of this stream's link guard, kept for `_ROOMS_TTL` seconds so a burst
        of events asks the chat upstream once."""
        now = time.monotonic()
        if self._rooms_lookup is None or now - self._rooms_at > _ROOMS_TTL:
            ing = self.ing
            self._rooms_lookup = chat_core.RoomLookup(
                ing.pool, ing.chat_http, ing.settings, self.ref.agent_id
            )
            self._rooms_at = now
        return self._rooms_lookup

    async def _store(self, env: Envelope) -> _Projected:
        ref = self.ref
        fresh = env.seq > self.last_seq
        projected = _Projected()
        link_refused: dict[int, str] = {}
        if fresh and env.type == "assistant_text":
            link_refused = await envelopes.assistant_link_refusals(
                self.ing.pool,
                self.ing.settings,
                ref.session_id,
                ref.agent_id,
                env.data,
                self._rooms(),
            )
        async with self.ing.pool.connection() as conn:
            if env.seq > self.last_seq + 1:
                await events.insert_gap(
                    conn,
                    ref.session_id,
                    ref.agent_id,
                    ref.wrapper_session_id,
                    self.last_seq,
                    env.seq,
                )
            new_id = await events.insert_events(
                conn, ref.session_id, ref.agent_id, ref.wrapper_session_id, [env.model_dump()]
            )
            # a replayed (already stored) or late (below last_seq) event is never re-projected
            if fresh and new_id is not None:
                projected = await self._project(conn, env, link_refused)
            if fresh:
                await status.set_last_seq(conn, ref.agent_id, env.seq)
        if projected.refused:
            # the event's transaction is committed: notices go out after commit
            try:
                async with self.ing.pool.connection() as conn:
                    await envelopes.tell_refused(conn, projected.refused)
            except Exception:
                log.exception(
                    "refusal notice failed after commit agent=%s seq=%s type=%s",
                    ref.agent_id,
                    env.seq,
                    env.type,
                )
        if fresh:
            self.last_seq = env.seq
        return projected

    async def _project(  # noqa: C901, PLR0912, PLR0915
        self, conn: Any, env: Envelope, link_refused: dict[int, str]
    ) -> _Projected:
        ref, data = self.ref, env.data
        if env.type in _ACTIVITY:
            await status.mark_activity(conn, ref.agent_id, env.ts)
        if env.type == "session_state":
            change = await status.set_state(
                conn, ref.agent_id, map_state(data.get("state")), since=data.get("since")
            )
            if change.became_idle:
                await status.notify_agent_free(conn, ref.session_id, ref.agent_id)
            if change.changed:
                await status.notify_status(conn, ref.session_id, ref.agent_id)
            # the wrapper clears its subagent set on a claude restart without a stop event
            if data.get("restart") and await status.clear_background(conn, ref.agent_id):
                await status.notify_status(conn, ref.session_id, ref.agent_id)
                await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
            return _Projected(became_idle=change.became_idle)
        if env.type == "session_closed":
            return _Projected(closed=True)  # not projected: `_closed` reads the snapshot
        if env.type == "context":
            await status.set_context(conn, ref.agent_id, data)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "waiting_started" and data.get("reason"):
            await status.set_waiting(conn, ref.agent_id, str(data["reason"]), data.get("since"))
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "waiting_ended":
            if await status.clear_waiting(conn, ref.agent_id, data.get("reason")):
                await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "permission_mode_unavailable":
            reason = data.get("reason")
            await status.set_permission_mode_unavailable(
                conn, ref.agent_id, None if reason is None else str(reason)
            )
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "auth_failed":
            reason = data.get("reason")
            await status.set_auth_failed(
                conn, ref.agent_id, None if reason is None else str(reason)[:64]
            )
            await status.notify_status(conn, ref.session_id, ref.agent_id)
            await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
        elif env.type == "bootstrap_step":
            await status.apply_bootstrap_step(conn, ref.agent_id, data)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "subagent_started" and isinstance(data.get("agent_id"), str):
            await status.set_background(conn, ref.agent_id, data["agent_id"], running=True)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "subagent_stopped" and isinstance(data.get("agent_id"), str):
            await status.set_background(conn, ref.agent_id, data["agent_id"], running=False)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
            # a leader that was only waiting on its subagents can now be moved
            await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
        elif env.type == "shutdown_started" and not self._predates_resume(env):
            # the pod is stopping: the claim takes nothing more for it, the handoff pass cancels
            # its open handoff row (pod shutdown, T-256). A replay of an older pod's event after
            # the attach to the next pod (ingester down across both) must not mark the new one.
            await status.set_stopping(conn, ref.agent_id)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
            await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
        elif env.type == "shutdown_handoff":
            # stored as an event like any other; the handoff pass reads it
            await notify(conn, leadership.CHANNEL, {"session_id": str(ref.session_id)})
        elif env.type in _COMPACTION:
            # every compaction counts (D2), at the time the wrapper reported it (D3); it is
            # an advisory only and never wakes the leadership pass
            await status.set_compaction(conn, ref.agent_id, env.ts)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "turn_started" and data.get("turn_id"):
            turn_id = str(data["turn_id"])
            await status.upsert_turn(
                conn,
                ref.agent_id,
                turn_id,
                origin=data.get("origin"),
                started_at=env.ts,
                status="running",
            )
            await status.set_current_turn(conn, ref.agent_id, turn_id)
            await status.guard_turn_started(conn, ref.agent_id, data.get("origin"), env.ts)
            await status.notify_status(conn, ref.session_id, ref.agent_id)
        elif env.type == "prompt_delivered":
            # the delivery ACK: the prompt reached the model (a text typed into a running turn
            # waited in claude's queue until now)
            message_id = queue.parse_orch_message_id(data.get("message_id"))
            if message_id is not None:
                turn_id = data.get("turn_id")
                await queue.mark_delivered(
                    conn,
                    ref.session_id,
                    ref.agent_id,
                    message_id,
                    env.ts,
                    turn_id=str(turn_id) if turn_id else None,
                    new_turn=data.get("new_turn") is True,
                )
        elif env.type == "usage":
            tokens = status.billable_tokens(data)
            if tokens > 0:
                await status.guard_add_tokens(conn, ref.agent_id, tokens, env.ts)
        elif env.type == "guard_tripped" and data.get("kind") == "stop_loop":
            await status.guard_mark_stop_loop(conn, ref.agent_id, env.ts)
        elif env.type in _TURN_END:
            record = data.get("record") if isinstance(data.get("record"), dict) else data
            if record.get("turn_id"):
                turn_id = str(record["turn_id"])
                default = "completed" if env.type == "turn_completed" else "failed"
                await status.upsert_turn(
                    conn,
                    ref.agent_id,
                    turn_id,
                    origin=record.get("origin"),
                    started_at=record.get("started_at"),
                    completed_at=record.get("completed_at") or env.ts,
                    status=record.get("state") or default,
                    final_text=record.get("final_text"),
                    usage=record.get("usage"),
                )
                await status.clear_current_turn(conn, ref.agent_id, turn_id)
                await status.notify_status(conn, ref.session_id, ref.agent_id)
                # hive member messages this turn handled with notify="idle" tell their senders
                await queue.notify_idle(conn, ref.agent_id, turn_id)
        elif env.type == "assistant_text":
            refused = await envelopes.project_assistant_text(
                conn,
                session_id=ref.session_id,
                agent_id=ref.agent_id,
                wrapper_session_id=ref.wrapper_session_id,
                event_seq=env.seq,
                data=data,
                link_refused=link_refused,
            )
            return _Projected(refused=refused)
        # user_message and every other type: stored as an events row only
        return _Projected()


class Ingester:
    def __init__(
        self,
        pool: AsyncConnectionPool,
        settings: Settings,
        wrapper_factory: WrapperFactory | None = None,
        *,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
        sleep: Sleep = asyncio.sleep,
        cancel_grace: float = 1.0,
        chat_http: httpx.AsyncClient | None = None,
    ) -> None:
        self.pool = pool
        self.settings = settings
        self.wrapper_factory: WrapperFactory = wrapper_factory or self._default_factory
        self.backoff_initial = backoff_initial
        self.backoff_max = backoff_max
        self.sleep = sleep
        self.cancel_grace = cancel_grace
        # the chat upstream client of the link guard's bound-room lookup; `run` opens one if unset
        self.chat_http = chat_http
        self._tasks: dict[uuid.UUID, tuple[AgentRef, asyncio.Task[None]]] = {}

    def _default_factory(self, url: str, session_id: uuid.UUID) -> WrapperClient:
        return WrapperClient(
            url,
            tokens_for(self.settings, session_id).auth,
            send_timeout=self.settings.wrapper_send_timeout_seconds,
        )

    def agent_ids(self) -> set[uuid.UUID]:
        """Agents that currently have a stream task (running, or ended by session_closed)."""
        return set(self._tasks)

    async def _relay_forever(self, stop: asyncio.Event) -> None:
        """Run the envelope relay, restarting it with backoff when it dies."""
        delay = self.backoff_initial
        while not stop.is_set():
            try:
                await EnvelopeRelay(self.pool, self.settings).run(stop)
                return
            except Exception:
                log.exception("envelope relay died; restarting in %.1f s", delay)
            await self.sleep(delay)
            delay = min(delay * 2, self.backoff_max)

    async def run(self, stop: asyncio.Event) -> None:
        owned = self.chat_http is None
        if owned:
            self.chat_http = forward.new_client()
        relay = asyncio.create_task(self._relay_forever(stop))
        try:
            while not stop.is_set():
                try:
                    await self.refresh()
                except Exception:
                    log.exception("ingester refresh failed")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), self.settings.ingest_refresh_seconds)
        finally:
            relay.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await relay
            await self._cancel(list(self._tasks))
            if owned and self.chat_http is not None:
                http, self.chat_http = self.chat_http, None
                await http.aclose()

    async def _wanted(self) -> dict[uuid.UUID, AgentRef]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT id, session_id, wrapper_session_id, url, wrapper_resumed_at FROM agents"
                " WHERE wrapper_session_id IS NOT NULL AND url IS NOT NULL AND gone_at IS NULL"
            )
            rows = await cur.fetchall()
        return {r[0]: AgentRef(*r) for r in rows}

    async def refresh(self) -> None:
        """Start a task for each new agent, cancel removed ones, restart changed sessions.

        A changed ref is a new session, a moved url or a recorded resume (D3); its task is
        restarted even when it ended on `session_closed`.
        """
        wanted = await self._wanted()
        stale = []
        for agent_id, (ref, task) in self._tasks.items():
            if wanted.get(agent_id) != ref:
                stale.append(agent_id)
            elif task.done() and not task.cancelled() and task.exception() is not None:
                log.error("agent %s stream task died: %s", agent_id, task.exception())
                stale.append(agent_id)
        await self._cancel(stale)
        for agent_id, ref in wanted.items():
            if agent_id not in self._tasks:
                task = asyncio.create_task(_AgentStream(self, ref).run(), name=f"ingest-{agent_id}")
                self._tasks[agent_id] = (ref, task)

    async def _cancel(self, agent_ids: list[uuid.UUID]) -> None:
        """Cancel these agents' tasks and wait for them to end.

        A cancellation can be absorbed (a shielded close swallows it), so a task still running
        after `cancel_grace` is cancelled again rather than wedging refresh or shutdown.
        """
        pending = {self._tasks.pop(a)[1] for a in agent_ids if a in self._tasks}
        while pending:
            for task in pending:
                task.cancel()
            done, pending = await asyncio.wait(pending, timeout=self.cancel_grace)
            for task in done:
                if not task.cancelled() and task.exception() is not None:
                    log.error("ingest task %s ended with %r", task.get_name(), task.exception())
