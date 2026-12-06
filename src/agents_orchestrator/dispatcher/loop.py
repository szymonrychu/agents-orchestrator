"""Dispatcher loop: leadership, claim, send, map the outcome, run commands, verify stale rows.

The dispatcher never writes agent_status (free_since moves only through the ingester) and never
re-sends an ambiguous or stale turn: those go to `verifying` and the verifier decides (D24).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from psycopg_pool import AsyncConnectionPool

from agents_orchestrator import credential
from agents_orchestrator.api.session_limits import may_message
from agents_orchestrator.db import (
    chat_activity,
    leadership,
    project_posts,
    queue,
    session_messaging,
)
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.db.pool import listen
from agents_orchestrator.dispatcher import handoff, hive
from agents_orchestrator.dispatcher.session_frame import (
    agent_message,
    frame,
    project_post,
    relay_notice,
)
from agents_orchestrator.dispatcher.verify import Verifier, session_max_attempts
from agents_orchestrator.settings import Settings
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper.client import WrapperClient
from agents_orchestrator.wrapper.models import (
    Ambiguous,
    Busy,
    ConfigError,
    DialogOpen,
    Gone,
    Rejected,
    TurnAccepted,
    Unavailable,
)

log = logging.getLogger(__name__)

MAX_IN_FLIGHT = 8
CHANNELS = ("agent_free", "message_queued", leadership.CHANNEL, leadership.LEADER_CHANGED_CHANNEL)
COMMAND_KINDS = ("interrupt", "compact", "clear")
HANDOFF_INTERVAL_SECONDS = 5
#: How often the dispatcher prunes `chat_activity` (with the stuck-row watchdog).
CHAT_PRUNE_SECONDS = 3600


class Dispatcher:
    def __init__(self, pool: AsyncConnectionPool, settings: Settings) -> None:
        self.pool = pool
        self.settings = settings
        self._credential_held = False
        self._http: httpx.AsyncClient | None = None
        self.verifier = Verifier(pool, settings, self._wrapper)
        self.hive = hive.HiveState()
        self._push_wake = asyncio.Event()
        self._pass_policy = leadership.PassPolicy.from_settings(settings)
        self._handoff_policy = handoff.HandoffPolicy.from_settings(settings)
        self._handoff_at: float | None = None
        self._chat_pruned_at: float | None = None
        self._inflight = handoff.inflight_fetcher(
            self._client, float(settings.handoff_inflight_timeout_seconds)
        )

    # ------------------------------------------------------------------ lifecycle

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    def _wrapper(self, url: str, token: str) -> WrapperClient:
        """A client on the shared connection pool (aclose leaves the pool open)."""
        if self._http is None:
            self._http = httpx.AsyncClient()
        return WrapperClient(
            url,
            token,
            http=self._http,
            send_timeout=self.settings.wrapper_send_timeout_seconds,
        )

    def _client(self, session_id: Any, url: str) -> WrapperClient:
        return self._wrapper(url, tokens_for(self.settings, session_id).auth)

    async def run(self, stop: asyncio.Event) -> None:
        wake = asyncio.Event()

        async def listener() -> None:
            async for channel, _payload in listen(self.pool.conninfo, CHANNELS):
                wake.set()
                if channel == leadership.LEADER_CHANGED_CHANNEL:
                    self._push_wake.set()

        listener_task = asyncio.create_task(listener())
        push_task = asyncio.create_task(self._push_loop(stop))
        stop_wait = asyncio.create_task(stop.wait())
        try:
            while not stop.is_set():
                wake.clear()
                try:
                    await self.drain()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("dispatcher drain failed")
                wake_wait = asyncio.create_task(wake.wait())
                try:
                    await asyncio.wait(
                        {wake_wait, stop_wait},
                        timeout=self.settings.dispatch_poll_seconds,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    wake_wait.cancel()
        finally:
            listener_task.cancel()
            push_task.cancel()
            stop_wait.cancel()
            for task in (listener_task, push_task):
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await self.aclose()

    async def _push_loop(self, stop: asyncio.Event) -> None:
        """Hive state pushes: their own task, so a slow wrapper never delays drain.

        Wakes on `leader_changed` (from any dispatcher), after a local leader change and every
        PUSH_INTERVAL_SECONDS; `push_once` throttles each session itself.
        """
        while not stop.is_set():
            self._push_wake.clear()
            try:
                await hive.push_once(self.pool, self.settings, self._client, self.hive)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("hive push failed")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._push_wake.wait(), hive.PUSH_INTERVAL_SECONDS)

    # ------------------------------------------------------------------ one wake

    async def drain(self) -> None:
        await self._drain_leadership()
        await self._drain_messages()
        await self._drain_commands()
        async with self.pool.connection() as conn:
            await queue.verify_stale_dispatching(conn, self.settings.dispatching_stale_seconds)
        await self.verify_pending()

    async def _drain_leadership(self) -> None:
        """Run the leadership pass for every hive session that needs one (D7).

        Before the claims, so a message claimed on this wake already sees the new leader. One
        failing session is logged and never holds up the others or the message drain. A pass
        may have decided a request without a leader change (a rejection), so the push loop is
        woken after any pass: the requester learns the outcome (D6).

        The candidates read opens a transaction on the pooled connection; it is committed before
        the passes so each pass's own transaction is the outermost one and commits when the pass
        returns. Left open, a pass would be a savepoint inside it and commit only when the
        connection is released, after the wake: the push loop would read the request as still
        queued and the requester's note would wait for the next timer tick.
        """
        async with self.pool.connection() as conn:
            candidates = await leadership.leadership_candidates(conn)
            await conn.commit()
            for session_id in candidates:
                try:
                    change = await leadership.leadership_pass(conn, session_id, self._pass_policy)
                except Exception:
                    log.exception("leadership pass for session %s failed", session_id)
                    continue
                self._push_wake.set()
                if change is not None:
                    log.info(
                        "session %s leader %s epoch %s (%s)",
                        session_id,
                        change.agent_id,
                        change.epoch,
                        change.reason,
                    )
            await self._drain_handoffs(conn)

    async def _drain_handoffs(self, conn: Any) -> None:  # noqa: C901
        """Right after the leadership passes: the context-pressure handoff pass for every session
        with a limit subject or an open row (`handoff.handoff_sessions`), at most once per
        HANDOFF_INTERVAL_SECONDS. One failing session is logged and never holds up the others;
        any transition wakes the push loop, so the changed pressure policy goes out at once.
        Then the user's taskboard notices of new escalations (`handoff.notify_escalations`)."""
        now = time.monotonic()
        if self._handoff_at is not None and now - self._handoff_at < HANDOFF_INTERVAL_SECONDS:
            return
        self._handoff_at = now
        try:
            sessions = await handoff.handoff_sessions(conn)
            await conn.commit()
        except Exception:
            log.exception("handoff session list failed")  # never holds up the message drain
            await conn.rollback()
            return
        for session_id in sessions:
            try:
                moved = await handoff.handoff_pass(
                    conn,
                    session_id,
                    self._handoff_policy,
                    self.settings,
                    self._inflight,
                    steering=self.hive.steering,
                )
            except Exception:
                log.exception("handoff pass for session %s failed", session_id)
                continue
            if moved:
                self._push_wake.set()
                log.info("session %s handoff: %s", session_id, ", ".join(moved))
        try:
            notified = await handoff.notify_escalations(conn, self.settings)
            if notified:
                log.info("handoff escalation notices: %s", ", ".join(notified))
        except Exception:
            log.exception("handoff escalation notices failed")  # retried on the next drain
            await conn.rollback()
        try:
            # reports a stuck row; for a stuck move it wakes the leadership pass or records a
            # nudge on the row that the next pressure push carries (decision 1026)
            await handoff.watchdog(conn, self.settings, fetch=self._inflight)
            if self._chat_pruned_at is None or now - self._chat_pruned_at >= CHAT_PRUNE_SECONDS:
                self._chat_pruned_at = now
                async with conn.transaction():
                    pruned = await chat_activity.prune(conn)
                if pruned:
                    log.info("chat_activity: pruned %s old rows", pruned)
        except Exception:
            log.exception("handoff watchdog failed")  # retried on the next drain
            await conn.rollback()

    async def verify_pending(self) -> int:
        """Check verifying messages against their wrappers, once per wake and poll (D24)."""
        return await self.verifier.verify_once()

    def _credential_expired(self) -> bool:
        """True from the credential end on: claims are held, messages stay queued. One log
        line per transition; only the ISO end date is logged."""
        s = self.settings
        ph = credential.phase(
            datetime.now(UTC),
            s.claude_credential_expires_at,
            s.credential_warn_days,
            s.credential_refuse_hours,
        )
        expired = ph == "expired"
        if expired != self._credential_held:
            self._credential_held = expired
            if expired:
                log.warning(
                    "claude credential expired at %s: claims held",
                    s.claude_credential_expires_at.isoformat(),
                )
            else:
                log.info("claude credential no longer expired: claims resume")
        return expired

    async def _drain_messages(self) -> None:
        if self._credential_expired():
            return
        slots = asyncio.Semaphore(MAX_IN_FLIGHT)
        tasks: set[asyncio.Task[None]] = set()
        try:
            while True:
                await slots.acquire()
                try:
                    async with self.pool.connection() as conn:
                        claim = await queue.claim_and_pick(conn)
                        if claim is not None:
                            # loaded here, in claim order, so the sends keep their order
                            claim = dataclasses.replace(
                                claim,
                                attachments=tuple(
                                    await queue.message_attachments(conn, claim.message_id)
                                ),
                            )
                except BaseException:
                    slots.release()
                    raise
                if claim is None:
                    slots.release()
                    break
                task = asyncio.create_task(self._guarded_send(claim, slots))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
        finally:
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

    async def _guarded_send(self, claim: queue.Claim, slots: asyncio.Semaphore) -> None:
        try:
            await self._send(claim)
        except Exception:
            # The row stays dispatching; verify_stale_dispatching moves it to verifying (D24).
            log.exception("send of message %s failed unexpectedly", claim.message_id)
        finally:
            slots.release()

    # ------------------------------------------------------------------ one send

    async def _heartbeat(self, message_id: int) -> None:
        while True:
            await asyncio.sleep(self.settings.dispatching_heartbeat_seconds)
            async with self.pool.connection() as conn:
                await queue.heartbeat_dispatching(conn, message_id)

    async def _still_in_scope(
        self, conn: Any, claim: queue.Claim, room: project_posts.ProjectMark | None
    ) -> bool:
        """Delivery-time scope re-check of a session message (T-120): a room post only reaches a
        session that still belongs to the post's project, a peer message only while
        `may_message` still holds. A revoke or move thus drops what was queued before it."""
        receiver = await sessions_repo.get(conn, claim.session_id)
        sender_row = await queue._one(
            conn, "SELECT sender_session_id FROM messages WHERE id = %s", (claim.message_id,)
        )
        if receiver is None or sender_row is None or sender_row["sender_session_id"] is None:
            return True
        if room is not None:
            return room.project in receiver.projects
        sender = await sessions_repo.get(conn, sender_row["sender_session_id"])
        return sender is None or await may_message(conn, sender, receiver, self.settings)

    async def _send(self, claim: queue.Claim) -> None:  # noqa: C901, PLR0912, PLR0915
        s = self.settings
        if not claim.agent_url:
            outcome: Any = Unavailable("agent has no url")
        else:
            client = self._client(claim.session_id, claim.agent_url)
            text = claim.text
            metadata: dict[str, Any] = {
                "orch_message_id": claim.message_id,
                "orch_attempt": claim.attempts + 1,
            }
            if claim.channel == "agent" and claim.sender_slug is not None:
                # a hive member message: framed by its sender pod, no scope re-check (same hive)
                text = agent_message(claim.text, claim.sender_slug, claim.message_id)
                metadata["orch_sender_agent"] = claim.sender_slug
            elif claim.sender_slug is not None:
                async with self.pool.connection() as conn:
                    mark = await session_messaging.relay_mark(conn, claim.message_id)
                    room = (
                        await project_posts.project_mark(conn, claim.message_id)
                        if mark is None
                        else None
                    )
                    receiver = (
                        await sessions_repo.get(conn, claim.session_id)
                        if mark is not None
                        else None
                    )
                    if mark is None and not await self._still_in_scope(conn, claim, room):
                        await queue.release_agent(
                            conn,
                            claim.agent_id,
                            claim.previous_dispatched_at,
                            claimed_at=claim.dispatched_at,
                        )
                        await queue.fail_message(conn, claim.message_id, "project_revoked")
                        return
                if room is not None:
                    text = project_post(
                        claim.text,
                        claim.sender_slug,
                        claim.message_id,
                        room.project,
                        room.post_id,
                        room.reply_to,
                    )
                elif mark is None:
                    text = frame(claim.text, claim.sender_slug, claim.message_id)
                else:
                    text = relay_notice(
                        claim.text,
                        claim.sender_slug,
                        claim.message_id,
                        mark.send_id,
                        mark.room_id,
                        links=receiver is not None and receiver.spec.questions == "links",
                    )
                metadata["orch_sender_session"] = claim.sender_slug
            # The stable id names the attachment dir and comes back in the wrapper's
            # prompt_delivered event (the delivery ACK).
            message_id = queue.orch_message_id(claim.message_id)
            attachments = claim.attachments
            if attachments:
                # The wrapper writes the files under .attachments/<message_id>/; a re-send
                # overwrites the same paths.
                paths = ", ".join(f".attachments/{message_id}/{a.name}" for a in attachments)
                text += (
                    "\n\nAttached files (paths relative to your working directory; Read each"
                    f" one): {paths}"
                )
            heartbeat = asyncio.create_task(self._heartbeat(claim.message_id))
            try:
                outcome = await client.submit_turn(
                    claim.wrapper_session_id,
                    text,
                    metadata,
                    claim.lane,
                    message_id,
                    None,
                    attachments,
                )
            finally:
                heartbeat.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await heartbeat

        async with self.pool.connection() as conn:
            mid = claim.message_id
            if isinstance(outcome, TurnAccepted):
                await queue.mark_sent(conn, mid, outcome.turn_id, delivered=not outcome.queued)
                return
            if isinstance(outcome, Ambiguous):
                # The turn may be running: keep the reservation, never re-send here.
                await queue.mark_verifying(conn, mid, "ambiguous")
                return
            await queue.release_agent(
                conn, claim.agent_id, claim.previous_dispatched_at, claimed_at=claim.dispatched_at
            )
            if isinstance(outcome, Busy | DialogOpen):
                await queue.requeue(conn, mid, s.live_retry_delay_seconds)
            elif isinstance(outcome, ConfigError):
                await queue.fail_message(conn, mid, "config_error")
            elif isinstance(outcome, Rejected):
                await queue.fail_message(conn, mid, "rejected")
            elif isinstance(outcome, Unavailable | Gone):
                max_attempts = await session_max_attempts(conn, claim.session_id)
                error = "session_gone" if isinstance(outcome, Gone) else "unavailable"
                await queue.record_failure(
                    conn,
                    mid,
                    error,
                    max_attempts,
                    s.retry_backoff_base_seconds,
                    s.retry_backoff_max_seconds,
                )
                if isinstance(outcome, Gone):
                    await queue.enqueue_command(conn, claim.agent_id, "rebootstrap")
            else:  # pragma: no cover - SubmitOutcome is exhaustive
                log.error("unmapped outcome %r for message %s", outcome, mid)

    # ------------------------------------------------------------------ commands

    async def _drain_commands(self) -> None:
        while True:
            async with self.pool.connection() as conn:
                cmd = await queue.claim_command(conn, COMMAND_KINDS)
            if cmd is None:
                return
            status, result = await self._run_command(cmd)
            async with self.pool.connection() as conn:
                await queue.complete_command(conn, cmd.id, status, result)

    async def _run_command(self, cmd: queue.Command) -> tuple[str, dict[str, Any]]:
        if not cmd.agent_url or not cmd.wrapper_session_id:
            return "failed", {"error": "agent has no session"}
        client = self._client(cmd.session_id, cmd.agent_url)
        try:
            if cmd.kind == "interrupt":
                response = await client.interrupt(cmd.wrapper_session_id)
            else:
                response = await client.command(cmd.wrapper_session_id, cmd.kind)
        except Exception as exc:
            return "failed", {"error": f"{type(exc).__name__}: {exc}"}
        return "done", {"response": response}
