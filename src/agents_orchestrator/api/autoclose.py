"""Autoclose sweeper: delivers handover notices (voluntary-handover), closes due, inactive and
closing sessions through the discard path, reminds quiet ones (hive-inactivity-limits) and moves
sessions between the weekly usage limits (S-101)."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

import httpx
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from agents_orchestrator import inactivity, runaway, taskboard_client, usage_texts
from agents_orchestrator.api import sessions as sessions_api
from agents_orchestrator.api.scope import scope_of
from agents_orchestrator.api.usage_gate import Breach, UsageSource, UsageWindow
from agents_orchestrator.db import handover, sessions, usage_limits
from agents_orchestrator.settings import SHUTDOWN_MARGIN_SECONDS, Settings

log = logging.getLogger(__name__)

AUTOCLOSE_POLL_SECONDS = 10


@dataclass
class UsageNotices:
    """The owner's usage notice tasks of this process, by (level, weekly window to the minute):
    `pending` until a post succeeds (retried each pass with the same client_key), then `posted`.
    Entries of a window that has reset are dropped."""

    pending: set[tuple[usage_texts.Level, datetime]] = field(default_factory=set)
    posted: set[tuple[usage_texts.Level, datetime]] = field(default_factory=set)
    seeded: bool = False  # `pending` was filled from the sessions' stored states once

    def prune(self, now: datetime) -> None:
        self.pending = {e for e in self.pending if e[1] > now}
        self.posted = {e for e in self.posted if e[1] > now}


async def sweep(
    pool: AsyncConnectionPool, settings: Settings, usage: UsageSource | None = None
) -> None:
    """`sweep_once` every poll until cancelled."""
    notices = UsageNotices()
    while True:
        await sweep_once(pool, settings, usage, notices)
        await asyncio.sleep(AUTOCLOSE_POLL_SECONDS)


async def sweep_once(
    pool: AsyncConnectionPool,
    settings: Settings,
    usage: UsageSource | None,
    notices: UsageNotices,
    *,
    taskboard_transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """One poll, in order: deliver handover notices to new leaders, ask sessions past their
    lifetime to close, release inactivity closes an inbound message or an update answered, ask
    quiet sessions to close, send reminders, park runaways, move usage states, re-ask and arm
    usage closes, discard idle closing sessions once their answer window passed, then post the
    owner's usage notice tasks with no connection held. Each step runs on its own connection and
    a step that fails is logged and skipped: the other steps still run, and the failed one is
    retried next poll. The limits are passed on every poll, so they apply to running sessions."""

    windows = await _usage_windows(usage)

    steps: list[tuple[str, Callable[[AsyncConnection], Awaitable[object]]]] = [
        (
            "deliver_handover",
            lambda conn: handover.deliver_handover(
                conn,
                budget_bytes=settings.handover_transcript_bytes,
                output_chars=settings.handover_output_chars,
                decisions=lambda session_id, slug, projects: taskboard_client.open_decisions(
                    settings, session_id, slug, projects
                ),
                shutdown_hold_seconds=settings.agent_shutdown_notice_seconds
                + settings.agent_shutdown_handoff_seconds
                + SHUTDOWN_MARGIN_SECONDS,
                settings=settings,
            ),
        ),
        (
            "ask_autoclose",
            lambda conn: sessions.ask_autoclose(
                conn, settings.inactivity_handoff_seconds, _autoclose_notice(settings)
            ),
        ),
        ("release_inactive_close", sessions.release_inactive_close),
        (
            "close_inactive",
            lambda conn: sessions.close_inactive(
                conn,
                settings.inactivity_close_seconds,
                settings.inactivity_handoff_seconds,
                _close_notice(settings),
            ),
        ),
        (
            "remind_inactive",
            lambda conn: sessions.remind_inactive(
                conn, settings.inactivity_reminder_seconds, _reminder_notice(settings)
            ),
        ),
        ("park_runaway", lambda conn: sessions.park_breaching(conn, _decide(settings))),
        ("interrupt_parked", sessions.interrupt_parked),
        ("notify_parked", lambda conn: _notify_parked(conn, settings)),
        ("usage_seed", lambda conn: _seed_notices(conn, notices)),
        ("usage", lambda conn: _usage(conn, settings, windows, notices)),
        ("usage_reassert", usage_limits.reassert_closes),
        (
            "usage_deadlines",
            lambda conn: usage_limits.arm_deadlines(
                conn, settings.usage_hard_handoff_seconds, settings.usage_hard_ack_timeout_seconds
            ),
        ),
        ("discard_idle", lambda conn: sessions.discard_idle(conn, settings.close_grace_seconds)),
    ]
    for name, step in steps:
        try:
            async with pool.connection() as conn:
                await step(conn)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("autoclose step %s failed; retrying next poll", name)
    try:
        await _post_usage_notices(settings, notices, taskboard_transport)
    except Exception:
        log.exception("usage notice tasks not posted; retrying next poll")


async def _usage_windows(usage: UsageSource | None) -> dict[str, UsageWindow] | None:
    """The usage windows, fetched once per pass before any pool connection is taken (the read
    waits on HTTP); unreadable means unknown."""
    if usage is None:
        return None
    try:
        return await usage.current()
    except Exception:
        log.exception("usage windows not read; retrying next poll")
        return None


async def _seed_notices(conn: AsyncConnection, notices: UsageNotices) -> None:
    """After a start, mark the owner notice task of each window the sessions are soft or hard in
    pending: a task whose post was lost with the previous process is posted again, and the
    taskboard dedupes by client_key those already there. Once per process."""
    if notices.seeded:
        return
    for level, resets_at in await usage_limits.stored_notice_windows(conn):
        entry = (level, usage_texts.window_of(resets_at))
        if entry not in notices.posted:
            notices.pending.add(entry)
    notices.seeded = True


async def _usage(
    conn: AsyncConnection,
    settings: Settings,
    windows: dict[str, UsageWindow] | None,
    notices: UsageNotices,
) -> None:
    """Move usage states from the windows (fetched once per pass) and mark the owner's notice
    task of each level a session moved to pending, one per weekly window."""
    transitions = await usage_limits.apply_states(
        conn,
        windows,
        settings.usage_quota_default,
        datetime.now(UTC),
        _usage_notice(settings),
    )
    for t in transitions:
        if t.level is not None:
            entry = (t.level, usage_texts.window_of(t.resets_at))
            if entry not in notices.posted:
                notices.pending.add(entry)


async def _post_usage_notices(
    settings: Settings, notices: UsageNotices, transport: httpx.AsyncBaseTransport | None
) -> None:
    """Post each pending owner notice task of a window not yet reset; a failed post stays
    pending."""
    notices.prune(datetime.now(UTC))
    if not settings.taskboard_available or not settings.credential_notice_project:
        return
    for level, resets_at in sorted(notices.pending):
        posted = await taskboard_client.post_notice(
            settings,
            usage_texts.client_key(level, resets_at),
            usage_texts.task_title(level, resets_at),
            usage_texts.task_body(level, resets_at),
            label=usage_texts.TASK_LABEL,
            transport=transport,
        )
        if posted:
            notices.pending.discard((level, resets_at))
            notices.posted.add((level, resets_at))
        else:
            log.warning("usage %s notice task not posted; retrying next poll", level)


def _usage_notice(settings: Settings) -> usage_limits.Compose:
    def compose(session: usage_limits.Active, breach: Breach | None, resets_at: datetime) -> str:
        if breach is None:
            return usage_texts.lifted_text(resets_at)
        if breach.code == "usage_soft_quota":
            return usage_texts.soft_text(
                breach.percent,
                breach.limit,
                breach.resets_at,
            )
        return usage_texts.hard_text(
            breach.percent, breach.limit, breach.resets_at, settings.usage_hard_handoff_seconds
        )

    return compose


def _reminder_notice(settings: Settings) -> Callable[[sessions.Session, datetime, int], str]:
    def compose(session: sessions.Session, last_update: datetime, pods: int) -> str:
        return inactivity.reminder_text(
            last_update=last_update,
            now=datetime.now(UTC),
            limits=inactivity.effective(session.spec, settings),
            pods=pods,
            chat=settings.chat_available,
            taskboard=settings.taskboard_available,
        )

    return compose


def _close_notice(settings: Settings) -> Callable[[sessions.Session, datetime, datetime], str]:
    def compose(session: sessions.Session, last_update: datetime, deadline: datetime) -> str:
        if session.close_requested_at is None:
            raise ValueError(f"session {session.id} has no close request to compose a notice for")
        return inactivity.close_text(
            quiet_seconds=int((session.close_requested_at - last_update).total_seconds()),
            deadline=deadline,
            grace_seconds=settings.close_grace_seconds,
            chat=settings.chat_available,
            taskboard=settings.taskboard_available,
            workdir_saved=sessions_api.session_backup(session, settings).workdir,
        )

    return compose


def _autoclose_notice(settings: Settings) -> Callable[[sessions.Session, datetime], str]:
    def compose(session: sessions.Session, deadline: datetime) -> str:
        after = session.spec.autoclose_after_seconds
        if after is None:
            raise ValueError(f"session {session.id} has no autoclose lifetime to compose a notice")
        return inactivity.autoclose_text(
            after_seconds=after,
            deadline=deadline,
            grace_seconds=settings.close_grace_seconds,
            chat=settings.chat_available,
            taskboard=settings.taskboard_available,
            workdir_saved=sessions_api.session_backup(session, settings).workdir,
        )

    return compose


def _decide(
    settings: Settings,
) -> Callable[[sessions.Session, list[runaway.AgentWindow]], tuple[runaway.Breach, str] | None]:
    def decide(
        session: sessions.Session, windows: list[runaway.AgentWindow]
    ) -> tuple[runaway.Breach, str] | None:
        b = runaway.breach(runaway.effective(session.spec, settings), windows)
        return None if b is None else (b, runaway.parked_notice(b))

    return decide


def _stored_breach(session: sessions.Session) -> runaway.Breach | None:
    detail = session.parked_detail
    if not detail or session.parked_reason not in ("stop_loop", "tokens", "turns"):
        return None
    try:
        at = detail["window_at"]
        return runaway.Breach(
            session.parked_reason,  # type: ignore[arg-type]
            uuid.UUID(detail["agent_id"]),
            str(detail["pod"]),
            int(detail["value"]),
            int(detail["limit"]),
            datetime.fromisoformat(at) if at else None,
        )
    except (KeyError, TypeError, ValueError):
        return None


async def _notify_parked(conn: AsyncConnection, settings: Settings) -> None:
    """Post the owner notice task of each park not yet announced. No transaction is held across
    the HTTP call; a failed post is retried next poll."""
    if not settings.taskboard_available:
        return
    async with conn.transaction():
        pending = await sessions.unnotified_parks(conn)
    for session in pending:
        if session.parked_at is None:
            continue
        b = _stored_breach(session)
        if b is None:
            log.warning("parked session %s has no readable park detail; generic notice", session.id)
            title = f"Session {session.slug} parked by the runaway guard"
            body = (
                f"- Session: {session.id} ({session.slug})\n"
                "- Park detail unreadable; see the session."
            )
        else:
            title = runaway.task_title(session.slug, b)
            body = runaway.task_body(
                session_id=session.id,
                slug=session.slug,
                preset_name=session.preset_name,
                b=b,
                limits=runaway.effective(session.spec, settings),
            )
        ok = await taskboard_client.create_notice_task(
            settings,
            session.id,
            session.slug,
            scope_of(session, leader=True),
            title=title,
            body=body,
            client_key=runaway.client_key(session.id, session.parked_at),
        )
        if not ok:
            log.warning("owner notice for parked session %s not posted; retrying", session.id)
            continue
        async with conn.transaction():
            await sessions.mark_park_notified(conn, session.id, session.parked_at)
        log.info("owner notice posted for parked session %s", session.id)
