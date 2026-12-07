"""Session event hooks (S-215): a session's own prompt, queued into it as a `hook` notice when an
event happens. The orchestrator is the only writer of `session_hooks`.

Firing is safe across api replicas: a time hook is claimed by an update guarded on the
`next_fire_at` the sweep read, a usage hook by the guarded `armed` flip, an event hook by the
statement that matches it; each claimed row is delivered in the claim's transaction. A hook whose
session is no longer desired `active` never fires; the purge deletes it with the session row.

A `fresh_start` hook (S-271) outlives its owner. When it is due and its owner is gone (deleting or
purged), `Start` creates a session from the owner's preset and project (slug `Owner.wake_slug`,
adopted when it exists) and a guarded update moves the hook into it before the claim, so the
usual claim delivers it there once, however many replicas fire it.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.db import queue
from agents_orchestrator.spec import SLUG_MAX

log = logging.getLogger(__name__)

Kind = Literal[
    "at", "every", "usage", "session_stopped", "spec_created", "spec_updated", "decision_answered",
    "task_updated",
]  # fmt: skip
EventKind = Literal["spec_created", "spec_updated", "decision_answered", "task_updated"]
# The `detail`s of a taskboard task_updated event a hook fires on (it sends exactly one of status,
# assignee, comment or fields).
TASK_HOOK_DETAILS = ("status", "assignee", "comment")
Metric = Literal["seven_day", "five_hour"]
METRICS: tuple[Metric, ...] = ("seven_day", "five_hour")
NOTICE = "hook"
MAX_PER_SESSION = 20
MAX_AHEAD = timedelta(days=366)
_DUE_BATCH = 200

# The request fields each kind takes besides `kind` and `prompt`: (required, allowed).
FIELDS: dict[str, tuple[frozenset[str], frozenset[str]]] = {
    "at": (frozenset({"at"}), frozenset({"at"})),
    "every": (
        frozenset({"interval_seconds"}),
        frozenset({"interval_seconds", "start_at", "count"}),
    ),
    "usage": (
        frozenset({"metric", "threshold_pct"}),
        frozenset({"metric", "threshold_pct", "once"}),
    ),
    "session_stopped": (frozenset({"session"}), frozenset({"session"})),
    "spec_created": (frozenset(), frozenset({"project", "once"})),
    "spec_updated": (frozenset(), frozenset({"spec", "project", "by_user", "once"})),
    "decision_answered": (frozenset(), frozenset({"task", "project", "once"})),
    "task_updated": (frozenset(), frozenset({"task", "project", "by_user", "once"})),
}


class TooManyHooks(Exception):
    pass


class Reading(Protocol):
    """A usage window reading (`api.usage_gate.UsageWindow`)."""

    percent: float
    stale: bool


@dataclass(frozen=True)
class NewHook:
    kind: str
    prompt: str
    project: str | None = None
    target_session_id: uuid.UUID | None = None
    deliver_to_session_id: uuid.UUID | None = None
    spec_key: str | None = None
    task_key: str | None = None
    metric: str | None = None
    threshold_pct: int | None = None
    interval_seconds: int | None = None
    next_fire_at: datetime | None = None
    remaining_count: int | None = None
    by_user: bool = True
    once: bool = False
    fresh_start: bool = False


@dataclass(frozen=True)
class Hook:
    id: int
    session_id: uuid.UUID | None
    kind: str
    prompt: str
    project: str | None
    target_session_id: uuid.UUID | None
    target_slug: str | None
    deliver_to_session_id: uuid.UUID | None
    deliver_to_slug: str | None
    spec_key: str | None
    task_key: str | None
    metric: str | None
    threshold_pct: int | None
    armed: bool
    interval_seconds: int | None
    next_fire_at: datetime | None
    remaining_count: int | None
    by_user: bool
    once: bool
    fresh_start: bool
    fire_count: int
    last_fired_at: datetime | None
    created_at: datetime


@dataclass(frozen=True)
class Owner:
    """The snapshot of a fresh_start hook's gone owner that its new session starts from."""

    hook_id: int
    session_id: uuid.UUID | None  # the owner row while it is deleting, None once purged
    preset_id: uuid.UUID
    project: str
    slug: str
    created_by_session: uuid.UUID | None

    @property
    def wake_slug(self) -> str:
        suffix = f"-w{self.hook_id}"
        return self.slug[: SLUG_MAX - len(suffix)].rstrip("-") + suffix


# Creates (or adopts) the session a fresh_start hook moves into; None when it cannot.
Start = Callable[[Owner], Awaitable[uuid.UUID | None]]


@dataclass(frozen=True)
class Event:
    """A taskboard event (`POST /internal/v1/hook-events`)."""

    kind: str
    project: str
    spec: str | None = None
    task: str | None = None
    actor_kind: str = "user"
    detail: str | None = None
    #: the session that caused the event, when it was one (S-271)
    actor_session: uuid.UUID | None = None


def field_problem(kind: str, given: set[str]) -> str | None:
    """Why the request fields do not fit `kind`; None when they do."""
    required, allowed = FIELDS[kind]
    if missing := sorted(required - given):
        return f"kind {kind} requires {', '.join(missing)}"
    if extra := sorted(given - allowed):
        return f"kind {kind} does not take {', '.join(extra)}"
    if {"spec", "project"} <= given or {"task", "project"} <= given:
        return f"kind {kind} takes a key or a project, not both"
    return None


def time_problem(name: str, value: datetime, now: datetime) -> str | None:
    """Why a hook time is refused: it must lie in the future and at most a year ahead."""
    if value <= now:
        return f"{name} must be in the future"
    if value > now + MAX_AHEAD:
        return f"{name} must be at most one year ahead"
    return None


def text(hook_id: int, kind: str, detail: str, prompt: str, owner: str | None = None) -> str:
    """The notice text; `owner` (the slug of the hook's session) only when it is delivered into
    another session."""
    sender = f" from {owner}" if owner else ""
    return f"Hook H-{hook_id} fired ({kind}: {detail}){sender}: {prompt}"


# The recipient of a delivered hook must be active too (the owner is checked by each statement).
_RECIPIENT_ACTIVE = (
    "(h.deliver_to_session_id IS NULL OR EXISTS (SELECT 1 FROM sessions r"
    " WHERE r.id = h.deliver_to_session_id AND r.desired = 'active'))"
)

_SELECT = (
    "SELECT h.*, t.slug AS target_slug, d.slug AS deliver_to_slug FROM session_hooks h"
    " LEFT JOIN sessions t ON t.id = h.target_session_id"
    " LEFT JOIN sessions d ON d.id = h.deliver_to_session_id"
)


def _hook(row: dict[str, Any]) -> Hook:
    return Hook(**{f: row[f] for f in Hook.__dataclass_fields__})


async def create(conn: psycopg.AsyncConnection, session_id: uuid.UUID, new: NewHook) -> Hook:
    """Insert a hook of `session_id` with the snapshot of its owner; TooManyHooks at
    MAX_PER_SESSION. The count and the insert are serialised per session by a transaction
    advisory lock."""
    async with conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"session_hooks:{session_id}",),
        )
        cur = await conn.execute(
            "SELECT count(*) FROM session_hooks WHERE session_id = %s", (session_id,)
        )
        if (await cur.fetchone())[0] >= MAX_PER_SESSION:
            raise TooManyHooks(str(session_id))
        cur = await conn.execute(
            "INSERT INTO session_hooks (session_id, kind, prompt, project, target_session_id,"
            " deliver_to_session_id, spec_key, task_key, metric, threshold_pct, interval_seconds,"
            " next_fire_at, remaining_count, by_user, once, fresh_start, owner_preset_id,"
            " owner_project, owner_slug, owner_created_by_session)"
            " SELECT s.id, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,"
            " s.preset_id, s.project, s.slug, s.created_by_session FROM sessions s"
            " WHERE s.id = %s RETURNING id",
            (
                new.kind,
                new.prompt,
                new.project,
                new.target_session_id,
                new.deliver_to_session_id,
                new.spec_key,
                new.task_key,
                new.metric,
                new.threshold_pct,
                new.interval_seconds,
                new.next_fire_at,
                new.remaining_count,
                new.by_user,
                new.once or new.kind == "at",
                new.fresh_start,
                session_id,
            ),
        )
        hook_id = (await cur.fetchone())[0]
    (hook,) = await _select(conn, "h.id = %s", (hook_id,))
    return hook


async def _select(conn: psycopg.AsyncConnection, where: str, params: tuple) -> list[Hook]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(f"{_SELECT} WHERE {where} ORDER BY h.id", params)
        return [_hook(r) for r in await cur.fetchall()]


async def list_own(conn: psycopg.AsyncConnection, session_id: uuid.UUID) -> list[Hook]:
    return await _select(conn, "h.session_id = %s", (session_id,))


async def delete_own(conn: psycopg.AsyncConnection, session_id: uuid.UUID, hook_id: int) -> bool:
    cur = await conn.execute(
        "DELETE FROM session_hooks WHERE id = %s AND session_id = %s", (hook_id, session_id)
    )
    return cur.rowcount == 1


async def _deliver(
    conn: psycopg.AsyncConnection, row: Mapping[str, Any], kind: str, detail: str
) -> bool:
    """Queue the hook's notice (regular lane) into its recipient, `deliver_to_session_id` else the
    owner; a session closing meanwhile is skipped."""
    recipient = row["deliver_to_session_id"] or row["session_id"]
    owner = None
    if recipient != row["session_id"]:
        cur = await conn.execute("SELECT slug FROM sessions WHERE id = %s", (row["session_id"],))
        owner = (await cur.fetchone())[0]
    try:
        await queue.enqueue_message(
            conn,
            recipient,
            text(row["id"], kind, detail, row["prompt"], owner),
            lane="regular",
            notice=NOTICE,
        )
    except queue.SessionBeingDeleted:
        log.info("hook H-%s: session %s is closing; not fired", row["id"], recipient)
        return False
    return True


async def _one(conn: psycopg.AsyncConnection, sql: str, params: tuple) -> dict[str, Any] | None:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(sql, params)
        return await cur.fetchone()


_RETURNING = " RETURNING id, session_id, deliver_to_session_id, kind, prompt, interval_seconds"


async def claim_time(conn: psycopg.AsyncConnection, hook_id: int, seen: datetime) -> bool:
    """Claim and fire one due time hook, guarded on the `next_fire_at` the caller read: `at` and
    the last fire of a counted `every` delete the row, any other `every` moves it to the first
    period after now (missed periods are skipped, never burst). False when another replica
    claimed it first."""
    async with conn.transaction():
        row = await _one(
            conn,
            "DELETE FROM session_hooks WHERE id = %s AND next_fire_at = %s"
            " AND (kind = 'at' OR (kind = 'every' AND remaining_count = 1))" + _RETURNING,
            (hook_id, seen),
        )
        if row is None:
            row = await _one(
                conn,
                "UPDATE session_hooks SET next_fire_at = next_fire_at + make_interval(secs =>"
                " (interval_seconds * (floor(extract(epoch FROM now() - next_fire_at)"
                " / interval_seconds) + 1))::double precision),"
                " remaining_count = remaining_count - 1, fire_count = fire_count + 1,"
                " last_fired_at = now()"
                " WHERE id = %s AND next_fire_at = %s AND kind = 'every'" + _RETURNING,
                (hook_id, seen),
            )
        if row is None:
            return False
        every = f"every {row['interval_seconds']}s"
        detail = seen.isoformat() if row["kind"] == "at" else every
        await _deliver(conn, row, row["kind"], detail)
    return True


_ORPHAN = (
    "h.fresh_start AND NOT EXISTS (SELECT 1 FROM sessions o"
    " WHERE o.id = h.session_id AND o.desired = 'active')"
)


async def _revive(
    conn: psycopg.AsyncConnection, start: Start | None, where: str, params: Any
) -> None:
    """Move each fresh_start hook matching `where` whose owner is gone into the session `start`
    gives it. The update is guarded on the owner read, so concurrent fires move it once; a hook
    `start` cannot place stays put (and unfired)."""
    if start is None:
        return
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT h.id, h.session_id, h.owner_preset_id, h.owner_project, h.owner_slug,"
            f" h.owner_created_by_session FROM session_hooks h WHERE {_ORPHAN}"
            f" AND {_RECIPIENT_ACTIVE} AND {where} ORDER BY h.id",
            params,
        )
        rows = await cur.fetchall()
    for r in rows:
        owner = Owner(
            r["id"],
            r["session_id"],
            r["owner_preset_id"],
            r["owner_project"],
            r["owner_slug"],
            r["owner_created_by_session"],
        )
        try:
            session_id = await start(owner)
        except Exception:
            log.warning("fresh_start hook H-%s not revived", owner.hook_id, exc_info=True)
            continue
        if session_id is None:
            continue
        async with conn.transaction():
            await conn.execute(
                "UPDATE session_hooks SET session_id = %s"
                " WHERE id = %s AND session_id IS NOT DISTINCT FROM %s",
                (session_id, owner.hook_id, owner.session_id),
            )


async def fire_due(conn: psycopg.AsyncConnection, start: Start | None = None) -> int:
    """Fire every due time hook of an active session, first moving the due fresh_start hooks of
    gone owners into new sessions; returns how many this call claimed."""
    await _revive(conn, start, "h.kind IN ('at', 'every') AND h.next_fire_at <= now()", ())
    async with conn.transaction():
        cur = await conn.execute(
            "SELECT h.id, h.next_fire_at FROM session_hooks h"
            " JOIN sessions s ON s.id = h.session_id"
            " WHERE h.kind IN ('at', 'every') AND h.next_fire_at <= now()"
            f" AND s.desired = 'active' AND {_RECIPIENT_ACTIVE} ORDER BY h.next_fire_at LIMIT %s",
            (_DUE_BATCH,),
        )
        due = await cur.fetchall()
    fired = 0
    for hook_id, seen in due:
        fired += await claim_time(conn, hook_id, seen)
    return fired


async def fire_usage(
    conn: psycopg.AsyncConnection,
    windows: Mapping[str, Reading] | None,
    start: Start | None = None,
) -> int:
    """Edge-trigger the usage hooks from this pass's windows: an armed hook at or under the
    reading fires and disarms, a disarmed one above the reading re-arms. A stale or missing
    reading changes nothing. A fresh_start hook about to fire for a gone owner moves first."""
    fired = 0
    for metric in METRICS:
        window = (windows or {}).get(metric)
        if window is None or window.stale:
            continue
        pct = float(window.percent)
        await _revive(
            conn,
            start,
            "h.kind = 'usage' AND h.metric = %s AND h.armed AND h.threshold_pct <= %s",
            (metric, pct),
        )
        async with conn.transaction():
            await conn.execute(
                "UPDATE session_hooks SET armed = true WHERE kind = 'usage' AND metric = %s"
                " AND NOT armed AND threshold_pct > %s",
                (metric, pct),
            )
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "UPDATE session_hooks h SET armed = false, fire_count = h.fire_count + 1,"
                    " last_fired_at = now() FROM sessions s"
                    " WHERE s.id = h.session_id AND s.desired = 'active' AND h.kind = 'usage'"
                    f" AND {_RECIPIENT_ACTIVE}"
                    " AND h.metric = %s AND h.armed AND h.threshold_pct <= %s"
                    " RETURNING h.id, h.session_id, h.deliver_to_session_id, h.prompt,"
                    " h.threshold_pct, h.once",
                    (metric, pct),
                )
                rows = await cur.fetchall()
            await _drop_once(conn, rows)
            for row in rows:
                detail = f"{metric} at {pct:.0f}%, threshold {row['threshold_pct']}%"
                fired += await _deliver(conn, row, "usage", detail)
    return fired


async def _drop_once(conn: psycopg.AsyncConnection, rows: list[dict[str, Any]]) -> None:
    once = [r["id"] for r in rows if r["once"]]
    if once:
        await conn.execute("DELETE FROM session_hooks WHERE id = ANY(%s)", (once,))


async def fire_session_stopped(
    conn: psycopg.AsyncConnection, target_id: uuid.UUID, slug: str, start: Start | None = None
) -> int:
    """Fire (and delete: a session stops once) the session_stopped hooks on `target_id`, first
    moving the fresh_start ones of gone owners into new sessions."""
    await _revive(
        conn, start, "h.kind = 'session_stopped' AND h.target_session_id = %s", (target_id,)
    )
    async with conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "DELETE FROM session_hooks h USING sessions s"
                " WHERE h.target_session_id = %s AND h.kind = 'session_stopped'"
                " AND s.id = h.session_id AND s.desired = 'active'"
                f" AND {_RECIPIENT_ACTIVE}"
                " RETURNING h.id, h.session_id, h.deliver_to_session_id, h.prompt",
                (target_id,),
            )
            rows = await cur.fetchall()
        fired = 0
        for row in rows:
            fired += await _deliver(conn, row, "session_stopped", slug)
    return fired


async def notify_stopped(
    conn: psycopg.AsyncConnection, target_id: uuid.UUID, slug: str, start: Start | None = None
) -> None:
    """`fire_session_stopped` for a close site, run after the close committed; a failure is
    logged and never fails the close."""
    try:
        await fire_session_stopped(conn, target_id, slug, start)
    except Exception:
        log.exception("session_stopped hooks on %s not fired", slug)


# The owner's project scope, read from its session row: every project for a superleader session.
_OWNER_SCOPE = (
    "(COALESCE((s.spec->>'session_messaging')::boolean, false)"
    " OR s.project = %(project)s OR %(project)s = ANY(s.extra_projects))"
)
# The scope the new session of a fresh_start hook gets: the owner's project, the preset's extra
# projects, every project for a superleader preset.
_PRESET_SCOPE = (
    "(h.owner_project = %(project)s OR EXISTS (SELECT 1 FROM presets p"
    " WHERE p.id = h.owner_preset_id AND (COALESCE((p.spec->>'session_messaging')::boolean, false)"
    " OR %(project)s = ANY(p.extra_projects))))"
)
# An answered question of a spec (the event carries its spec key) also counts as an update of
# that spec for the spec_updated hooks.
_EVENT_KIND = "(h.kind = %(kind)s OR (h.kind = 'spec_updated' AND %(kind)s = 'decision_answered'))"
_EVENT_MATCH = """
CASE h.kind
  WHEN 'spec_created' THEN h.project = %(project)s
  WHEN 'spec_updated' THEN
    (CASE WHEN h.spec_key IS NOT NULL THEN h.spec_key = %(spec)s ELSE h.project = %(project)s END)
    AND (NOT h.by_user OR %(actor)s = 'user')
    AND (%(kind)s = 'spec_updated' OR %(spec)s IS NOT NULL)
  WHEN 'decision_answered' THEN
    CASE WHEN h.task_key IS NOT NULL THEN h.task_key = %(task)s ELSE h.project = %(project)s END
  WHEN 'task_updated' THEN
    (CASE WHEN h.task_key IS NOT NULL THEN h.task_key = %(task)s ELSE h.project = %(project)s END)
    AND (NOT h.by_user OR %(actor)s = 'user')
    AND %(detail)s::text = ANY(%(task_details)s::text[])
  ELSE false
END
"""


def _event_detail(event: Event) -> str:
    parts = [k for k in (event.spec, event.task) if k]
    parts += [f"project {event.project}", f"by {event.actor_kind}"]
    if event.detail:
        parts.append(event.detail)
    return ", ".join(parts)


async def fire_event(
    conn: psycopg.AsyncConnection, event: Event, start: Start | None = None
) -> int:
    """Fire the hooks matching a taskboard event, only where the event's project is in the
    owner's scope; `once` hooks are deleted. A matching fresh_start hook of a gone owner first
    moves into a new session whose scope takes the event."""
    params = {
        "kind": event.kind,
        "project": event.project,
        "spec": event.spec,
        "task": event.task,
        "actor": event.actor_kind,
        "detail": event.detail,
        "task_details": list(TASK_HOOK_DETAILS),
    }
    await _revive(conn, start, f"{_EVENT_KIND} AND {_PRESET_SCOPE} AND {_EVENT_MATCH}", params)
    async with conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "UPDATE session_hooks h SET fire_count = h.fire_count + 1, last_fired_at = now()"
                " FROM sessions s WHERE s.id = h.session_id AND s.desired = 'active'"
                f" AND {_RECIPIENT_ACTIVE} AND {_EVENT_KIND} AND {_OWNER_SCOPE} AND {_EVENT_MATCH}"
                " RETURNING h.id, h.session_id, h.deliver_to_session_id, h.prompt, h.once",
                params,
            )
            rows = await cur.fetchall()
        await _drop_once(conn, rows)
        detail = _event_detail(event)
        fired = 0
        for row in rows:
            fired += await _deliver(conn, row, event.kind, detail)
    return fired
