"""Command grants (S-230): exact-command, expiring allow rules a superleader confirms for a
session from an owner-answered Go on a command approval.

Writers: the api inserts a row (`pushed_at` NULL) and NOTIFYs `session_changed` in the same
transaction, which wakes the reconciler; the reconciler pushes the session's overlay, then only
sets `pushed_at` (guarded on NULL) and `revoked_at` on expired rows (`mark_expired`). An expired row
is never deleted: UNIQUE(approval_id) must keep refusing a second grant from the same approval."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg.errors import UniqueViolation
from psycopg.rows import class_row

from agents_orchestrator.db.pool import notify
from agents_orchestrator.db.sessions import CHANNEL as SESSION_CHANGED


class DuplicateGrant(Exception):
    """A grant for this approval already exists."""


@dataclass(frozen=True)
class CommandGrant:
    id: int
    session_id: uuid.UUID
    approval_id: int
    task_key: str
    command: str
    rule: str
    confirmed_by: str
    created_at: datetime
    expires_at: datetime


_COLUMNS = (
    "id, session_id, approval_id, task_key, command, rule, confirmed_by, created_at, expires_at"
)


async def insert(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    approval_id: int,
    task_key: str,
    command: str,
    rule: str,
    confirmed_by: str,
    expires_at: datetime,
) -> CommandGrant:
    """Store the grant and wake the reconciler to push it (NOTIFY `session_changed`, no generation
    bump, so no pod rolls); raises `DuplicateGrant` when the approval already has one."""
    try:
        async with conn.transaction():
            cur = conn.cursor(row_factory=class_row(CommandGrant))
            await cur.execute(
                "INSERT INTO command_grants (session_id, approval_id, task_key, command, rule,"
                " confirmed_by, expires_at) VALUES (%s, %s, %s, %s, %s, %s, %s)"
                f" RETURNING {_COLUMNS}",
                (session_id, approval_id, task_key, command, rule, confirmed_by, expires_at),
            )
            row = await cur.fetchone()
            await notify(conn, SESSION_CHANGED, {"session_id": str(session_id)})
    except UniqueViolation:
        raise DuplicateGrant from None
    assert row is not None
    return row


async def list_live(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, now: datetime
) -> list[CommandGrant]:
    """The unexpired grants of one session, oldest first."""
    cur = conn.cursor(row_factory=class_row(CommandGrant))
    await cur.execute(
        f"SELECT {_COLUMNS} FROM command_grants WHERE session_id = %s AND expires_at > %s"
        " ORDER BY id",
        (session_id, now),
    )
    return list(await cur.fetchall())


async def pending_sessions(conn: psycopg.AsyncConnection, now: datetime) -> list[uuid.UUID]:
    """The sessions (each once) whose pods need their overlay pushed: a grant not pushed yet or a
    grant expired at `now` not revoked yet."""
    cur = await conn.execute(
        "SELECT DISTINCT session_id FROM command_grants"
        " WHERE revoked_at IS NULL AND (pushed_at IS NULL OR expires_at <= %s)",
        (now,),
    )
    return sorted({row[0] for row in await cur.fetchall()}, key=str)


async def settle(
    conn: psycopg.AsyncConnection,
    session_id: uuid.UUID,
    cutoff: datetime,
    pushed_ids: list[int],
) -> None:
    """After an overlay composed at `cutoff` reached every pod of the session: mark the grants it
    carried (`pushed_ids`, the ids the push read) as pushed (guarded on NULL, live at `cutoff`
    only) and mark the grants expired at `cutoff` revoked. A grant inserted after the push read the
    live grants is not in `pushed_ids`, so it stays unpushed for the next pass. A grant that expires
    after `cutoff` was pushed as live, so it stays for the next pass to revoke."""
    async with conn.transaction():
        await conn.execute(
            "UPDATE command_grants SET pushed_at = now()"
            " WHERE session_id = %s AND pushed_at IS NULL AND expires_at > %s AND id = ANY(%s)",
            (session_id, cutoff, pushed_ids),
        )
        await mark_expired(conn, session_id, cutoff)


async def mark_expired(conn: psycopg.AsyncConnection, session_id: uuid.UUID, now: datetime) -> int:
    """Mark the expired, not yet revoked grants of one session revoked (the rows stay, so the
    approval cannot be granted again); how many were marked."""
    cur = await conn.execute(
        "UPDATE command_grants SET revoked_at = now()"
        " WHERE session_id = %s AND expires_at <= %s AND revoked_at IS NULL",
        (session_id, now),
    )
    return cur.rowcount
