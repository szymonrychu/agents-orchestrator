"""Command grants (S-230): exact-command, expiring allow rules a superleader confirms for a
session from an owner-answered Go on a command approval. The orchestrator is the only writer."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg.errors import UniqueViolation
from psycopg.rows import class_row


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
    """Store the grant; raises `DuplicateGrant` when the approval already has one."""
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


async def list_all_live(conn: psycopg.AsyncConnection, now: datetime) -> list[CommandGrant]:
    """The unexpired grants of every session, oldest first."""
    cur = conn.cursor(row_factory=class_row(CommandGrant))
    await cur.execute(
        f"SELECT {_COLUMNS} FROM command_grants WHERE expires_at > %s ORDER BY id", (now,)
    )
    return list(await cur.fetchall())


async def expired_sessions(conn: psycopg.AsyncConnection, now: datetime) -> list[uuid.UUID]:
    """The sessions that still hold an expired grant row (each once)."""
    cur = await conn.execute(
        "SELECT DISTINCT session_id FROM command_grants WHERE expires_at <= %s", (now,)
    )
    return sorted({row[0] for row in await cur.fetchall()}, key=str)


async def delete_expired(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID, now: datetime
) -> int:
    """Delete the expired grants of one session; how many went."""
    cur = await conn.execute(
        "DELETE FROM command_grants WHERE session_id = %s AND expires_at <= %s",
        (session_id, now),
    )
    return cur.rowcount
