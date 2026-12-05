"""Artifacts (S-219): versioned single-file HTML documents per project. The orchestrator is the
only writer and only inserts; a version is never changed or pruned, and an artifact outlives the
session that wrote it."""

from __future__ import annotations

import hashlib
import re
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row

from agents_orchestrator.db.pool import notify

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
MAX_BYTES = 2 * 1024 * 1024
CHANNEL = "artifact"  # NOTIFY {"session_id", "project", "name", "version"}: a new version
_META = "project, name, version, sha256, size, created_by, session_id, created_at"


@dataclass(frozen=True)
class Meta:
    project: str
    name: str
    version: int
    sha256: str
    size: int
    created_by: str
    session_id: uuid.UUID | None
    created_at: datetime


@dataclass(frozen=True)
class Artifact(Meta):
    body: str = ""


def _meta(row: dict[str, Any]) -> Meta:
    return Meta(**{f: row[f] for f in Meta.__dataclass_fields__})


async def put(
    conn: psycopg.AsyncConnection,
    project: str,
    name: str,
    body: str,
    created_by: str,
    session_id: uuid.UUID | None,
) -> int:
    """Store `body` as the next version of the artifact and return its version; the latest
    version when its content is identical (no new row). A new version NOTIFYs `CHANNEL` (at
    commit) when it has a session. Two concurrent writers of one name race
    on the primary key; the loser retries and sees the winner's row."""
    data = body.encode()
    digest = hashlib.sha256(data).hexdigest()
    for _ in range(3):
        cur = await conn.execute(
            "SELECT version, sha256 FROM artifacts WHERE project = %s AND name = %s"
            " ORDER BY version DESC LIMIT 1",
            (project, name),
        )
        latest = await cur.fetchone()
        if latest and latest[1] == digest:
            return latest[0]
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    "INSERT INTO artifacts (project, name, version, body, sha256, size,"
                    " created_by, session_id)"
                    " SELECT %(p)s, %(n)s, COALESCE(max(version), 0) + 1, %(b)s, %(h)s, %(s)s,"
                    " %(c)s, %(i)s FROM artifacts WHERE project = %(p)s AND name = %(n)s"
                    " RETURNING version",
                    {"p": project, "n": name, "b": body, "h": digest, "s": len(data),
                     "c": created_by, "i": session_id},
                )  # fmt: skip
                version = (await cur.fetchone())[0]
                if session_id is not None:
                    await notify(conn, CHANNEL, {"session_id": str(session_id),
                                 "project": project, "name": name, "version": version})  # fmt: skip
                return version
        except UniqueViolation:
            continue
    raise RuntimeError(f"artifact {project}/{name}: concurrent writers")


async def get(
    conn: psycopg.AsyncConnection, project: str, name: str, version: int | None = None
) -> Artifact | None:
    """The artifact at `version`, the latest when None."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_META}, body FROM artifacts WHERE project = %s AND name = %s"
            " AND (%s::int IS NULL OR version = %s) ORDER BY version DESC LIMIT 1",
            (project, name, version, version),
        )
        row = await cur.fetchone()
    return Artifact(**row) if row else None


async def list_versions(conn: psycopg.AsyncConnection, project: str) -> list[Meta]:
    """Every version of every artifact of `project`, without bodies, by name, newest first."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {_META} FROM artifacts WHERE project = %s ORDER BY name, version DESC",
            (project,),
        )
        return [_meta(r) for r in await cur.fetchall()]


async def list_latest(conn: psycopg.AsyncConnection, project: str) -> list[Meta]:
    """The latest version of each artifact of `project`, without bodies, by name."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT DISTINCT ON (name) {_META} FROM artifacts WHERE project = %s"
            " ORDER BY name, version DESC",
            (project,),
        )
        return [_meta(r) for r in await cur.fetchall()]
