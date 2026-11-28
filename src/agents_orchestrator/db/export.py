"""The JSONL history export a pre-discard hook receives (D15).

One `session` record (`id`, `slug`, `spec`, `created_at`, the `project` and `extra_projects`
agents-history scopes reads on, the provenance `preset_id`,
`preset_name`, `created_by_service`, `created_by_session`, the close request
`close_requested_at`, `close_reason`, `close_kind` and `close_deadline_at`, and the inactivity
`inactivity_reminded_at` and `last_update_at` (the api-written update stamp, not the computed
quiet clock), each null when unset; never the vault pins), then the
`agent`, `message`, `turn`, `command`, `check`, `event`, `usage` and `handoff` records of that
session, each kind in id order (turns in started_at order). The `usage` records are token counts
rolled up from the usage events (`scope` `agent` per agent and model, `agent_summary` per
agent over its models, `turn`, and one `session` total), none when the
session has no usage events. Every kind is read through a server-side cursor, so a long history is
never held in memory.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.db.usage_rollup import UsageRollup, usage_rollup

FETCH_SIZE = 500

# kind -> query; every one takes the session id as %(c)s.
QUERIES: tuple[tuple[str, str], ...] = (
    ("agent", "SELECT * FROM agents WHERE session_id = %(c)s ORDER BY id"),
    ("message", "SELECT * FROM messages WHERE session_id = %(c)s ORDER BY id"),
    (
        "turn",
        "SELECT t.* FROM turns t JOIN agents a ON a.id = t.agent_id"
        " WHERE a.session_id = %(c)s ORDER BY t.started_at, t.turn_id",
    ),
    (
        "command",
        "SELECT c.* FROM commands c JOIN agents a ON a.id = c.agent_id"
        " WHERE a.session_id = %(c)s ORDER BY c.id",
    ),
    ("check", "SELECT * FROM checks WHERE session_id = %(c)s ORDER BY id"),
    ("event", "SELECT * FROM events WHERE session_id = %(c)s ORDER BY id"),
    # last: the discard cascade deletes these rows right after the export (decision 771)
    ("handoff", "SELECT * FROM agent_handoffs WHERE session_id = %(c)s ORDER BY id"),
)


def _default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    raise TypeError(f"cannot serialise {type(value).__name__}")


def _line(kind: str, row: dict[str, Any]) -> str:
    if "kind" in row:  # a command's own kind column, so `kind` stays the record kind
        row = {("command_kind" if k == "kind" else k): v for k, v in row.items()}
    return json.dumps({"kind": kind, **row}, default=_default, separators=(",", ":")) + "\n"


def _usage_lines(rollup: UsageRollup) -> list[str]:
    if not rollup.agents:
        return []
    scoped = [("agent", asdict(a)) for a in rollup.agents]
    scoped += [("agent_summary", asdict(a)) for a in rollup.agent_summaries]
    scoped += [("turn", asdict(t)) for t in rollup.turns]
    scoped.append(("session", asdict(rollup.total)))
    return [_line("usage", {"scope": scope, **body}) for scope, body in scoped]


async def export_session_history(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID
) -> AsyncIterator[str]:
    """Yield the JSONL lines (newline-terminated) of a session's full history."""
    async with conn.transaction():
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT id, slug, spec, created_at, project, extra_projects, preset_id,"
                " preset_name, created_by_service, created_by_session, close_requested_at,"
                " close_reason,"
                " close_kind, close_deadline_at, inactivity_reminded_at, last_update_at"
                " FROM sessions WHERE id = %s",
                (session_id,),
            )
            row = await cur.fetchone()
        if row is None:
            return
        yield _line("session", row)
        for kind, query in QUERIES:
            async with conn.cursor(name=f"export_{kind}", row_factory=dict_row) as cur:
                cur.itersize = FETCH_SIZE
                await cur.execute(query, {"c": session_id})
                async for row in cur:
                    yield _line(kind, row)
            if kind == "event":  # the rollup survives the discard cascade that drops the events
                for line in _usage_lines(await usage_rollup(conn, session_id)):
                    yield line
