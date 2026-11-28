"""Per-session token usage rolled up in SQL from the stored `usage` envelopes.

Rows per agent (a `subagent_started` event on `agent_id` gives the agent type; `main` when the
usage carries no agent id, `unknown` when it carries one with no start event) and model, rows per
turn, and the session total. Counts only: no message bodies (secrets-model: transcripts).
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime

import psycopg
from psycopg.rows import dict_row

_TOKENS = (
    "(e.data->>'input_tokens')::bigint",
    "(e.data->>'output_tokens')::bigint",
    "(e.data->>'cache_creation_input_tokens')::bigint",
    "(e.data->>'cache_read_input_tokens')::bigint",
)
_SUMS = ", ".join(
    f"COALESCE(SUM({expr}), 0)::bigint AS {name}"
    for expr, name in zip(
        _TOKENS,
        ("input_tokens", "output_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"),
        strict=True,
    )
)

_AGENTS = f"""
    SELECT e.data->>'agent_id' AS agent_id,
           CASE WHEN e.data->>'agent_id' IS NULL THEN 'main'
                ELSE COALESCE(MAX(st.kind), 'unknown') END AS agent_type,
           COALESCE(e.data->>'model', 'unknown') AS model, {_SUMS},
           COUNT(*)::int AS messages, MIN(e.ts) AS first_at, MAX(e.ts) AS last_at
    FROM events e
    LEFT JOIN (
        SELECT data->>'agent_id' AS sid, MAX(data->>'agent_type') AS kind
        FROM events WHERE session_id = %(s)s AND type = 'subagent_started'
        GROUP BY data->>'agent_id'
    ) st ON st.sid = e.data->>'agent_id'
    WHERE e.session_id = %(s)s AND e.type = 'usage'
    GROUP BY e.data->>'agent_id', e.data->>'model'
    ORDER BY MIN(e.id)
"""
_TURNS = f"""
    SELECT e.turn_id, {_SUMS}
    FROM events e
    WHERE e.session_id = %(s)s AND e.type = 'usage' AND e.turn_id IS NOT NULL
    GROUP BY e.turn_id ORDER BY MIN(e.id)
"""


@dataclass(frozen=True)
class AgentUsage:
    agent_id: str | None
    agent_type: str
    model: str
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int
    messages: int
    first_at: datetime
    last_at: datetime


@dataclass(frozen=True)
class TurnUsage:
    turn_id: str
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int


@dataclass(frozen=True)
class TotalUsage:
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int
    messages: int


@dataclass(frozen=True)
class UsageRollup:
    agents: list[AgentUsage]
    turns: list[TurnUsage]
    total: TotalUsage

    def to_dict(self) -> dict:
        return asdict(self)


async def usage_rollup(conn: psycopg.AsyncConnection, session_id: uuid.UUID | str) -> UsageRollup:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_AGENTS, {"s": session_id})
        agents = [AgentUsage(**r) for r in await cur.fetchall()]
        await cur.execute(_TURNS, {"s": session_id})
        turns = [TurnUsage(**r) for r in await cur.fetchall()]
    total = TotalUsage(
        input_tokens=sum(a.input_tokens for a in agents),
        output_tokens=sum(a.output_tokens for a in agents),
        cache_creation_input_tokens=sum(a.cache_creation_input_tokens for a in agents),
        cache_read_input_tokens=sum(a.cache_read_input_tokens for a in agents),
        messages=sum(a.messages for a in agents),
    )
    return UsageRollup(agents=agents, turns=turns, total=total)
