"""Per-session token usage rolled up in SQL from the stored `usage` envelopes.

Rows per agent and model, a summary per agent over all its models, rows per turn (null turn id
included) and the session total. A `subagent_started` event on `agent_id` gives the agent type;
`main` when the usage carries no agent id, `unknown` when it carries one with no start event.
One usage event per message id counts (the last).
Counts only: no message bodies (secrets-model: transcripts).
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

# One usage event per message id (the last emitted wins; a re-emitted or streamed usage for the
# same message must not count twice). Events without a message id are each their own message.
_USAGE = """
    WITH u AS (
        SELECT DISTINCT ON (COALESCE(data->>'message_id', 'id:' || id)) *
        FROM events WHERE session_id = %(s)s AND type = 'usage'
        ORDER BY COALESCE(data->>'message_id', 'id:' || id), id DESC
    )
"""
_AGENT_TYPE = """
    LEFT JOIN (
        SELECT data->>'agent_id' AS sid, MAX(data->>'agent_type') AS kind
        FROM events WHERE session_id = %(s)s AND type = 'subagent_started'
        GROUP BY data->>'agent_id'
    ) st ON st.sid = e.data->>'agent_id'
"""
_AGENT_TYPE_EXPR = """CASE WHEN e.data->>'agent_id' IS NULL THEN 'main'
                ELSE COALESCE(MAX(st.kind), 'unknown') END"""
_MINUTES = (
    "COALESCE(ROUND((EXTRACT(EPOCH FROM (MAX(e.ts) - MIN(e.ts))) / 60)::numeric, 1), 0)::float"
)

_AGENTS = (
    _USAGE
    + f"""
    SELECT e.data->>'agent_id' AS agent_id, {_AGENT_TYPE_EXPR} AS agent_type,
           COALESCE(e.data->>'model', 'unknown') AS model, {_SUMS},
           COUNT(*)::int AS messages, MIN(e.ts) AS first_at, MAX(e.ts) AS last_at
    FROM u e {_AGENT_TYPE}
    GROUP BY e.data->>'agent_id', e.data->>'model'
    ORDER BY MIN(e.id)
"""
)
_AGENT_SUMMARIES = (
    _USAGE
    + f"""
    SELECT e.data->>'agent_id' AS agent_id, {_AGENT_TYPE_EXPR} AS agent_type,
           ARRAY_AGG(DISTINCT COALESCE(e.data->>'model', 'unknown')
                     ORDER BY COALESCE(e.data->>'model', 'unknown')) AS models,
           COUNT(DISTINCT e.turn_id)::int AS turns, {_MINUTES} AS minutes, {_SUMS},
           COUNT(*)::int AS messages
    FROM u e {_AGENT_TYPE}
    GROUP BY e.data->>'agent_id'
    ORDER BY MIN(e.id)
"""
)
_TURNS = (
    _USAGE
    + f"""
    SELECT e.turn_id, {_SUMS}
    FROM u e
    GROUP BY e.turn_id ORDER BY MIN(e.id)
"""
)
_TOTAL = (
    _USAGE
    + f"""
    SELECT COUNT(DISTINCT e.turn_id)::int AS turns, {_MINUTES} AS minutes, {_SUMS},
           COUNT(*)::int AS messages
    FROM u e
"""
)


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
class AgentSummary:
    """One agent over all its models: distinct turns, minutes between first and last usage."""

    agent_id: str | None
    agent_type: str
    models: list[str]
    turns: int
    minutes: float
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int
    messages: int


@dataclass(frozen=True)
class TurnUsage:
    turn_id: str | None  # None: usage events carrying no turn id
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int


@dataclass(frozen=True)
class TotalUsage:
    turns: int
    minutes: float
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int
    messages: int


@dataclass(frozen=True)
class UsageRollup:
    agents: list[AgentUsage]
    agent_summaries: list[AgentSummary]
    turns: list[TurnUsage]
    total: TotalUsage

    def to_dict(self) -> dict:
        return asdict(self)


async def usage_rollup(conn: psycopg.AsyncConnection, session_id: uuid.UUID | str) -> UsageRollup:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_AGENTS, {"s": session_id})
        agents = [AgentUsage(**r) for r in await cur.fetchall()]
        await cur.execute(_AGENT_SUMMARIES, {"s": session_id})
        summaries = [AgentSummary(**r) for r in await cur.fetchall()]
        await cur.execute(_TURNS, {"s": session_id})
        turns = [TurnUsage(**r) for r in await cur.fetchall()]
        await cur.execute(_TOTAL, {"s": session_id})
        total = TotalUsage(**(await cur.fetchone()))
    return UsageRollup(agents=agents, agent_summaries=summaries, turns=turns, total=total)
