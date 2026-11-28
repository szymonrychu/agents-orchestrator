"""Per-session token usage rolled up in one SQL query from the stored `usage` envelopes.

Rows per (pod, subagent, model), a summary per (pod, subagent) over all its models, rows per
turn and the session total, as GROUPING SETS of one query. The wrapper's usage payload carries
no turn id, so a usage event belongs to the turn of the same pod whose window holds it:
started_at <= event ts < the pod's next turn start (both stamped from the wrapper envelope ts);
events before the pod's first turn land in the null-turn row. A `subagent_started` event of that
pod and agent id gives the agent type (the latest wins); `main` when the usage carries no agent
id, `unknown` when no start event. One usage event per message id counts (the last). A token
value that is not a non-negative JSON integer counts 0, as in status.billable_tokens.
Counts only: no message bodies (secrets-model: transcripts).
"""

from __future__ import annotations

import uuid

import psycopg
from psycopg.rows import dict_row

from agents_orchestrator.api.schemas import (
    SessionAgentSummary,
    SessionAgentUsage,
    SessionTotalUsage,
    SessionTurnUsage,
    SessionUsageView,
)
from agents_orchestrator.db.status import BILLABLE_KEYS

TOKEN_KEYS = (*BILLABLE_KEYS, "cache_read_input_tokens")

_CASTS = ",\n           ".join(
    f"CASE WHEN jsonb_typeof(u.data->'{k}') = 'number' AND u.data->>'{k}' ~ '^[0-9]{{1,18}}$'"
    f" THEN (u.data->>'{k}')::bigint ELSE 0 END AS {k}"
    for k in TOKEN_KEYS
)
_SUMS = ", ".join(f"SUM({k})::bigint AS {k}" for k in TOKEN_KEYS)

# GROUPING(pod, agent_id, model, turn_id) bitmask (a set bit: column not grouped) per set.
_AGENT, _SUMMARY, _TURN, _TOTAL = 0b0001, 0b0011, 0b1110, 0b1111

_ROLLUP = f"""
    WITH u AS (
        SELECT DISTINCT ON (COALESCE(data->>'message_id', 'id:' || id)) id, agent_id, ts, data
        FROM events WHERE session_id = %(s)s AND type = 'usage'
        ORDER BY COALESCE(data->>'message_id', 'id:' || id), id DESC
    ), st AS (
        SELECT DISTINCT ON (agent_id, data->>'agent_id')
               agent_id AS pod, data->>'agent_id' AS sid, data->>'agent_type' AS kind
        FROM events WHERE session_id = %(s)s AND type = 'subagent_started'
        ORDER BY agent_id, data->>'agent_id', id DESC
    ), tw AS (
        SELECT t.agent_id, t.turn_id, t.started_at,
               LEAD(t.started_at) OVER (PARTITION BY t.agent_id ORDER BY t.started_at, t.turn_id)
                   AS next_at
        FROM turns t JOIN agents a ON a.id = t.agent_id WHERE a.session_id = %(s)s
    ), x AS (
        SELECT u.id, u.ts, u.agent_id::text AS pod, u.data->>'agent_id' AS agent_id,
               CASE WHEN u.data->>'agent_id' IS NULL THEN 'main'
                    ELSE COALESCE(st.kind, 'unknown') END AS agent_type,
               COALESCE(u.data->>'model', 'unknown') AS model, tw.turn_id,
           {_CASTS}
        FROM u
        LEFT JOIN st ON st.pod = u.agent_id AND st.sid = u.data->>'agent_id'
        LEFT JOIN tw ON tw.agent_id = u.agent_id AND tw.started_at <= u.ts
                    AND (tw.next_at IS NULL OR u.ts < tw.next_at)
    )
    SELECT GROUPING(pod, agent_id, model, turn_id) AS g, pod, agent_id, agent_type, model,
           turn_id, {_SUMS}, COUNT(*)::int AS messages, MIN(ts) AS first_at, MAX(ts) AS last_at,
           ARRAY_AGG(DISTINCT model ORDER BY model) AS models,
           COUNT(DISTINCT turn_id)::int AS turns,
           ROUND((EXTRACT(EPOCH FROM (MAX(ts) - MIN(ts))) / 60)::numeric, 1)::float AS minutes
    FROM x
    GROUP BY GROUPING SETS ((pod, agent_id, agent_type, model), (pod, agent_id, agent_type),
                           (turn_id), ())
    ORDER BY g, MIN(id)
"""


async def usage_rollup(
    conn: psycopg.AsyncConnection, session_id: uuid.UUID | str
) -> SessionUsageView:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(_ROLLUP, {"s": session_id})
        rows = await cur.fetchall()
    total = next(r for r in rows if r["g"] == _TOTAL)
    if not total["messages"]:  # no usage events: SUM and the time span are NULL
        total = {**total, **dict.fromkeys(TOKEN_KEYS, 0), "minutes": 0.0}
    return SessionUsageView(
        agents=[SessionAgentUsage.model_validate(r) for r in rows if r["g"] == _AGENT],
        agent_summaries=[SessionAgentSummary.model_validate(r) for r in rows if r["g"] == _SUMMARY],
        turns=[SessionTurnUsage.model_validate(r) for r in rows if r["g"] == _TURN],
        total=SessionTotalUsage.model_validate(total),
    )
