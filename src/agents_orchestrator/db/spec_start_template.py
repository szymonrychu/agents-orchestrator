"""spec_start_template: the operator override of the spec start prompt template (S-251).

Writer: the api. One row (id 1); no row means the built-in default text applies.
"""

from __future__ import annotations

from datetime import datetime

import psycopg


async def get(conn: psycopg.AsyncConnection) -> tuple[str, datetime] | None:
    cur = await conn.execute("SELECT template, updated_at FROM spec_start_template WHERE id = 1")
    row = await cur.fetchone()
    return (row[0], row[1]) if row else None


async def put(conn: psycopg.AsyncConnection, template: str) -> datetime:
    cur = await conn.execute(
        "INSERT INTO spec_start_template (id, template, updated_at) VALUES (1, %s, now())"
        " ON CONFLICT (id) DO UPDATE SET template = EXCLUDED.template,"
        " updated_at = EXCLUDED.updated_at RETURNING updated_at",
        (template,),
    )
    row = await cur.fetchone()
    assert row is not None
    return row[0]


async def clear(conn: psycopg.AsyncConnection) -> None:
    await conn.execute("DELETE FROM spec_start_template WHERE id = 1")
