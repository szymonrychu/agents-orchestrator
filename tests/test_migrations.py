import asyncio
import json
import shutil
import threading
import uuid
from datetime import UTC, datetime

import psycopg
import psycopg.errors
import pytest
from factories import (
    insert_agent,
    insert_check,
    insert_command,
    insert_event,
    insert_message,
    insert_session,
    insert_turn,
    set_agent_status,
)
from psycopg.types.json import Jsonb

from agents_orchestrator.db.migrate import MIGRATIONS_DIR, run_migrations
from agents_orchestrator.db.pool import listen, notify

pytestmark = pytest.mark.critical

TABLES = {
    "sessions",
    "agents",
    "agent_status",
    "messages",
    "turns",
    "events",
    "commands",
    "checks",
    "presets",
    "cache_sweeps",
    "cache_sweep_settings",
    "cache_sweep_requests",
    "message_attachments",
    "projects",
    "schema_migrations",
}


def _columns(dsn: str, table: str) -> set[str]:
    with psycopg.connect(dsn) as c:
        rows = c.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name=%s", (table,)
        ).fetchall()
    return {r[0] for r in rows}


def test_fresh_database_gets_all_tables(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn) as c:
        tables = {
            r[0]
            for r in c.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"
            )
        }
        versions = [r[0] for r in c.execute("SELECT version FROM schema_migrations")]
    assert tables >= TABLES
    assert versions == [
        "0001", "0002", "0003", "0004", "0005", "0006", "0007", "0008", "0009", "0011", "0012",
        "0013", "0014", "0015", "0016", "0017", "0018", "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip


def test_presets_migration_on_existing_sessions(empty_dsn, tmp_path):
    shutil.copy(MIGRATIONS_DIR / "0001_init.sql", tmp_path / "0001_init.sql")
    assert run_migrations(empty_dsn, tmp_path) == ["0001"]
    spec = {"replicas": 3, "model": "opus"}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO clusters (id, slug, spec) VALUES (gen_random_uuid(), 'old', %s)",
            (json.dumps(spec),),
        )
    assert run_migrations(empty_dsn) == [
        "0002",
        "0003",
        "0004",
        "0005",
        "0006",
        "0007",
        "0008",
        "0009",
        "0011",
        "0012",
        "0013",
        "0014",
        "0015",
        "0016",
        "0017",
        "0018",
        "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn) as c:
        row = c.execute(
            "SELECT spec, preset_id, preset_name FROM sessions WHERE slug='old'"
        ).fetchall()
        default = c.execute("SELECT name, spec FROM presets WHERE is_default").fetchall()
    assert row == [({**spec, "max_replicas": 3}, None, None)]
    assert default == [("Default", {"replicas": 1})]


def test_presets_superleader_manageable_column(empty_dsn):
    run_migrations(empty_dsn)
    assert "superleader_manageable" in _columns(empty_dsn, "presets")


def test_superleader_manageable_defaults_false_on_existing_rows(empty_dsn, tmp_path):
    for f in MIGRATIONS_DIR.glob("*.sql"):
        if f.name < "0023":
            shutil.copy(f, tmp_path / f.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0022"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0023", "0024", "0025", "0026", "0027", "0028", "0029", "0030", "0031", "0032", "0035",
        "0036", "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn) as c:
        rows = c.execute("SELECT superleader_manageable FROM presets").fetchall()
    assert rows and all(r == (False,) for r in rows)


def test_rerun_is_noop(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn) as c:
        before = c.execute("SELECT version, applied_at FROM schema_migrations").fetchall()
    assert run_migrations(empty_dsn) == []
    with psycopg.connect(empty_dsn) as c:
        after = c.execute("SELECT version, applied_at FROM schema_migrations").fetchall()
    assert before == after


def test_concurrent_migrate_serialises(empty_dsn):
    results: list = []
    errors: list = []

    def go():
        try:
            results.append(run_migrations(empty_dsn))
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=go) for _ in range(2)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    total = len(list(MIGRATIONS_DIR.glob("*.sql")))
    assert sorted(len(r) for r in results) == [0, total]
    with psycopg.connect(empty_dsn) as c:
        assert c.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == total


async def test_events_unique_agent_session_seq(pool):
    cl = await insert_session(pool)
    ag = await insert_agent(pool, cl["id"])
    await insert_event(pool, cl["id"], ag["id"], wrapper_session_id="s", seq=1)
    with pytest.raises(psycopg.errors.UniqueViolation):
        await insert_event(pool, cl["id"], ag["id"], wrapper_session_id="s", seq=1)
    await insert_event(pool, cl["id"], ag["id"], wrapper_session_id="s2", seq=1)


async def test_session_delete_cascades(pool):
    cl = await insert_session(pool)
    ag = await insert_agent(pool, cl["id"])
    await set_agent_status(pool, ag["id"])
    await insert_message(pool, cl["id"])
    await insert_event(pool, cl["id"], ag["id"])
    await insert_turn(pool, ag["id"])
    await insert_command(pool, ag["id"])
    await insert_check(pool, cl["id"])
    async with pool.connection() as conn:
        await conn.execute("DELETE FROM sessions WHERE id=%s", (cl["id"],))
        for t in ("agents", "agent_status", "messages", "events", "turns", "commands", "checks"):
            cur = await conn.execute(f"SELECT count(*) FROM {t}")
            assert (await cur.fetchone())[0] == 0, t


async def test_notify_listen_roundtrip(dsn, pool):
    stream = listen(dsn, ["orch_test"])
    got: list = []

    async def reader():
        async for item in stream:
            got.append(item)
            return

    task = asyncio.create_task(reader())
    for _ in range(50):
        await asyncio.sleep(0.1)
        async with pool.connection() as conn:
            await notify(conn, "orch_test", {"a": 1, "b": [2]})
        if got:
            break
    await asyncio.wait_for(task, 5)
    assert got[0] == ("orch_test", {"a": 1, "b": [2]})
    await stream.aclose()


async def test_listen_reconnects_after_connection_killed(dsn, pool):  # noqa: C901
    stream = listen(dsn, ["orch_rc"], initial_backoff=0.05, max_backoff=0.2)
    got: list = []

    async def reader():
        async for item in stream:
            got.append(item)
            if len(got) == 2:
                return

    async def wait_listener() -> None:
        for _ in range(100):
            async with pool.connection() as conn:
                cur = await conn.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'LISTEN%%'"
                    " AND pid <> pg_backend_pid() AND datname = current_database()"
                )
                if (await cur.fetchone())[0]:
                    return
            await asyncio.sleep(0.05)
        raise AssertionError("listener never connected")

    task = asyncio.create_task(reader())
    await wait_listener()
    async with pool.connection() as conn:
        await notify(conn, "orch_rc", {"n": 1})
    for _ in range(100):
        if got:
            break
        await asyncio.sleep(0.05)
    assert got == [("orch_rc", {"n": 1})]
    async with pool.connection() as conn:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE query LIKE 'LISTEN%%' AND pid <> pg_backend_pid()"
            " AND datname = current_database()"
        )
    for _ in range(100):
        await asyncio.sleep(0.1)
        async with pool.connection() as conn:
            await notify(conn, "orch_rc", {"n": 2})
        if len(got) == 2:
            break
    await asyncio.wait_for(task, 5)
    assert got[1] == ("orch_rc", {"n": 2})
    await stream.aclose()


async def test_dispatch_columns_and_rebootstrap_kind(pool):
    assert "last_dispatched_at" in _columns(pool.conninfo, "agents")
    assert "wrapper_idle_since" in _columns(pool.conninfo, "agent_status")
    assert "heartbeat_at" in _columns(pool.conninfo, "messages")
    cl = await insert_session(pool)
    ag = await insert_agent(pool, cl["id"])
    cmd = await insert_command(pool, ag["id"], kind="rebootstrap")
    assert cmd["kind"] == "rebootstrap"
    with pytest.raises(psycopg.errors.CheckViolation):
        await insert_command(pool, ag["id"], kind="bogus")


async def test_retry_columns_verifying_status_and_no_purge_columns(pool):
    cols = _columns(pool.conninfo, "messages")
    assert {"not_before", "ambiguous_at"} <= cols
    cl = await insert_session(pool)
    m = await insert_message(pool, cl["id"], status="verifying")
    assert m["status"] == "verifying"
    with pytest.raises(psycopg.errors.CheckViolation):
        await insert_message(pool, cl["id"], status="nope")
    ccols = _columns(pool.conninfo, "sessions")
    assert "deleted_at" not in ccols
    assert not any("purge" in c for c in ccols)


DEFAULT_PRESET_ID = "00000000-0000-0000-0000-000000000001"


def test_default_preset_seeded(dsn):
    with psycopg.connect(dsn) as c:
        rows = c.execute("SELECT id::text, name, spec, is_default FROM presets").fetchall()
        assert rows == [(DEFAULT_PRESET_ID, "Default", {"replicas": 1}, True)]
        with pytest.raises(psycopg.errors.UniqueViolation):
            c.execute("INSERT INTO presets (id, name) VALUES (gen_random_uuid(), 'default')")
    with psycopg.connect(dsn) as c, pytest.raises(psycopg.errors.UniqueViolation):
        c.execute(
            "INSERT INTO presets (id, name, is_default) VALUES (gen_random_uuid(), 'x', true)"
        )
    with psycopg.connect(dsn) as c, pytest.raises(psycopg.errors.CheckViolation):
        c.execute("INSERT INTO presets (id, name) VALUES (gen_random_uuid(), '')")
    with psycopg.connect(dsn) as c, pytest.raises(psycopg.errors.CheckViolation):
        c.execute("INSERT INTO presets (id, name) VALUES (gen_random_uuid(), %s)", ("x" * 41,))


def test_presets_migration_reapply_keeps_edited_default(empty_dsn, tmp_path):
    for name in ("0001_init.sql", "0002_presets.sql", "0003_hive.sql"):
        shutil.copy(MIGRATIONS_DIR / name, tmp_path / name)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("UPDATE presets SET spec = '{\"replicas\": 4}' WHERE is_default")
        c.execute("DELETE FROM schema_migrations WHERE version IN ('0002', '0003')")
    assert run_migrations(empty_dsn, tmp_path) == ["0002", "0003"]
    with psycopg.connect(empty_dsn) as c:
        assert c.execute("SELECT name, spec FROM presets").fetchall() == [
            ("Default", {"replicas": 4})
        ]
        assert c.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 3


async def test_preset_delete_keeps_session_provenance(pool):
    cols = _columns(pool.conninfo, "sessions")
    assert {"preset_id", "preset_name"} <= cols
    cl = await insert_session(pool)
    async with pool.connection() as conn:
        assert await (
            await conn.execute(
                "SELECT preset_id, preset_name FROM sessions WHERE id=%s", (cl["id"],)
            )
        ).fetchone() == (None, None)
        await conn.execute(
            "INSERT INTO presets (id, name) VALUES (%s, 'Big')",
            ("00000000-0000-0000-0000-0000000000aa",),
        )
        await conn.execute(
            "UPDATE sessions SET preset_id=%s, preset_name='Big' WHERE id=%s",
            ("00000000-0000-0000-0000-0000000000aa", cl["id"]),
        )
        await conn.execute("DELETE FROM presets WHERE name='Big'")
        cur = await conn.execute(
            "SELECT preset_id, preset_name FROM sessions WHERE id=%s", (cl["id"],)
        )
        assert await cur.fetchone() == (None, "Big")


def _cols(c, table):
    return {
        r[0]: (r[1], r[2])
        for r in c.execute(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns"
            " WHERE table_name=%s",
            (table,),
        )
    }


def test_0003_hive_schema(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-3]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path) == ["0001", "0002", "0003"]
    with psycopg.connect(empty_dsn) as c:
        lr = _cols(c, "leadership_requests")
        cl = _cols(c, "cluster_leaders")
        fl = _cols(c, "file_locks")
        ag = _cols(c, "agents")
        idx = [
            r[0]
            for r in c.execute(
                "SELECT indexdef FROM pg_indexes WHERE tablename='leadership_requests'"
            )
        ]
        pk = [
            r[0]
            for r in c.execute(
                "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid"
                " AND a.attnum = ANY(i.indkey) WHERE i.indrelid='file_locks'::regclass"
                " AND i.indisprimary ORDER BY a.attname"
            )
        ]
    assert set(lr) == {
        "id", "cluster_id", "kind", "from_agent_id", "to_agent_id", "reason", "epoch",
        "status", "reject_reason", "created_at", "decided_at",
    }  # fmt: skip
    assert lr["to_agent_id"][1] == "YES" and lr["epoch"][1] == "YES"
    assert lr["reason"][1] == "NO" and lr["status"][1] == "NO"
    assert set(cl) == {
        "cluster_id", "agent_id", "epoch", "since", "reason", "unready_since",
        "feed_cursor", "state_hash", "state_pushed_at",
    }  # fmt: skip
    assert cl["feed_cursor"] == ("bigint", "NO") and cl["state_hash"][1] == "YES"
    assert cl["epoch"] == ("integer", "NO")
    assert set(fl) == {"cluster_id", "path", "agent_id", "claimed_at"}
    assert pk == ["cluster_id", "path"]
    assert ag["pod_ip"] == ("text", "YES")
    assert any("(cluster_id, id)" in i and "queued" in i for i in idx)


def test_0003_idempotent(empty_dsn, tmp_path):
    for name in ("0001_init.sql", "0002_presets.sql", "0003_hive.sql"):
        shutil.copy(MIGRATIONS_DIR / name, tmp_path / name)
    run_migrations(empty_dsn, tmp_path)
    sql = (MIGRATIONS_DIR / "0003_hive.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0003'")
    assert run_migrations(empty_dsn, tmp_path) == ["0003"]
    assert run_migrations(empty_dsn, tmp_path) == []


async def test_0003_constraints(pool):
    cl = await insert_session(pool)
    ag = await insert_agent(pool, cl["id"])
    ins = (
        "INSERT INTO leadership_requests (session_id, kind, from_agent_id, status)"
        " VALUES (%s, %s, %s, %s)"
    )
    async with pool.connection() as conn:
        await conn.execute(ins, (cl["id"], "handover", ag["id"], "queued"))
        await conn.execute(ins, (cl["id"], "user", ag["id"], "applied"))
        await conn.execute(ins, (cl["id"], "user", ag["id"], "rejected"))
    for kind, status in (("bogus", "queued"), ("user", "bogus")):
        with pytest.raises(psycopg.errors.CheckViolation):
            async with pool.connection() as conn:
                await conn.execute(ins, (cl["id"], kind, ag["id"], status))


def test_0003_backfills_max_replicas(empty_dsn, tmp_path):
    shutil.copy(MIGRATIONS_DIR / "0001_init.sql", tmp_path / "0001_init.sql")
    shutil.copy(MIGRATIONS_DIR / "0002_presets.sql", tmp_path / "0002_presets.sql")
    assert run_migrations(empty_dsn, tmp_path) == ["0001", "0002"]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for slug, spec in (
            ("a", {"replicas": 3}),
            ("b", {"replicas": 2, "max_replicas": 5}),
            ("c", {"model": "opus"}),
        ):
            c.execute(
                "INSERT INTO clusters (id, slug, spec) VALUES (gen_random_uuid(), %s, %s)",
                (slug, json.dumps(spec)),
            )
    shutil.copy(MIGRATIONS_DIR / "0003_hive.sql", tmp_path / "0003_hive.sql")
    assert run_migrations(empty_dsn, tmp_path) == ["0003"]

    def specs():
        with psycopg.connect(empty_dsn) as c:
            return c.execute("SELECT slug, spec FROM clusters ORDER BY slug").fetchall()

    expected = [
        ("a", {"replicas": 3, "max_replicas": 3}),
        ("b", {"replicas": 2, "max_replicas": 5}),
        ("c", {"model": "opus"}),
    ]
    assert specs() == expected
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("UPDATE clusters SET spec = jsonb_set(spec, '{replicas}', '1') WHERE slug='a'")
        c.execute("DELETE FROM schema_migrations WHERE version = '0003'")
    assert run_migrations(empty_dsn, tmp_path) == ["0003"]
    assert specs()[0] == ("a", {"replicas": 1, "max_replicas": 3})


def test_0004_renames_wrapper_session_columns(empty_dsn, tmp_path):
    for name in ("0001_init.sql", "0002_presets.sql", "0003_hive.sql"):
        shutil.copy(MIGRATIONS_DIR / name, tmp_path / name)
    assert run_migrations(empty_dsn, tmp_path) == ["0001", "0002", "0003"]
    created = datetime(2026, 10, 25, 12, 0, tzinfo=UTC)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        unit = c.execute(
            "INSERT INTO clusters (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        agent = c.execute(
            "INSERT INTO agents (id, cluster_id, ordinal, pod_name, session_id, session_created_at)"
            " VALUES (gen_random_uuid(), %s, 0, 'old-0', 'ws-1', %s) RETURNING id",
            (unit, created),
        ).fetchone()[0]
        event = c.execute(
            "INSERT INTO events (cluster_id, agent_id, session_id, seq, type, data)"
            " VALUES (%s, %s, 'ws-1', 1, 'assistant_text', '{}') RETURNING id",
            (unit, agent),
        ).fetchone()[0]
    shutil.copy(MIGRATIONS_DIR / "0004_wrapper_session_id.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0004"]
    with psycopg.connect(empty_dsn) as c:
        assert c.execute(
            "SELECT wrapper_session_id, wrapper_session_created_at FROM agents WHERE id=%s",
            (agent,),
        ).fetchall() == [("ws-1", created)]
        assert c.execute(
            "SELECT id, agent_id, seq FROM events WHERE wrapper_session_id = 'ws-1'"
        ).fetchall() == [(event, agent, 1)]
        constraints = {
            r[0]
            for r in c.execute(
                "SELECT conname FROM pg_constraint WHERE conrelid IN"
                " ('agents'::regclass, 'events'::regclass)"
            )
        }
        indexes = {
            r[0]
            for r in c.execute(
                "SELECT indexname FROM pg_indexes WHERE tablename IN ('agents', 'events')"
            )
        }
    for table in ("agents", "events"):
        assert not {"session_id", "session_created_at"} & _columns(empty_dsn, table), table
    assert "events_agent_id_wrapper_session_id_seq_key" in constraints
    assert not any("session" in n and "wrapper_session" not in n for n in constraints | indexes)


def test_0003_feed_cursor_default(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-3]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path) == ["0001", "0002", "0003"]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        session = c.execute(
            "INSERT INTO clusters (id, slug, spec) VALUES (gen_random_uuid(), 's', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        agent = c.execute(
            "INSERT INTO agents (id, cluster_id, ordinal, pod_name)"
            " VALUES (gen_random_uuid(), %s, 0, 's-0') RETURNING id",
            (session,),
        ).fetchone()[0]
        assert c.execute("SELECT count(*) FROM cluster_leaders").fetchone()[0] == 0
        c.execute(
            "INSERT INTO cluster_leaders (cluster_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 1, now(), 'init')",
            (session, agent),
        )
        row = c.execute("SELECT feed_cursor, state_hash FROM cluster_leaders").fetchone()
    assert row == (0, None)


def test_0005_renames_clusters_to_sessions(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-4]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path) == ["0001", "0002", "0003", "0004"]
    preset = "00000000-0000-0000-0000-0000000000bb"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO presets (id, name) VALUES (%s, 'Kept')", (preset,))
        unit = c.execute(
            "INSERT INTO clusters (id, slug, spec, preset_id, preset_name)"
            " VALUES (gen_random_uuid(), 'kept', '{\"replicas\": 1}', %s, 'Kept') RETURNING id",
            (preset,),
        ).fetchone()[0]
        agent = c.execute(
            "INSERT INTO agents (id, cluster_id, ordinal, pod_name, wrapper_session_id)"
            " VALUES (gen_random_uuid(), %s, 0, 'kept-0', 'ws-1') RETURNING id",
            (unit,),
        ).fetchone()[0]
        message = c.execute(
            "INSERT INTO messages (cluster_id, text) VALUES (%s, 'hi') RETURNING id", (unit,)
        ).fetchone()[0]
        event = c.execute(
            "INSERT INTO events (cluster_id, agent_id, wrapper_session_id, seq, type)"
            " VALUES (%s, %s, 'ws-1', 1, 'assistant_text') RETURNING id",
            (unit, agent),
        ).fetchone()[0]
        check = c.execute(
            "INSERT INTO checks (cluster_id, command) VALUES (%s, 'true') RETURNING id", (unit,)
        ).fetchone()[0]
        request = c.execute(
            "INSERT INTO leadership_requests (cluster_id, kind, from_agent_id)"
            " VALUES (%s, 'user', %s) RETURNING id",
            (unit, agent),
        ).fetchone()[0]
        c.execute(
            "INSERT INTO cluster_leaders (cluster_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 3, now(), 'init')",
            (unit, agent),
        )
        c.execute(
            "INSERT INTO file_locks (cluster_id, path, agent_id) VALUES (%s, 'a.py', %s)",
            (unit, agent),
        )
    assert run_migrations(empty_dsn) == [
        "0005", "0006", "0007", "0008", "0009", "0011", "0012", "0013", "0014", "0015", "0016",
        "0017",
        "0018",
        "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn) as c:
        assert c.execute(
            "SELECT id, slug, preset_id::text, preset_name FROM sessions"
        ).fetchall() == [(unit, "kept", preset, "Kept")]
        assert c.execute("SELECT id, session_id FROM agents").fetchall() == [(agent, unit)]
        assert c.execute("SELECT id, session_id FROM messages").fetchall() == [(message, unit)]
        assert c.execute("SELECT id, session_id FROM events").fetchall() == [(event, unit)]
        assert c.execute("SELECT id, session_id FROM checks").fetchall() == [(check, unit)]
        assert c.execute("SELECT id, session_id FROM leadership_requests").fetchall() == [
            (request, unit)
        ]
        assert c.execute("SELECT session_id, agent_id, epoch FROM session_leaders").fetchall() == [
            (unit, agent, 3)
        ]
        assert c.execute("SELECT session_id, path, agent_id FROM file_locks").fetchall() == [
            (unit, "a.py", agent)
        ]
        names = [
            r[0]
            for r in c.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='public'"
                " UNION ALL SELECT column_name FROM information_schema.columns"
                " WHERE table_schema='public'"
                " UNION ALL SELECT indexname FROM pg_indexes WHERE schemaname='public'"
                " UNION ALL SELECT conname FROM pg_constraint k JOIN pg_namespace n"
                " ON n.oid = k.connamespace WHERE n.nspname='public'"
                " UNION ALL SELECT relname FROM pg_class r JOIN pg_namespace n"
                " ON n.oid = r.relnamespace WHERE n.nspname='public'"
            )
        ]
        indexes = {r[0] for r in c.execute("SELECT indexname FROM pg_indexes")}
        with pytest.raises(psycopg.errors.ForeignKeyViolation):
            c.execute(
                "INSERT INTO messages (session_id, text) VALUES (gen_random_uuid(), 'orphan')"
            )
    assert [n for n in names if "cluster" in n] == []
    assert {"sessions", "session_leaders"} <= set(names)
    assert {"messages_session_status_id", "events_session_id_desc"} <= indexes


def test_0006_compaction_column(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-6]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0006"
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "agent_status")["compaction_at"] == ("timestamp with time zone", "YES")
    sql = (MIGRATIONS_DIR / "0006_compaction.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0006'")
    assert run_migrations(empty_dsn, tmp_path) == ["0006"]
    assert run_migrations(empty_dsn, tmp_path) == []
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "agent_status")["compaction_at"] == ("timestamp with time zone", "YES")


def test_0007_session_message_columns(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-6]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0006"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        session = c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        old = c.execute(
            "INSERT INTO messages (session_id, text) VALUES (%s, 'before') RETURNING id",
            (session,),
        ).fetchone()[0]
    shutil.copy(MIGRATIONS_DIR / "0007_session_messages.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0007"]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        cols = _cols(c, "messages")
        assert cols["sender_session_id"] == ("uuid", "YES")
        assert cols["sender_slug"] == ("text", "YES")
        assert cols["hop"] == ("integer", "NO")
        assert c.execute(
            "SELECT sender_session_id, sender_slug, hop FROM messages WHERE id=%s", (old,)
        ).fetchall() == [(None, None, 0)]
        assert any(
            "(sender_session_id, created_at)" in r[0]
            for r in c.execute("SELECT indexdef FROM pg_indexes WHERE tablename='messages'")
        )
        # No foreign key: a purged sender session leaves the message intact.
        sender = c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'gone', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        sent = c.execute(
            "INSERT INTO messages (session_id, text, sender_session_id, sender_slug, hop)"
            " VALUES (%s, 'hi', %s, 'gone', 1) RETURNING id",
            (session, sender),
        ).fetchone()[0]
        c.execute("DELETE FROM sessions WHERE id=%s", (sender,))
        assert c.execute(
            "SELECT sender_session_id, sender_slug, hop FROM messages WHERE id=%s", (sent,)
        ).fetchall() == [(sender, "gone", 1)]
    sql = (MIGRATIONS_DIR / "0007_session_messages.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0007'")
    assert run_migrations(empty_dsn, tmp_path) == ["0007"]
    assert run_migrations(empty_dsn, tmp_path) == []
    with psycopg.connect(empty_dsn) as c:
        assert c.execute("SELECT count(*) FROM messages").fetchone()[0] == 2
        assert _cols(c, "messages")["hop"] == ("integer", "NO")


def test_0008_wrapper_resumed_at_column(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-7]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0007"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        session = c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        agent = c.execute(
            "INSERT INTO agents (id, session_id, ordinal, pod_name, wrapper_session_id)"
            " VALUES (gen_random_uuid(), %s, 0, 'agent-old-0', 'ses_1') RETURNING id",
            (session,),
        ).fetchone()[0]
    shutil.copy(MIGRATIONS_DIR / "0008_wrapper_resume.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0008"]
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "agents")["wrapper_resumed_at"] == ("timestamp with time zone", "YES")
        assert c.execute(
            "SELECT wrapper_session_id, wrapper_resumed_at FROM agents WHERE id=%s", (agent,)
        ).fetchall() == [("ses_1", None)]
    sql = (MIGRATIONS_DIR / "0008_wrapper_resume.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0008'")
    assert run_migrations(empty_dsn, tmp_path) == ["0008"]
    assert run_migrations(empty_dsn, tmp_path) == []


def test_0009_created_by_service_column(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("000[1-8]_*.sql")):
        shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0008"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    shutil.copy(MIGRATIONS_DIR / "0009_created_by_service.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0009"]
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "sessions")["created_by_service"] == ("text", "YES")
        assert c.execute("SELECT created_by_service FROM sessions").fetchall() == [(None,)]
    sql = (MIGRATIONS_DIR / "0009_created_by_service.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0009'")
    assert run_migrations(empty_dsn, tmp_path) == ["0009"]
    assert run_migrations(empty_dsn, tmp_path) == []


def test_drop_feed_cursor_migration(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        if path.name < "0011":
            shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0009"
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "session_leaders")["feed_cursor"] == ("bigint", "NO")
    shutil.copy(MIGRATIONS_DIR / "0011_drop_feed_cursor.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0011"]
    with psycopg.connect(empty_dsn) as c:
        cols = _cols(c, "session_leaders")
    assert "feed_cursor" not in cols
    assert {"session_id", "agent_id", "epoch", "since", "reason", "unready_since"} <= set(cols)
    sql = (MIGRATIONS_DIR / "0011_drop_feed_cursor.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0011'")
    assert run_migrations(empty_dsn, tmp_path) == ["0011"]
    assert run_migrations(empty_dsn, tmp_path) == []


def test_0012_message_lane_column(empty_dsn, tmp_path):
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        if path.name < "0012":
            shutil.copy(path, tmp_path / path.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0011"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        sid = c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')"
            " RETURNING id"
        ).fetchone()[0]
        c.execute("INSERT INTO messages (session_id, text) VALUES (%s, 'old')", (sid,))
    shutil.copy(MIGRATIONS_DIR / "0012_message_lane.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0012"]
    with psycopg.connect(empty_dsn) as c:
        assert _cols(c, "messages")["lane"] == ("text", "NO")
        assert c.execute("SELECT lane FROM messages").fetchall() == [("regular",)]
    with psycopg.connect(empty_dsn) as c, pytest.raises(psycopg.errors.CheckViolation):
        c.execute("INSERT INTO messages (session_id, text, lane) VALUES (%s, 'x', 'bogus')", (sid,))
    sql = (MIGRATIONS_DIR / "0012_message_lane.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
        c.execute(sql)
        c.execute("DELETE FROM schema_migrations WHERE version = '0012'")
    assert run_migrations(empty_dsn, tmp_path) == ["0012"]
    assert run_migrations(empty_dsn, tmp_path) == []


def test_escape_template_tokens_migration(empty_dsn, tmp_path):
    from agents_orchestrator.rendering import render_text
    from agents_orchestrator.spec import SessionSpec

    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0013":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    spec = {
        "init_scripts": ["awk '{{print $1}}'", "echo {% x %} {# c #}", "plain"],
        "wrapper": {
            "system_append": "use {{name}} here",
            "restart_continue_prompt": "go",
            "auto_compact": {"instructions": "keep {{ '{{' }} escaped {{a"},
        },
        "env": {"A": "{{keep}}"},
    }
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', %s)",
            (json.dumps(spec),),
        )
        c.execute(
            "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), 'old', %s)",
            (json.dumps(spec),),
        )
    assert run_migrations(empty_dsn) == [
        "0013", "0014", "0015", "0016", "0017", "0018", "0019", "0020", "0021", "0022", "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn) as c:
        stored = [
            r[0]
            for r in c.execute(
                "SELECT spec FROM sessions WHERE slug='old' UNION ALL"
                " SELECT spec FROM presets WHERE name='old'"
            )
        ]
    for got in stored:
        # not a template field (0019 then wraps the plaintext value, 0041 drops `protected`)
        assert got["env"] == {"A": {"value": "{{keep}}", "expand": False}}
        assert got["init_scripts"][2] == "plain"
        assert got["wrapper"]["restart_continue_prompt"] == "go"
        ctx = {}
        assert render_text(got["init_scripts"][0], ctx) == "awk '{{print $1}}'"
        assert render_text(got["init_scripts"][1], ctx) == "echo {% x %} {# c #}"
        assert render_text(got["wrapper"]["system_append"], ctx) == "use {{name}} here"
        # a token that was already escaped is left alone; a stray one is escaped
        assert (
            render_text(got["wrapper"]["auto_compact"]["instructions"], ctx)
            == "keep {{ escaped {{a"
        )
        SessionSpec.model_validate(got)
    sql = (MIGRATIONS_DIR / "0013_escape_template_tokens.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)  # a second run is a no-op
    with psycopg.connect(empty_dsn) as c:
        again = [
            r[0]
            for r in c.execute(
                "SELECT spec FROM sessions WHERE slug='old' UNION ALL"
                " SELECT spec FROM presets WHERE name='old'"
            )
        ]
    assert again == stored


def test_escape_template_tokens_migration_never_aborts_at_the_limit(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0013":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    near = "{{" + "a" * 16382  # 16384 chars; escaping adds 10
    spec = {"init_scripts": [near, "{{ok"], "wrapper": {"system_append": near}}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'big', %s)",
            (json.dumps(spec),),
        )
    assert run_migrations(empty_dsn) == [
        "0013", "0014", "0015", "0016", "0017", "0018", "0019", "0020", "0021", "0022", "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn) as c:
        got = c.execute("SELECT spec FROM sessions WHERE slug='big'").fetchone()[0]
    assert got["init_scripts"] == [near, "{{ '{{' }}ok"]
    assert got["wrapper"]["system_append"] == near


def _to_0014(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0015":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)


def test_cache_keys_migration_0015_alone_splits_the_single_key(empty_dsn, tmp_path):
    """0015 on its own (a partial run: the backup data step needs the complete schema)."""
    _to_0014(empty_dsn, tmp_path)
    keyed = {"replicas": 2, "cache": {"key": "k1", "exclude": ["tmp"]}}
    derived = {"cache": {"exclude": ["x"]}}
    nocache = {"replicas": 1}
    nullkey = {"cache": {"key": None}}
    rows = {"keyed": keyed, "derived": derived, "nocache": nocache, "nullkey": nullkey}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for slug, spec in rows.items():
            c.execute(
                "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), %s, %s)",
                (slug, json.dumps(spec)),
            )
            c.execute(
                "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), %s, %s)",
                (slug, json.dumps(spec)),
            )
    shutil.copy(MIGRATIONS_DIR / "0015_cache_keys.sql", tmp_path)
    assert run_migrations(empty_dsn, tmp_path) == ["0015"]
    expected = {
        "keyed": {
            "replicas": 2,
            "cache": {"restore_key": "k1", "save_key": "k1", "exclude": ["tmp"]},
        },
        "derived": derived,
        "nocache": nocache,
        "nullkey": {"cache": {}},
    }

    def stored():
        with psycopg.connect(empty_dsn) as c:
            sessions = dict(c.execute("SELECT slug, spec FROM sessions").fetchall())
            presets = dict(
                c.execute("SELECT name, spec FROM presets WHERE name = ANY(%s)", (list(rows),))
            )
        return sessions, presets

    assert stored() == (expected, expected)
    # idempotent: a second run of the file changes nothing
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0015_cache_keys.sql").read_text())
    assert stored() == (expected, expected)


def test_cache_keys_migration_splits_the_single_key(empty_dsn, tmp_path):
    _to_0014(empty_dsn, tmp_path)
    keyed = {"replicas": 2, "cache": {"key": "k1", "exclude": ["tmp"]}}
    derived = {"cache": {"exclude": ["x"]}}  # key derived from the preset at create
    nocache = {"replicas": 1}
    nullkey = {"cache": {"key": None}}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for slug, spec in (
            ("keyed", keyed),
            ("derived", derived),
            ("nocache", nocache),
            ("nullkey", nullkey),
        ):
            # preset_name lets the backup data migration (the python step that runs after the
            # SQL files) name the default workspace backup of a session whose preset is gone
            c.execute(
                "INSERT INTO sessions (id, slug, spec, preset_name)"
                " VALUES (gen_random_uuid(), %s, %s, %s)",
                (slug, json.dumps(spec), slug),
            )
            c.execute(
                "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), %s, %s)",
                (slug, json.dumps(spec)),
            )
    assert run_migrations(empty_dsn) == [
        "0015",
        "0016",
        "0017",
        "0018",
        "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    # 0015 splits the key; the backup data migration then rewrites the result to spec.backup
    entry = {"root": "workspace", "path": ".", "mode": "both"}
    expected = {
        "keyed": {"replicas": 2, "backup": [{**entry, "name": "k1", "exclude": ["tmp"]}]},
        "derived": {"backup": [{**entry, "name": "derived/workspace", "exclude": ["x"]}]},
        "nocache": nocache,
        "nullkey": {"backup": [{**entry, "name": "nullkey/workspace"}]},
    }

    def stored():
        with psycopg.connect(empty_dsn) as c:
            sessions = dict(c.execute("SELECT slug, spec FROM sessions").fetchall())
            presets = dict(
                c.execute("SELECT name, spec FROM presets WHERE name = ANY(%s)", (list(expected),))
            )
        return sessions, presets

    sessions, presets = stored()
    assert sessions == expected
    assert presets == expected
    # idempotent: a second run of the file changes nothing
    sql = (MIGRATIONS_DIR / "0015_cache_keys.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)
    assert stored() == (sessions, presets)


def test_self_restart_migration_adds_nullable_column_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0017":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0017",
        "0018",
        "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        assert c.execute("SELECT last_self_restart_at FROM sessions").fetchall() == [(None,)]
        c.execute((MIGRATIONS_DIR / "0017_self_restart.sql").read_text())  # second run: no-op
    assert "last_self_restart_at" in _columns(empty_dsn, "sessions")


def test_preset_secrets_migration_adds_table_and_snapshot_column(empty_dsn, tmp_path):
    """0018 adds the table and the column; 0041 drops the table again and keeps the column."""
    before, upto = tmp_path / "before", tmp_path / "upto"
    before.mkdir()
    upto.mkdir()
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0018":
            shutil.copy(path, before)
        if path.name < "0041":
            shutil.copy(path, upto)
    run_migrations(empty_dsn, before)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn, upto) == [
        "0018",
        "0019",
        "0020",
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
    ]
    assert _columns(empty_dsn, "preset_secrets") == {
        "preset_id", "name", "version", "swept", "retired_at", "updated_at",
    }  # fmt: skip
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        assert c.execute("SELECT secret_versions FROM sessions").fetchall() == [(None,)]
    assert run_migrations(empty_dsn) == [
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    assert _columns(empty_dsn, "preset_secrets") == set()
    assert "secret_versions" in _columns(empty_dsn, "sessions")


def test_env_entries_migration_wraps_plaintext_values(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0019":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    fixture = {
        "plain": {"env": {"A": "one", "B": "$two", "EMPTY": ""}, "replicas": 2},
        "none": {"replicas": 1},
        "emptyenv": {"env": {}},
        "done": {"env": {"A": {"value": "x", "protected": False, "expand": True}}},
        "mixed": {"env": {"A": "one", "B": {"value": "y", "protected": False, "expand": False}}},
    }
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for slug, spec in fixture.items():
            for table, col in (("sessions", "slug"), ("presets", "name")):
                c.execute(
                    f"INSERT INTO {table} (id, {col}, spec) VALUES (gen_random_uuid(), %s, %s)",  # noqa: S608
                    (slug, json.dumps(spec)),
                )

    def entry(value):  # 0041 then drops the `protected` key
        return {"value": value, "expand": False}

    expected = {
        "plain": {
            "env": {"A": entry("one"), "B": entry("$two"), "EMPTY": entry("")},
            "replicas": 2,
        },
        "none": fixture["none"],
        "emptyenv": fixture["emptyenv"],
        "done": {"env": {"A": {"value": "x", "expand": True}}},
        "mixed": {"env": {"A": entry("one"), "B": entry("y")}},
    }
    assert run_migrations(empty_dsn) == [
        "0019", "0020", "0021", "0022", "0023", "0024", "0025", "0026", "0027", "0028", "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip

    def stored():
        with psycopg.connect(empty_dsn) as c:
            sessions = dict(c.execute("SELECT slug, spec FROM sessions").fetchall())
            presets = dict(
                c.execute("SELECT name, spec FROM presets WHERE name = ANY(%s)", (list(expected),))
            )
        return sessions, presets

    sessions, presets = stored()
    assert sessions == expected
    assert presets == expected
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0019_env_entries.sql").read_text())  # idempotent
    assert stored() == (sessions, presets)
    from agents_orchestrator.spec import SessionSpec

    parsed = SessionSpec.model_validate(sessions["plain"])
    assert parsed.plain_env == {"A": "one", "B": "$two", "EMPTY": ""}


def test_created_by_session_migration_adds_nullable_column_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0021":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0021",
        "0022",
        "0023",
        "0024",
        "0025",
        "0026",
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        assert c.execute("SELECT created_by_session FROM sessions").fetchall() == [(None,)]
        c.execute((MIGRATIONS_DIR / "0021_created_by_session.sql").read_text())  # no-op
    assert "created_by_session" in _columns(empty_dsn, "sessions")


def test_command_issuer_migration_adds_nullable_columns_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0022":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    assert run_migrations(empty_dsn) == [
        "0022", "0023", "0024", "0025", "0026", "0027", "0028", "0029", "0030", "0031",
        "0032", "0035", "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0022_command_issuer.sql").read_text())  # second run: no-op
    cols = _columns(empty_dsn, "commands")
    assert {"issued_by_session", "note_message_id"} <= set(cols)


def test_permission_mode_state_migration_adds_nullable_columns_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0024":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    assert run_migrations(empty_dsn) == [
        "0024", "0025", "0026", "0027", "0028", "0029", "0030", "0031", "0032", "0035", "0036",
        "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046",
        "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            (MIGRATIONS_DIR / "0024_agent_permission_mode_state.sql").read_text()
        )  # second run: no-op
    assert {"permission_mode_state", "permission_mode_reason"} <= set(
        _columns(empty_dsn, "agent_status")
    )


def test_cache_sweep_tables_apply_after_a_database_already_at_0027(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if not path.name.startswith("0025_"):
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    assert _columns(empty_dsn, "cache_sweep_settings") == set()
    assert run_migrations(empty_dsn) == ["0025"]
    assert {"enabled", "dry_run"} <= _columns(empty_dsn, "cache_sweep_settings")
    assert "requested_at" in _columns(empty_dsn, "cache_sweep_requests")


def test_session_close_columns_apply_after_a_database_already_at_0027(empty_dsn, tmp_path):
    # 0030 backfills close_kind from close_requested_at, so it waits for 0026 as well; 0035 and
    # 0038, 0043, 0047 to 0055, 0066, 0067, 0070 and 0071 need the messages.notice column of 0030,
    # 0041, 0045, 0062, 0072 and 0083 the proposal tables of 0038, 0074 the handoff table of 0051,
    # 0077 and 0079 the session_hooks table of 0070, 0080 and 0081 the command_grants table of 0078
    skipped = (
        "0026_",
        "0030_",
        "0035_",
        "0038_",
        "0041_",
        "0043_",
        "0045_",
        "0047_",
        "0048_",
        "0049_",
        "0050_",
        "0051_",
        "0052_",
        "0053_",
        "0054_",
        "0055_",
        "0057_",
        "0059_",
        "0060_",
        "0061_",
        "0062_",
        "0066_",
        "0067_",
        "0070_",
        "0071_",
        "0072_",
        "0073_",
        "0074_",
        "0075_",
        "0076_",
        "0077_",
        "0078_",
        "0079_",
        "0080_",
        "0081_",
        "0082_",
        "0083_",
    )
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if not path.name.startswith(skipped):
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    assert _columns(empty_dsn, "sessions") & {"close_requested_at", "close_reason"} == set()
    assert run_migrations(empty_dsn) == [
        "0026",
        "0030",
        "0035",
        "0038",
        "0041",
        "0043",
        "0045",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0057",
        "0059",
        "0060",
        "0061",
        "0062",
        "0066",
        "0067",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    assert {"close_requested_at", "close_reason"} <= _columns(empty_dsn, "sessions")


def test_0026_session_close_columns(empty_dsn):
    run_migrations(empty_dsn)
    assert {"close_requested_at", "close_reason"} <= _columns(empty_dsn, "sessions")
    assert run_migrations(empty_dsn) == []  # re-run is a no-op
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0026_session_close_request.sql").read_text())  # also a no-op


def test_migration_adds_columns_and_gin_index(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0027":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), 'old', '{}')")
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0027",
        "0028",
        "0029",
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0027_labels.sql").read_text())  # second run: no-op
        assert c.execute("SELECT labels FROM presets WHERE name = 'old'").fetchall() == [([],)]
        assert c.execute("SELECT labels FROM sessions WHERE slug = 'old'").fetchall() == [([],)]
        index = c.execute(
            "SELECT indexdef FROM pg_indexes WHERE tablename = 'sessions'"
            " AND indexname = 'sessions_labels_gin'"
        ).fetchone()
    assert index is not None and "gin" in index[0].lower() and "labels" in index[0]
    cols = {}
    with psycopg.connect(empty_dsn) as c:
        for table in ("presets", "sessions"):
            cols[table] = c.execute(
                "SELECT data_type, is_nullable FROM information_schema.columns"
                " WHERE table_name = %s AND column_name = 'labels'",
                (table,),
            ).fetchone()
    assert cols == {"presets": ("ARRAY", "NO"), "sessions": ("ARRAY", "NO")}


def _before_0030(tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0030":
            shutil.copy(path, tmp_path)


def test_inactivity_migration_adds_columns_idempotently(empty_dsn, tmp_path):
    run_migrations(empty_dsn)
    assert run_migrations(empty_dsn) == []
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0030_inactivity_limits.sql").read_text())  # also a no-op
    assert {
        "last_update_at",
        "inactivity_reminded_at",
        "close_kind",
        "close_deadline_at",
    } <= _columns(empty_dsn, "sessions")
    assert "notice" in _columns(empty_dsn, "messages")
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 's', '{}')")
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute("UPDATE sessions SET close_kind = 'other'")
        c.execute("UPDATE sessions SET close_kind = 'inactivity'")
        c.execute("UPDATE sessions SET close_kind = 'self'")
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute(
                "INSERT INTO messages (session_id, text, notice) SELECT id, 't', 'x' FROM sessions"
            )
        c.execute(
            "INSERT INTO messages (session_id, text, notice)"
            " SELECT id, 't', 'inactivity_reminder' FROM sessions"
        )
        c.execute(
            "INSERT INTO messages (session_id, text, notice)"
            " SELECT id, 't', 'inactivity_close' FROM sessions"
        )
        c.execute("INSERT INTO messages (session_id, text) SELECT id, 't' FROM sessions")
        notices = c.execute("SELECT notice FROM messages ORDER BY notice NULLS FIRST").fetchall()
    assert notices == [(None,), ("inactivity_close",), ("inactivity_reminder",)]


def test_inactivity_migration_backfills_now(empty_dsn, tmp_path):
    _before_0030(tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO sessions (id, slug, spec, created_at)"
            " VALUES (gen_random_uuid(), 'old', '{}', now() - interval '7 days')"
        )
        c.execute(
            "INSERT INTO sessions (id, slug, spec, created_at, close_requested_at, close_reason)"
            " VALUES (gen_random_uuid(), 'closing', '{}', now() - interval '7 days', now(), 'done')"
        )
    assert run_migrations(empty_dsn) == [
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn) as c:
        rows = c.execute(
            "SELECT slug, abs(extract(epoch FROM now() - last_update_at)) < 5, close_kind,"
            " inactivity_reminded_at, close_deadline_at FROM sessions ORDER BY slug"
        ).fetchall()
    assert rows == [("closing", True, "self", None, None), ("old", True, None, None, None)]


def test_inactivity_migration_moves_discard_after_idle(empty_dsn, tmp_path):
    _before_0030(tmp_path)
    run_migrations(empty_dsn, tmp_path)
    specs = {
        "plain": {"replicas": 1, "discard_after_idle_seconds": 900},
        "merged": {
            "replicas": 1,
            "discard_after_idle_seconds": 900,
            "inactivity": {"reminder_seconds": 600},
        },
        "untouched": {"replicas": 2},
    }
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for name, spec in specs.items():
            c.execute(
                "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), %s, %s)",
                (name, Jsonb(spec)),
            )
            c.execute(
                "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), %s, %s)",
                (name, Jsonb(spec)),
            )
    assert run_migrations(empty_dsn) == [
        "0030",
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    want = {
        "plain": {"replicas": 1, "inactivity": {"close_seconds": 900}},
        "merged": {"replicas": 1, "inactivity": {"reminder_seconds": 600, "close_seconds": 900}},
        "untouched": {"replicas": 2},
    }

    def read():
        with psycopg.connect(empty_dsn) as c:
            presets = dict(
                c.execute("SELECT name, spec FROM presets WHERE name = ANY(%s)", (list(want),))
            )
            sessions = dict(c.execute("SELECT slug, spec FROM sessions"))
        return presets, sessions

    assert read() == (want, want)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0030_inactivity_limits.sql").read_text())  # second run
    assert read() == (want, want)


def test_discard_force_migration_adds_nullable_column_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0031":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0031",
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        assert c.execute("SELECT discard_forced_at FROM sessions").fetchall() == [(None,)]
        c.execute((MIGRATIONS_DIR / "0031_discard_force.sql").read_text())  # second run: no-op
    assert "discard_forced_at" in _columns(empty_dsn, "sessions")


def test_kube_cluster_access_migration_renames_field_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0032":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for slug, spec in (
            ("on", {"kube_access": True, "replicas": 2}),
            ("plain", {"replicas": 1}),
        ):
            c.execute(
                "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), %s, %s)",
                (slug, Jsonb(spec)),
            )
        for name, spec in (
            ("on", {"kube_access": True, "replicas": 2}),
            ("off", {"kube_access": False}),
            ("plain", {"replicas": 1}),
        ):
            c.execute(
                "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), %s, %s)",
                (name, Jsonb(spec)),
            )
    assert run_migrations(empty_dsn) == [
        "0032",
        "0035",
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]

    def specs():
        with psycopg.connect(empty_dsn, autocommit=True) as c:
            return (
                dict(c.execute("SELECT slug, spec FROM sessions").fetchall()),
                dict(c.execute("SELECT name, spec FROM presets").fetchall()),
            )

    sessions, presets = specs()
    assert sessions["on"] == {"kube_cluster_access": True, "replicas": 2}
    assert sessions["plain"] == {"replicas": 1}
    assert presets["on"] == {"kube_cluster_access": True, "replicas": 2}
    assert presets["off"] == {"kube_cluster_access": False}
    assert presets["plain"] == {"replicas": 1}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            (MIGRATIONS_DIR / "0032_kube_cluster_access.sql").read_text()
        )  # second run: no-op
    assert specs() == (sessions, presets)


def test_chat_relay_migration_adds_columns_and_index_idempotently(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0036":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', '{}')")
    assert run_migrations(empty_dsn) == [
        "0036",
        "0037",
        "0038",
        "0039",
        "0040",
        "0041",
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    assert run_migrations(empty_dsn) == []
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0036_chat_relay.sql").read_text())  # second run: no-op
        assert c.execute(
            "SELECT 1 FROM pg_indexes WHERE indexname = 'messages_sender_receiver_created'"
        ).fetchall() == [(1,)]
    assert {"chat_relay_send", "chat_relay_room"} <= _columns(empty_dsn, "messages")


def _before(tmp_path, version: str):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < version:
            shutil.copy(path, tmp_path)


def test_0035_columns(empty_dsn):
    run_migrations(empty_dsn)
    assert run_migrations(empty_dsn) == []
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0035_voluntary_handover.sql").read_text())  # also a no-op
        cols = {
            (t, name): (nullable, default)
            for t, name, nullable, default in c.execute(
                "SELECT table_name, column_name, is_nullable, column_default"
                " FROM information_schema.columns WHERE column_name IN"
                " ('background_subagents', 'previous_agent_id', 'handover_notice_epoch')"
            )
        }
        fk = c.execute(
            "SELECT confdeltype FROM pg_constraint WHERE conrelid = 'session_leaders'::regclass"
            " AND contype = 'f' AND conkey = ARRAY["
            " (SELECT attnum FROM pg_attribute WHERE attrelid = 'session_leaders'::regclass"
            " AND attname = 'previous_agent_id')]"
        ).fetchone()
    assert cols[("agent_status", "background_subagents")][0] == "NO"
    assert "'{}'" in cols[("agent_status", "background_subagents")][1]
    assert cols[("session_leaders", "previous_agent_id")] == ("YES", None)
    assert cols[("sessions", "handover_notice_epoch")] == ("NO", "0")
    assert fk == ("n",)  # ON DELETE SET NULL


def test_0035_backfills_notice_epoch(empty_dsn, tmp_path):
    _before(tmp_path, "0032")
    run_migrations(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'led', '{}')")
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'bare', '{}')")
        c.execute(
            "INSERT INTO agents (id, session_id, ordinal, pod_name)"
            " SELECT gen_random_uuid(), id, 0, 'p0' FROM sessions WHERE slug = 'led'"
        )
        c.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason)"
            " SELECT s.id, a.id, 7, now(), 'test' FROM sessions s JOIN agents a"
            " ON a.session_id = s.id WHERE s.slug = 'led'"
        )
    assert "0035" in run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn) as c:
        rows = c.execute(
            "SELECT slug, handover_notice_epoch FROM sessions ORDER BY slug"
        ).fetchall()
    assert rows == [("bare", 0), ("led", 7)]


def test_0035_strips_leader_lease(empty_dsn, tmp_path):
    _before(tmp_path, "0035")
    run_migrations(empty_dsn, tmp_path)
    spec = {"max_replicas": 3, "leader_lease_seconds": 1800}
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 'old', %s)",
            (json.dumps(spec),),
        )
        c.execute(
            "INSERT INTO presets (id, name, spec) VALUES (gen_random_uuid(), 'old', %s)",
            (json.dumps(spec),),
        )
    assert run_migrations(empty_dsn) == [
        "0035", "0036", "0037", "0038", "0039", "0040", "0041", "0042", "0043", "0044",
        "0045", "0046", "0047", "0048", "0049", "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip

    def read():
        with psycopg.connect(empty_dsn) as c:
            return (
                c.execute("SELECT spec FROM sessions WHERE slug = 'old'").fetchone()[0],
                c.execute("SELECT spec FROM presets WHERE name = 'old'").fetchone()[0],
            )

    assert read() == ({"max_replicas": 3}, {"max_replicas": 3})
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0035_voluntary_handover.sql").read_text())  # re-run
    assert read() == ({"max_replicas": 3}, {"max_replicas": 3})


def test_0035_notice_kind_handover(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 's', '{}')")
        c.execute(
            "INSERT INTO messages (session_id, text, notice)"
            " SELECT id, 't', 'handover' FROM sessions"
        )
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute(
                "INSERT INTO messages (session_id, text, notice)"
                " SELECT id, 't', 'bogus' FROM sessions"
            )
        assert c.execute("SELECT notice FROM messages").fetchall() == [("handover",)]


def test_0039_command_kind_clear(empty_dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0039":
            shutil.copy(path, tmp_path)
    run_migrations(empty_dsn, tmp_path)
    assert run_migrations(empty_dsn) == [
        "0039", "0040", "0041", "0042", "0043", "0044", "0045", "0046", "0047", "0048", "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute((MIGRATIONS_DIR / "0039_command_clear.sql").read_text())  # second run: no-op
        c.execute("INSERT INTO sessions (id, slug, spec) VALUES (gen_random_uuid(), 's', '{}')")
        c.execute(
            "INSERT INTO agents (id, session_id, ordinal, pod_name)"
            " SELECT gen_random_uuid(), id, 0, 'p' FROM sessions"
        )
        for kind in ("interrupt", "compact", "restart", "rebootstrap", "clear"):
            c.execute("INSERT INTO commands (agent_id, kind) SELECT id, %s FROM agents", (kind,))
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute("INSERT INTO commands (agent_id, kind) SELECT id, 'reset' FROM agents")
        names = c.execute(
            "SELECT conname FROM pg_constraint WHERE conrelid = 'commands'::regclass"
            " AND contype = 'c' AND pg_get_constraintdef(oid) LIKE '%%kind%%'"
        ).fetchall()
    assert names == [("commands_kind_check",)]


def test_reserved_project_labels_are_stripped(empty_dsn, tmp_path):
    for f in MIGRATIONS_DIR.glob("*.sql"):
        if f.name < "0042":
            shutil.copy(f, tmp_path / f.name)
    assert run_migrations(empty_dsn, tmp_path)[-1] == "0041"
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(
            "INSERT INTO presets (id, name, spec, labels) VALUES"
            " (gen_random_uuid(), 'p1', '{}', ARRAY['b','project:x','a','project:y']),"
            " (gen_random_uuid(), 'p2', '{}', ARRAY['keep','x-project:z']),"
            " (gen_random_uuid(), 'p3', '{}', ARRAY['project:only'])"
        )
        c.execute(
            "INSERT INTO sessions (id, slug, spec, labels) VALUES"
            " (gen_random_uuid(), 's1', '{}', ARRAY['project:x','c','d']),"
            " (gen_random_uuid(), 's2', '{}', ARRAY['e'])"
        )
    assert run_migrations(empty_dsn) == [
        "0042",
        "0043",
        "0044",
        "0045",
        "0046",
        "0047",
        "0048",
        "0049",
        "0050",
        "0051",
        "0052",
        "0053",
        "0054",
        "0055",
        "0056",
        "0057",
        "0058",
        "0059",
        "0060",
        "0061",
        "0062",
        "0063",
        "0064",
        "0065",
        "0066",
        "0067",
        "0068",
        "0069",
        "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]
    with psycopg.connect(empty_dsn) as c:
        presets = dict(c.execute("SELECT name, labels FROM presets WHERE name LIKE 'p%'"))
        sessions = dict(c.execute("SELECT slug, labels FROM sessions"))
    assert presets == {"p1": ["b", "a"], "p2": ["keep", "x-project:z"], "p3": []}
    assert sessions == {"s1": ["c", "d"], "s2": ["e"]}


def test_0041_applies_after_a_database_that_already_holds_0042(empty_dsn, tmp_path):
    """The runner keys on the set of applied versions, so 0041 (vault refs) still runs, once, on
    a database that got 0042 (reserved labels) first."""
    for f in MIGRATIONS_DIR.glob("*.sql"):
        if not f.name.startswith("0041_"):
            shutil.copy(f, tmp_path / f.name)
    assert run_migrations(empty_dsn, tmp_path)[-20:] == [
        "0064", "0065", "0066", "0067", "0068", "0069", "0070",
        "0071",
        "0072",
        "0073",
        "0074",
        "0075",
        "0076",
        "0077",
        "0078",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
    ]  # fmt: skip
    assert run_migrations(empty_dsn) == ["0041"]
    assert run_migrations(empty_dsn) == []


def test_t103_columns(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        cols = set(
            c.execute(
                "SELECT table_name, column_name FROM information_schema.columns"
                " WHERE (table_name, column_name) IN"
                " (('session_leaders', 'start_context_tokens'),"
                "  ('session_leaders', 'previous_since'),"
                "  ('messages', 'handled_at'))"
            ).fetchall()
        )
        assert cols == {
            ("session_leaders", "start_context_tokens"),
            ("session_leaders", "previous_since"),
            ("messages", "handled_at"),
        }
        assert c.execute("SELECT to_regclass('handover_log')").fetchone()[0] is not None
        sid = uuid.uuid4()
        insert = (
            "INSERT INTO handover_log (session_id, epoch, kind, intake_bytes)"
            " VALUES (%s, 1, 'handover', 10)"
        )
        c.execute(insert, (sid,))
        with pytest.raises(psycopg.errors.UniqueViolation):
            c.execute(insert, (sid,))


def test_last_user_message_at_column_nullable(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        row = c.execute(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns"
            " WHERE table_name = 'sessions' AND column_name = 'last_user_message_at'"
        ).fetchone()
    assert row == ("timestamp with time zone", "YES", None)


def test_0047_agent_handoffs_shape(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        tables = {
            r[0]
            for r in c.execute(
                "SELECT table_name FROM information_schema.tables"
                " WHERE table_name IN ('agent_handoffs', 'agent_limits')"
            )
        }
        assert tables == {"agent_handoffs"}  # agent_limits dropped by 0082
        assert c.execute(
            "SELECT 1 FROM information_schema.columns"
            " WHERE table_name = 'agent_status' AND column_name = 'stopping_since'"
        ).fetchone()
        assert c.execute(
            "SELECT 1 FROM pg_indexes WHERE indexname = 'agent_handoffs_one_open'"
        ).fetchone()
        session = insert_session_sync(c)
        insert = "INSERT INTO messages (session_id, text, notice) VALUES (%s, 't', %s)"
        c.execute(insert, (session, "handoff_return"))
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute(insert, (session, "bogus"))


def insert_session_sync(c) -> uuid.UUID:
    sid = uuid.uuid4()
    c.execute("INSERT INTO sessions (id, slug) VALUES (%s, %s)", (sid, f"s-{sid.hex[:8]}"))
    return sid


def test_0048_close_kind_autoclose(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        session = insert_session_sync(c)
        c.execute("UPDATE sessions SET close_kind = 'autoclose' WHERE id = %s", (session,))
        with pytest.raises(psycopg.errors.CheckViolation):
            c.execute("UPDATE sessions SET close_kind = 'bogus' WHERE id = %s", (session,))


def test_0048_notice_autoclose(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        session = insert_session_sync(c)
        insert = "INSERT INTO messages (session_id, text, notice) VALUES (%s, 't', %s)"
        for notice in (
            "inactivity_reminder",
            "inactivity_close",
            "handover",
            "proposal",
            "project_grant",
            "handoff_notice",
            "handoff_request",
            "handoff_return",
            "autoclose",
        ):
            c.execute(insert, (session, notice))


def test_0048_columns(empty_dsn):
    run_migrations(empty_dsn)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        for table, column in (("sessions", "autoclose_asked_at"), ("agent_status", "activity_at")):
            row = c.execute(
                "SELECT data_type, is_nullable, column_default FROM information_schema.columns"
                " WHERE table_name = %s AND column_name = %s",
                (table, column),
            ).fetchone()
            assert row == ("timestamp with time zone", "YES", None)


def test_0080_command_grants_pushed_at_nullable_and_idempotent(empty_dsn):
    run_migrations(empty_dsn)
    sql = (MIGRATIONS_DIR / "0080_command_grants_pushed_at.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)  # a second run changes nothing
        row = c.execute(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns"
            " WHERE table_name = 'command_grants' AND column_name = 'pushed_at'"
        ).fetchone()
    assert row == ("timestamp with time zone", "YES", None)


def test_0081_command_grants_revoked_at_nullable_and_idempotent(empty_dsn):
    run_migrations(empty_dsn)
    sql = (MIGRATIONS_DIR / "0081_command_grants_revoked_at.sql").read_text()
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        c.execute(sql)  # a second run changes nothing
        row = c.execute(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns"
            " WHERE table_name = 'command_grants' AND column_name = 'revoked_at'"
        ).fetchone()
    assert row == ("timestamp with time zone", "YES", None)
