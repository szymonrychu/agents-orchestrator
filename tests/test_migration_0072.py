import shutil

import psycopg
import pytest
from psycopg.types.json import Jsonb

from agents_orchestrator.db.migrate import MIGRATIONS_DIR, run_migrations

pytestmark = pytest.mark.critical

STORED = {"replicas": 1, "openwebui": {"enabled": True}}
CLEAN = {"replicas": 1}


def _upto_0071(dsn, tmp_path):
    for path in MIGRATIONS_DIR.glob("*.sql"):
        if path.name < "0072":
            shutil.copy(path, tmp_path / path.name)
    run_migrations(dsn, tmp_path)


@pytest.mark.parametrize("table", ["sessions", "presets", "proposals"])
def test_migration_0072_strips_openwebui(empty_dsn, tmp_path, table):
    _upto_0071(empty_dsn, tmp_path)
    with psycopg.connect(empty_dsn, autocommit=True) as c:
        if table == "proposals":
            pid = c.execute(
                "INSERT INTO change_proposals (kind, target_id, target_name, proposer_session,"
                " proposer_slug, proposer_superleader, expires_at) VALUES ('preset', 'p', 'p',"
                " gen_random_uuid(), 'x', false, now() + interval '1 day') RETURNING id"
            ).fetchone()[0]
            c.execute(
                "INSERT INTO change_proposal_revisions (proposal_id, revision, reason, base,"
                " fingerprint) VALUES (%s, 1, 'r', %s, 'f')",
                (pid, Jsonb({**STORED, "spec": dict(STORED)})),
            )
        else:
            col = "slug" if table == "sessions" else "name"
            c.execute(
                f"INSERT INTO {table} (id, {col}, spec) VALUES (gen_random_uuid(), 'x', %s)",
                (Jsonb(STORED),),
            )
    assert run_migrations(empty_dsn) == [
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
        if table == "proposals":
            base = c.execute("SELECT base FROM change_proposal_revisions").fetchone()[0]
            assert base == {**CLEAN, "spec": CLEAN}
        else:
            assert c.execute(f"SELECT spec FROM {table}").fetchone()[0] == CLEAN
