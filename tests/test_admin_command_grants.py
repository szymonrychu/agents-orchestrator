"""POST/GET /agent/v1/admin/sessions/{slug}/command-grants (S-230 step 1): a superleader turns an
owner-answered Go on a command approval into an exact-command, expiring allow grant for the asking
session. The taskboard is a `FakeTaskboard`."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from fakes.fake_taskboard import FakeTaskboard
from test_agent_session_messaging import hive
from test_api_agent import KEY, client_for, headers, make_settings
from test_api_sessions import assert_error

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.db import command_grants
from agents_orchestrator.settings import Settings

TOKEN = "tb-secret-token"


class Rig:
    pass


def approval(target, **over):
    row = {
        "id": 7,
        "task_key": "T-1",
        "asking_session": str(target.id),
        "status": "answered",
        "kind": "approval",
        "subject": "git push origin main",
        "answer": {"choice": 0},
        "answered_via": "web",
    }
    return {**row, **over}


@pytest.fixture
async def rig(pool, dsn):
    base = make_settings(dsn).model_dump()
    settings = Settings(
        **{**base, "master_key": KEY, "taskboard_url": "http://tb.test", "taskboard_token": TOKEN}
    )
    app = create_app(settings, pool)
    r = Rig()
    r.board = FakeTaskboard(TOKEN)
    app.state.taskboard_transport = httpx.MockTransport(r.board.handler)
    r.app, r.pool = app, pool
    r.boss = await hive(pool, "cg-boss", superleader=True)
    r.target = await hive(pool, "cg-target")
    lconn = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    await lconn.execute("LISTEN session_changed")

    async def changed():
        """The session ids NOTIFYed on `session_changed` (the reconciler's wake) so far."""
        return [
            uuid.UUID(json.loads(n.payload)["session_id"])
            async for n in lconn.notifies(timeout=0.3)
        ]

    r.changed = changed

    async def call(method, who, slug, **kw):
        async with client_for(app, who.leader_ip) as http:
            return await http.request(
                method,
                f"{ADMIN_PREFIX}/sessions/{slug}/command-grants",
                headers=headers(who.id),
                **kw,
            )

    r.post = lambda body, who=None, slug=None: call(
        "POST", who or r.boss, slug or r.target.slug, json=body
    )
    r.get = lambda slug=None: call("GET", r.boss, slug or r.target.slug)
    yield r
    await lconn.close()


async def rows(pool):
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT approval_id, rule FROM command_grants ORDER BY id")
        return await cur.fetchall()


@pytest.mark.parametrize(
    ("subject", "rule"),
    [
        ("git push origin main", "Bash(git push origin main)"),
        ("  make test \t", "Bash(make test)"),
        ("a && b | c; d $(e)", "Bash(a && b | c; d $(e))"),
    ],
)
async def test_create_grants_exact_rule_and_lists_it(rig, subject, rule):
    rig.board.approvals.append(approval(rig.target, subject=subject))
    before = datetime.now(UTC)
    r = await rig.post({"approval_id": 7})
    assert r.status_code == 201, r.text
    body = r.json()
    assert {k: body[k] for k in ("session", "approval_id", "task_key", "rule", "confirmed_by")} == {
        "session": rig.target.slug,
        "approval_id": 7,
        "task_key": "T-1",
        "rule": rule,
        "confirmed_by": "cg-boss",
    }
    expires = datetime.fromisoformat(body["expires_at"])
    assert (
        before + timedelta(seconds=3600) <= expires <= datetime.now(UTC) + timedelta(seconds=3600)
    )
    listed = (await rig.get()).json()
    assert [g["rule"] for g in listed["items"]] == [rule]
    assert listed["items"][0]["id"] == body["id"]
    assert "push" not in body  # the push is the reconciler's, after the response
    assert await rig.changed() == [rig.target.id]


async def test_ttl_is_honoured(rig):
    rig.board.approvals.append(approval(rig.target))
    before = datetime.now(UTC)
    r = await rig.post({"approval_id": 7, "ttl_seconds": 60})
    expires = datetime.fromisoformat(r.json()["expires_at"])
    assert before + timedelta(seconds=60) <= expires <= datetime.now(UTC) + timedelta(seconds=60)


async def test_expired_grant_is_not_listed(rig):
    rig.board.approvals.append(approval(rig.target))
    await rig.post({"approval_id": 7})
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
    assert (await rig.get()).json()["items"] == []
    async with rig.pool.connection() as conn:
        assert await command_grants.list_live(conn, rig.target.id, datetime.now(UTC)) == []
        now = datetime.now(UTC)
        assert await command_grants.pending_sessions(conn, now) == [rig.target.id]
        assert await command_grants.mark_expired(conn, rig.target.id, now) == 1
        assert await command_grants.pending_sessions(conn, now) == []


@pytest.mark.parametrize(
    ("over", "status", "code"),
    [
        ({"answer": {"choice": 1}}, 422, "approval_not_go"),
        ({"status": "open", "answer": None}, 422, "approval_not_answered"),
        ({"status": "withdrawn", "answer": None}, 422, "approval_not_answered"),
        ({"asking_session": str(uuid.uuid4())}, 404, "approval_not_found"),
        ({"answer": {"choice": False}}, 422, "approval_not_go"),
        ({"answered_via": "chat"}, 422, "approval_not_owner"),
        ({"answered_via": None}, 422, "approval_not_owner"),
        ({"answered_via": "delegate:x"}, 422, "approval_not_owner"),
        ({"subject": "echo )("}, 422, "command_invalid"),
        ({"subject": "echo (a"}, 422, "command_invalid"),
        ({"kind": "question"}, 422, "command_invalid"),
        ({"subject": ""}, 422, "command_invalid"),
        ({"subject": "   "}, 422, "command_invalid"),
        ({"subject": None}, 422, "command_invalid"),
        ({"subject": "ls\nrm -rf /"}, 422, "command_invalid"),
        ({"subject": "ls\rrm"}, 422, "command_invalid"),
        ({"subject": "rm -rf *"}, 422, "command_invalid"),
    ],
)
async def test_refused_approvals_write_no_grant(rig, over, status, code):
    rig.board.approvals_unfiltered = True  # the orchestrator's own guard must hold, not the fake's
    rig.board.approvals.append(approval(rig.target, **over))
    assert_error(await rig.post({"approval_id": 7}), status, code)
    assert await rows(rig.pool) == []
    assert await rig.changed() == []
    assert rig.board.comments == []


async def test_unknown_approval_is_404(rig):
    assert_error(await rig.post({"approval_id": 99}), 404, "approval_not_found")


async def test_approval_asked_by_another_session_is_refused(rig):
    rig.board.approvals_unfiltered = True
    other = await hive(rig.pool, "cg-other")
    rig.board.approvals.append(approval(other))
    assert_error(await rig.post({"approval_id": 7}), 404, "approval_not_found")
    assert await rows(rig.pool) == []


async def test_ttl_over_cap_is_422(rig):
    rig.board.approvals.append(approval(rig.target))
    r = await rig.post({"approval_id": 7, "ttl_seconds": 86401})
    assert_error(r, 422, "ttl_too_long")
    assert await rows(rig.pool) == []


async def test_non_superleader_is_403(rig):
    rig.board.approvals.append(approval(rig.target))
    r = await rig.post({"approval_id": 7}, who=rig.target)
    assert_error(r, 403, "not_superleader")
    assert await rows(rig.pool) == []


async def test_unknown_session_is_404(rig):
    assert_error(await rig.post({"approval_id": 7}, slug="nope"), 404, "not_found")


async def test_duplicate_approval_is_409(rig):
    rig.board.approvals.append(approval(rig.target))
    assert (await rig.post({"approval_id": 7})).status_code == 201
    assert_error(await rig.post({"approval_id": 7}), 409, "grant_exists")
    assert len(await rows(rig.pool)) == 1


async def test_task_comment_names_approval_rule_and_expiry(rig):
    rig.board.approvals.append(approval(rig.target))
    body = (await rig.post({"approval_id": 7})).json()
    (comment,) = rig.board.comments
    assert comment["task_key"] == "T-1"
    expires = datetime.fromisoformat(body["expires_at"]).isoformat()
    assert comment["body"] == (
        "Command grant: approval 7, rule Bash(git push origin main), "
        f"expires {expires}, confirmed by cg-boss."
    )


async def test_comment_failure_does_not_fail_the_grant(rig):
    rig.board.approvals.append(approval(rig.target))
    rig.board.tasks.clear()  # the comment route answers 404
    assert (await rig.post({"approval_id": 7})).status_code == 201
    assert len(await rows(rig.pool)) == 1


async def test_second_grant_after_expiry_is_409(rig):
    rig.board.approvals.append(approval(rig.target))
    assert (await rig.post({"approval_id": 7})).status_code == 201
    async with rig.pool.connection() as conn:
        await conn.execute("UPDATE command_grants SET expires_at = now() - interval '1 second'")
        await command_grants.mark_expired(conn, rig.target.id, datetime.now(UTC))
    assert_error(await rig.post({"approval_id": 7}), 409, "grant_exists")
    assert (await rig.get()).json()["items"] == []
