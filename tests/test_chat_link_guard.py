"""Chat link guard (S-181): a `questions: chat` session's `<chat-send>` may not link the web UI
page of its own session, of a task or spec carrying its own questions, or the approvals page."""

from __future__ import annotations

import logging
from typing import Any

import httpx
import pytest
from factories import insert_agent, insert_session
from test_api_agent import IP0, client_for, headers, make_settings, set_ip
from test_envelope_stop import URL, payload, texts

from agents_orchestrator.api.app import create_app

WEB = "https://lab.example.org"
HOSTS = "lab.example.org"


async def chat_session(pool, questions: str | None = "chat"):
    spec: dict[str, Any] = {"replicas": 1, "max_replicas": 4}
    if questions is not None:
        spec["questions"] = questions
    c = await insert_session(pool, spec=spec, slug=None)
    a0 = await insert_agent(pool, c["id"], ordinal=0, ready=True)
    await set_ip(pool, a0["id"], IP0)
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 1, now(), 'start')",
            (c["id"], a0["id"]),
        )
    return c


def taskboard(c, own: set[str], *, fail: bool = False):
    """A taskboard stand-in: `own` task keys carry a decision asked by session `c`; a spec
    `S-<n>` lists task `T-<n>`; every other task carries a decision of another session."""
    seen: list[httpx.Request] = []

    def task(key: str) -> dict[str, Any]:
        asker = str(c["id"]) if key in own else "other-session"
        return {"key": key, "decisions": [{"id": 1, "asking_session": asker, "kind": "decision"}]}

    async def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if fail:
            return httpx.Response(503)
        path = request.url.path
        if path.startswith("/taskboard/api/v1/tasks/"):
            return httpx.Response(200, json=task(path.rsplit("/", 1)[1]))
        spec = request.url.params.get("spec")
        items = [task("T-" + spec.removeprefix("S-"))] if spec else []
        return httpx.Response(200, json={"items": items, "next_cursor": None})

    return handler, seen


async def stop_with(dsn, pool, c, text, *, hosts=HOSTS, own=frozenset(), fail=False, turn="t1"):
    settings = make_settings(dsn).model_copy(
        update={
            "chat_link_hosts": [h for h in hosts.split(",") if h],
            "taskboard_url": "http://taskboard.test:9002",
            "taskboard_token": "tb-token",
        }
    )
    blocks = [text] if isinstance(text, str) else text
    app = create_app(settings, pool)
    handler, seen = taskboard(c, set(own), fail=fail)
    app.state.taskboard_http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    async with client_for(app, IP0) as http:
        r = await http.post(URL, headers=headers(c["id"]), json=payload(turn, texts(*blocks)))
    assert r.status_code == 200, r.text
    return r.json(), seen


def send(body: str) -> str:
    return f'<chat-send reply_to="m1">{body}</chat-send>'


async def test_own_task_link_is_refused_once_at_stop(dsn, pool):
    c = await chat_session(pool)
    text = send(f"Please answer on {WEB}/tasks/T-7 thanks")
    out, seen = await stop_with(dsn, pool, c, text, own={"T-7"})
    assert out["decision"] == "block"
    assert "link_not_allowed" in out["reason"]
    assert "without the link" in out["reason"] and "plain text" in out["reason"]
    assert seen[0].headers["X-Orch-Session"] == str(c["id"])
    again, _ = await stop_with(dsn, pool, c, text, own={"T-7"})
    assert again == {"decision": "allow"}


@pytest.mark.parametrize(
    "link",
    [
        f"{WEB}/approvals",
        f"{WEB}/approvals/open?project=x",
        "{web}/sessions/{id}",
        "{web}/sessions/{slug}/chat",
        f"{WEB}/specs/S-9/doc/plan.md",
        f"{WEB}/tasks/T-9.",
        f"{WEB}/tasks/T-9,",
        f"{WEB}/tasks/T-9!?",
        f"**{WEB}/approvals**",
        f"_{WEB}/specs/S-9_;",
    ],
)
async def test_links_about_own_questions_are_refused(dsn, pool, link):
    c = await chat_session(pool)
    url = link.format(web=WEB, id=c["id"], slug=c["slug"])
    out, _ = await stop_with(dsn, pool, c, send(f"see {url}"), own={"T-9"})
    assert out["decision"] == "block" and "link_not_allowed" in out["reason"]


@pytest.mark.parametrize(
    "body",
    [
        f"other session asks: {WEB}/tasks/T-8",
        f"its spec: {WEB}/specs/S-8",
        "PR https://github.com/o/r/pull/12 is green",
        "{web}/sessions/someone-else",
        "no link at all",
    ],
)
async def test_other_links_pass(dsn, pool, body):
    c = await chat_session(pool)
    out, _ = await stop_with(dsn, pool, c, send(body.format(web=WEB)), own={"T-7"})
    assert out == {"decision": "allow"}


@pytest.mark.parametrize(("questions", "hosts"), [(None, HOSTS), ("tasks", HOSTS), ("chat", "")])
async def test_guard_is_off_for_default_sessions_and_without_hosts(dsn, pool, questions, hosts):
    c = await chat_session(pool, questions)
    text = send(f"{WEB}/tasks/T-7 and {WEB}/approvals")
    out, seen = await stop_with(dsn, pool, c, text, hosts=hosts, own={"T-7"})
    assert out == {"decision": "allow"} and seen == []


async def test_taskboard_error_fails_open_with_a_warning(dsn, pool, caplog):
    c = await chat_session(pool)
    caplog.set_level(logging.WARNING)
    out, seen = await stop_with(dsn, pool, c, send(f"{WEB}/tasks/T-7"), own={"T-7"}, fail=True)
    assert out == {"decision": "allow"} and seen
    assert "chat link guard" in caplog.text


async def notices(pool):
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT turn_id FROM envelope_outbox WHERE kind = 'notice'")
        return [r[0] for r in await cur.fetchall()]


@pytest.mark.parametrize(
    ("resend", "told"),
    [
        (send(f"still {WEB}/tasks/T-7"), True),
        ("sorry, fixing it", True),
        (send("Which option do you pick, A or B?"), False),
    ],
)
async def test_failed_link_retry_queues_the_apology_notice(dsn, pool, resend, told):
    c = await chat_session(pool)
    first = send(f"Please answer on {WEB}/tasks/T-7")
    out, _ = await stop_with(dsn, pool, c, first, own={"T-7"})
    assert out["decision"] == "block"
    again, _ = await stop_with(dsn, pool, c, [first, resend], own={"T-7"})
    assert again == {"decision": "allow"}
    assert await notices(pool) == (["t1"] if told else [])
