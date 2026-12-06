"""Chat link guard (S-181, S-187, S-248): a `<chat-send>` may link a web UI page (a host of
`chat_link_hosts`) only into an owner DM room (`chat_link_owner_rooms`). An omitted room is the
bound room: it passes for a session that asks through tasks, never for a `questions: chat` one.
A `questions: links` session's `<chat-send>` must link a spec, task, approval or proposal page
and may not ask a decision in chat."""

from __future__ import annotations

from typing import Any

import pytest
from factories import insert_agent, insert_session
from test_api_agent import IP0, client_for, headers, make_settings, set_ip
from test_envelope_stop import URL, payload, texts

from agents_orchestrator.api.app import create_app

WEB = "https://lab.example.org"
HOSTS = "lab.example.org"
OWNER = "!owner-dm:example.org"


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


async def stop_with(dsn, pool, c, text, *, hosts=HOSTS, turn="t1"):
    settings = make_settings(dsn).model_copy(
        update={
            "chat_link_hosts": [h for h in hosts.split(",") if h],
            "chat_link_owner_rooms": [OWNER],
        }
    )
    blocks = [text] if isinstance(text, str) else text
    async with client_for(create_app(settings, pool), IP0) as http:
        r = await http.post(URL, headers=headers(c["id"]), json=payload(turn, texts(*blocks)))
    assert r.status_code == 200, r.text
    return r.json()


def send(body: str, room: str | None = None) -> str:
    to = f' room="{room}"' if room else ""
    return f'<chat-send reply_to="m1"{to}>{body}</chat-send>'


async def test_link_outside_the_owner_dm_is_refused_once_at_stop(dsn, pool):
    c = await chat_session(pool)
    text = send(f"Please answer on {WEB}/tasks/T-7 thanks")
    out = await stop_with(dsn, pool, c, text)
    assert out["decision"] == "block"
    assert "link_not_allowed" in out["reason"]
    assert "owner DM" in out["reason"] and "plain text" in out["reason"]
    assert await stop_with(dsn, pool, c, text) == {"decision": "allow"}


@pytest.mark.parametrize(
    "link",
    [
        f"{WEB}/approvals",
        f"{WEB}/sessions/someone-else",
        f"{WEB}/specs/S-9/doc/plan.md",
        f"{WEB}/tasks/T-9.",
        f"**{WEB}/approvals**",
        f"_{WEB}/specs/S-9_;",
    ],
)
async def test_any_web_ui_link_is_refused(dsn, pool, link):
    c = await chat_session(pool)
    out = await stop_with(dsn, pool, c, send(f"see {link}"))
    assert out["decision"] == "block" and "link_not_allowed" in out["reason"]


@pytest.mark.parametrize(
    ("questions", "room", "refused"),
    [
        ("chat", OWNER, False),
        ("tasks", OWNER, False),
        ("chat", "!other:example.org", True),
        ("tasks", "!other:example.org", True),
        (None, "!other:example.org", True),
        ("chat", None, True),
        ("tasks", None, False),
        (None, None, False),
    ],
)
async def test_link_rule_by_room(dsn, pool, questions, room, refused):
    c = await chat_session(pool, questions)
    out = await stop_with(dsn, pool, c, send(f"see {WEB}/tasks/T-7", room))
    assert (out["decision"] == "block") is refused


@pytest.mark.parametrize(
    ("body", "hosts"),
    [
        ("PR https://github.com/o/r/pull/12 is green", HOSTS),
        ("no link at all", HOSTS),
        (f"{WEB}/tasks/T-7 and {WEB}/approvals", ""),
    ],
)
async def test_other_hosts_and_no_hosts_pass(dsn, pool, body, hosts):
    c = await chat_session(pool)
    assert await stop_with(dsn, pool, c, send(body), hosts=hosts) == {"decision": "allow"}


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
    out = await stop_with(dsn, pool, c, first)
    assert out["decision"] == "block"
    again = await stop_with(dsn, pool, c, [first, resend])
    assert again == {"decision": "allow"}
    assert await notices(pool) == (["t1"] if told else [])


async def test_apology_notice_goes_to_the_room_of_the_refused_link(dsn, pool):
    c = await chat_session(pool)
    first = send(f"see {WEB}/tasks/T-7", "!other:example.org")
    await stop_with(dsn, pool, c, first)
    await stop_with(dsn, pool, c, [first, "sorry"])
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT room FROM envelope_outbox WHERE kind = 'notice'")
        assert await cur.fetchall() == [("!other:example.org",)]


@pytest.mark.parametrize(
    "body",
    [
        f"answer at {WEB}/tasks/T-7 please",
        f"answer at {WEB}/tasks/T-7.",
        f"{WEB}/approvals",
        f"{WEB}/settings/proposals",
        f"see [x]({WEB}/specs/S-1)",
        f"see ({WEB}/tasks/T-7)",
        f"{WEB}/tasks/T-7 and I replied yesterday",
        f"{WEB}/tasks/T-7 eyes / nose",
    ],
)
async def test_links_session_chat_send_with_a_lab_page_link_is_allowed(dsn, pool, body):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send(body))
    assert out == {"decision": "allow"}


@pytest.mark.parametrize(
    ("body", "code"),
    [
        ("no link at all", "link_required"),
        ("see https://github.com/o/r/pull/1 only", "link_required"),
        (f"see {WEB}/sessions/x", "link_required"),
        (f"see {WEB}", "link_required"),
        (f"answer at {WEB}/tasks/T-7 and reply yes to go", "chat_question"),
        (f'{WEB}/tasks/T-7 Reply "yes" to accept', "chat_question"),
        (f"{WEB}/tasks/T-7 merge? yes / no", "chat_question"),
        (f"{WEB}/tasks/T-7\n1. Merge it?\n2. Deploy", "chat_question"),
        ("reply yes to this", "chat_question"),
    ],
)
async def test_links_session_chat_send_without_a_lab_page_link_or_asking_is_refused(
    dsn, pool, body, code
):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send(body))
    assert out["decision"] == "block" and code in out["reason"]
    again = await stop_with(dsn, pool, c, send(body))
    assert again == {"decision": "allow"}


async def test_links_session_plain_text_to_a_non_owner_room_is_allowed(dsn, pool):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send("plain text, no link", "!other:example.org"))
    assert out == {"decision": "allow"}


@pytest.mark.parametrize("room", [None, OWNER])
async def test_links_session_owner_dm_send_without_a_link_is_still_refused(dsn, pool, room):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send("plain text, no link", room))
    assert out["decision"] == "block" and "link_required" in out["reason"]


async def test_links_session_lab_link_outside_the_owner_dm_is_refused(dsn, pool):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send(f"see {WEB}/tasks/T-7", "!other:example.org"))
    assert out["decision"] == "block" and "link_not_allowed" in out["reason"]


@pytest.mark.parametrize("questions", ["tasks", "chat", None])
async def test_session_without_links_questions_never_needs_a_link(dsn, pool, questions):
    c = await chat_session(pool, questions=questions)
    out = await stop_with(dsn, pool, c, send("reply yes, no link"))
    assert out == {"decision": "allow"}
