"""Chat link guard (S-181, S-187, S-248): a `<chat-send>` may link a web UI page (a host of
`chat_link_hosts`) only into an owner DM room (`chat_link_owner_rooms`). An omitted room is the
bound room: it passes for a session that asks through tasks, never for a `questions: chat` one.
Every post into the owner DM (S-252: a `chat_link_owner_rooms` room, or the bound room of a
`questions: links` session) holds only lab page links plus at most one short neutral sentence,
whoever sends it: a `<chat-send>`, an occupier relay or the HTTP send."""

from __future__ import annotations

import json
from typing import Any

import pytest
from factories import exec_sql, insert_agent, insert_session
from test_agent_session_messaging import alone
from test_api_agent import IP0, client_for, headers, make_settings, set_ip
from test_api_sessions import assert_error
from test_chat_relay import ROOM, Rig
from test_envelope_stop import URL, db_rows, payload, texts

from agents_orchestrator import chat_links
from agents_orchestrator.api.app import create_app
from agents_orchestrator.ingester import envelopes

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


RESEARCH_OFFENDERS = [
    f"The spec is S-248. It has 5 decisions for you; once answered, a hive implements it."
    f" {WEB}/tasks/T-1158",
    f"Your answer to decision 1262 was recorded, re-filed as 1269; one click {WEB}/tasks/T-1",
    f"S-249 has 3 decisions for you: format, importing, who counts as admin. {WEB}/specs/S-249",
    f"work update:\ndelivered: S-240 {WEB}/specs/S-240\nin progress: T-9 {WEB}/tasks/T-9"
    "\nscheduled: the any-rag sync later today",
    f"The any-rag mind-map spec is up: 9 questions are waiting for you {WEB}/specs/S-250",
    f"The session-launch spec is up: 4 questions are waiting for you {WEB}/specs/S-251",
    f"{WEB}/tasks/T-7\n1. Merge it\n2. Deploy",
    f"{WEB}/tasks/T-7 reply yes to go",
]


@pytest.mark.parametrize(
    "body",
    [
        "no link at all",
        "see https://github.com/o/r/pull/1 only",
        f"see {WEB}/sessions/x",
        f"see {WEB}",
        f"answer at {WEB}/tasks/T-7 and reply yes to go",
        f'{WEB}/tasks/T-7 Reply "yes" to accept',
        f"{WEB}/tasks/T-7 merge? yes / no",
        f"{WEB}/tasks/T-7 ready to merge?",
        f"{WEB}/tasks/T-7 please approve the merge",
        f"{WEB}/tasks/T-7 two short ones. Second sentence here.",
        f"{WEB}/tasks/T-7 one two three four five six seven eight nine ten eleven twelve 13",
        "reply yes to this",
        *RESEARCH_OFFENDERS,
    ],
)
async def test_owner_dm_prose_around_links_is_refused(dsn, pool, body):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send(body))
    assert out["decision"] == "block" and "links_only" in out["reason"]
    assert "one short neutral sentence" in out["reason"]
    again = await stop_with(dsn, pool, c, send(body))
    assert again == {"decision": "allow"}


@pytest.mark.parametrize(
    "body",
    [
        f"S-250 {WEB}/specs/S-250\nT-1181 {WEB}/tasks/T-1181\nReady for your review.",
        f"- S-250 {WEB}/specs/S-250\n- approval {WEB}/approvals/12"
        f"\n- P-3 {WEB}/settings/proposals/3",
        f"D-4: {WEB}/tasks/T-1181.2",
    ],
)
async def test_owner_dm_key_and_link_lines_with_one_short_sentence_pass(dsn, pool, body):
    c = await chat_session(pool, questions="links")
    assert await stop_with(dsn, pool, c, send(body)) == {"decision": "allow"}
    assert await stop_with(dsn, pool, c, send(body, OWNER)) == {"decision": "allow"}


@pytest.mark.parametrize("questions", ["tasks", "chat", None])
async def test_owner_dm_guard_holds_for_any_sender_preset(dsn, pool, questions):
    c = await chat_session(pool, questions=questions)
    body = f"S-249 has 3 decisions for you {WEB}/specs/S-249"
    out = await stop_with(dsn, pool, c, send(body, OWNER))
    assert out["decision"] == "block" and "links_only" in out["reason"]


async def test_links_session_plain_text_to_a_non_owner_room_is_allowed(dsn, pool):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send("plain text, no link", "!other:example.org"))
    assert out == {"decision": "allow"}


@pytest.mark.parametrize("room", [None, OWNER])
async def test_links_session_owner_dm_send_without_a_link_is_still_refused(dsn, pool, room):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send("plain text, no link", room))
    assert out["decision"] == "block" and "links_only" in out["reason"]


async def test_links_session_lab_link_outside_the_owner_dm_is_refused(dsn, pool):
    c = await chat_session(pool, questions="links")
    out = await stop_with(dsn, pool, c, send(f"see {WEB}/tasks/T-7", "!other:example.org"))
    assert out["decision"] == "block" and "link_not_allowed" in out["reason"]


@pytest.mark.parametrize("questions", ["tasks", "chat", None])
async def test_session_without_links_questions_never_needs_a_link(dsn, pool, questions):
    c = await chat_session(pool, questions=questions)
    out = await stop_with(dsn, pool, c, send("reply yes, no link"))
    assert out == {"decision": "allow"}


PROSE = f"S-249 has 3 decisions for you {WEB}/specs/S-249"
LINKS = f"S-249 {WEB}/specs/S-249"
GUARDED = {"chat_link_hosts": [HOSTS], "chat_link_owner_rooms": [OWNER]}


@pytest.mark.parametrize(("room", "text", "status"), [(OWNER, PROSE, 422), (ROOM, PROSE, 202)])
async def test_http_send_to_the_owner_dm_is_guarded(pool, dsn, room, text, status):
    rig = Rig(pool, dsn, **GUARDED)
    sender = await alone(pool, "sender-x")
    r = await rig.post(sender, text=text, room=room)
    assert r.status_code == status, r.text
    if status == 422:
        assert_error(r, 422, "links_only")
        assert rig.fake.calls == []


async def test_http_send_of_a_links_session_to_its_bound_room_is_guarded(pool, dsn):
    rig = Rig(pool, dsn, **GUARDED)
    sender = await alone(pool, "sender-x")
    await exec_sql(pool, 'UPDATE sessions SET spec = spec || \'{"questions": "links"}\'')
    async with client_for(rig.app, sender.leader_ip) as http:
        r = await http.post(
            "/agent/v1/chat/messages", json={"text": PROSE}, headers=headers(sender.id)
        )
    assert_error(r, 422, "links_only")


async def test_http_send_without_room_of_a_session_bound_to_the_owner_dm_is_guarded(pool, dsn):
    rig = Rig(pool, dsn, **GUARDED)
    rig.fake.rooms = [{**rig.fake.rooms[0], "room_id": OWNER, "bound": True}]
    sender = await alone(pool, "sender-x")
    r = await rig.post(sender, text=PROSE, room=None)
    assert_error(r, 422, "links_only")
    assert [c.method for c in rig.fake.calls] == ["GET"]


@pytest.mark.parametrize(
    ("occupier", "text", "status"),
    [("links", PROSE, 422), ("links", LINKS, 202), ("tasks", PROSE, 202)],
)
async def test_occupier_relay_into_a_links_session_room_is_guarded(
    pool, dsn, occupier, text, status
):
    rig = Rig(pool, dsn, **GUARDED)
    cron, occ = await rig.pair()
    spec = json.dumps({"questions": occupier})
    await exec_sql(
        pool, "UPDATE sessions SET spec = spec || %s::jsonb WHERE id = %s", (spec, occ.id)
    )
    r = await rig.post(cron, text=text)
    assert r.status_code == status, r.text
    if status == 422:
        assert_error(r, 422, "links_only")
        assert len(rig.fake.calls) == 1
    else:
        assert rig.fake.calls[-1].json() == {"text": f"[cron-x] {text}", "room": ROOM}


@pytest.mark.parametrize("path", ["stop", "ingester"])
@pytest.mark.parametrize(("rooms_down", "refused"), [(False, True), (True, False)])
async def test_bound_owner_room_prose_without_room_is_refused_unless_lookup_fails(
    pool, dsn, path, rooms_down, refused
):
    """A non-links session bound to the owner DM sending prose with no room is refused on the
    Stop hook and the ingester; when the room list fails the send passes (fail open)."""
    rig = Rig(pool, dsn, **GUARDED)
    rig.fake.rooms = [{**rig.fake.rooms[0], "room_id": OWNER, "bound": True}]
    if rooms_down:
        rig.fake.refuse("GET /chat/v1/rooms", 503, "chat_unavailable")
    c = await chat_session(pool, questions="tasks")
    text = send(PROSE)
    if path == "stop":
        async with client_for(rig.app, IP0) as http:
            r = await http.post(URL, headers=headers(c["id"]), json=payload("t1", texts(text)))
        assert r.status_code == 200, r.text
        blocked = r.json()["decision"] == "block"
        assert blocked is refused
        assert (chat_links.LINKS_ONLY in r.json().get("reason", "")) is refused
    else:
        (row,) = await db_rows(pool, "SELECT id FROM agents WHERE session_id = %s", c["id"])
        agent_id = row[0]
        out = await envelopes.assistant_link_refusals(
            pool, rig.app.state.settings, c["id"], agent_id, {"text": text}, rig.app.state.chat_http
        )
        assert list(out.values()) == ([chat_links.LINKS_ONLY] if refused else [])
