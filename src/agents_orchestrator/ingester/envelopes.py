"""Envelopes in an agent's own text, projected to `envelope_outbox` (S-70, S-71).

A fresh main-chain `assistant_text` is parsed with `agents_common.envelope` over the chat and
hive tags (`REGISTRY`, one index space); each envelope becomes a `queued` row and each parse
error an `invalid` row, in the transaction that stores the event. The chat tags, `<session-
send>` and `<project-post>` need the session's leadership: a caller that does not lead gets
`invalid` `not_leader` rows for those tags only. `<agent-send>` may come from any agent (the
relay's core refuses it outside a hive). A `questions: chat` session's `<chat-send>` linking a
web UI page about its own questions (`link_not_allowed`) is `invalid` too (S-181). Rows are
keyed by (agent, wrapper session, event seq, index), so a replay of the event inserts nothing.
"""

from __future__ import annotations

import logging
import re
import uuid
from dataclasses import replace
from typing import Any
from urllib.parse import unquote, urlsplit

import httpx
import psycopg
from agents_common.envelope import (
    CHAT_TAGS,
    HIVE_TAGS,
    Envelope,
    EnvelopeError,
    merge_registries,
    parse,
)
from psycopg_pool import AsyncConnectionPool

from agents_orchestrator import taskboard_client
from agents_orchestrator.api.scope import scope_of
from agents_orchestrator.db import envelope_outbox, leadership
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.db.envelope_outbox import Row
from agents_orchestrator.envelope_outbox.worker import tell_row
from agents_orchestrator.settings import Settings

REGISTRY = merge_registries(CHAT_TAGS, HIVE_TAGS)
MARKERS = tuple(f"<{family}" for family in REGISTRY.families)

_ERROR_TAG = re.compile(r"<([a-z]+-[a-z]+)")
_URL = re.compile(r"https?://[^\s<>\"'()\[\]]+", re.IGNORECASE)
_KEY = re.compile(r"[TS]-\d+", re.IGNORECASE)
_TRAILING = ".,;:!?*_~`"
LINK_NOT_ALLOWED = "link_not_allowed"
LINK_ERROR = (
    "a questions: chat session may not link its own session, a task or spec carrying its own"
    " questions, or the approvals page"
)

log = logging.getLogger(__name__)


def has_marker(text: str) -> bool:
    """The fast path: True when the text may hold an envelope of a registered family."""
    return any(m in text for m in MARKERS)


def kind_of(tag: str) -> str:
    """The outbox kind of a tag, by its family for an unknown tag of a known family."""
    if tag == "chat-react":
        return "react"
    if tag.startswith("session-"):
        return "session"
    if tag.startswith("agent-"):
        return "agent"
    if tag.startswith("project-"):
        return "project_post"
    return "send"


def needs_leader(tag: str) -> bool:
    return not tag.startswith("agent-")


def is_main_chain(data: dict[str, Any]) -> bool:
    """Missing `sidechain` and `agent_id` (an older wrapper) count as the main chain."""
    return not data.get("sidechain") and data.get("agent_id") is None


def _split(value: str | None) -> tuple[str, ...] | None:
    return tuple(v for v in value.split(",") if v) if value else None


def _row(env: Envelope, common: dict[str, Any]) -> Row:
    attrs = env.attrs
    kind = kind_of(env.tag)
    if kind == "react":
        return Row(
            kind=kind,
            envelope_index=env.index,
            reply_to=attrs.get("to"),
            react_key=attrs.get("key"),
            **common,
        )
    if kind == "send":
        return Row(
            kind=kind,
            envelope_index=env.index,
            room=attrs.get("room"),
            reply_to=attrs.get("reply_to"),
            files=_split(attrs.get("files")),
            body=env.body,
            **common,
        )
    handled = _split(attrs.get("handled"))
    reply_to = attrs.get("reply_to")
    return Row(
        kind=kind,
        envelope_index=env.index,
        target=attrs.get("to"),
        lane=attrs.get("lane"),
        notify=attrs.get("notify"),
        handled=tuple(int(h) for h in handled) if handled else None,
        project=attrs.get("project"),
        reply_to=reply_to.removeprefix("p") if reply_to else None,
        body=env.body,
        **common,
    )


def _error_tag(err: EnvelopeError) -> str:
    # err.snippet is the opening tag (EnvelopeError has no tag field): prefix match is reliable.
    match = _ERROR_TAG.match(err.snippet)
    return match.group(1) if match else "chat-send"


def _error_row(err: EnvelopeError, common: dict[str, Any]) -> Row:
    return Row(
        kind=kind_of(_error_tag(err)),
        envelope_index=err.index,
        status="invalid",
        error_code="parse_error",
        error=err.message,
        **common,
    )


def _not_leader(r: Row, tag: str, common: dict[str, Any]) -> Row:
    return Row(
        **common,
        kind=r.kind,
        envelope_index=r.envelope_index,
        status="invalid",
        error_code="not_leader",
        error=f"only the leader of a session may send <{tag}>",
    )


def link_guard_on(settings: Settings, session: sessions_repo.Session | None) -> bool:
    return (
        session is not None and session.spec.questions == "chat" and bool(settings.chat_link_hosts)
    )


async def link_not_allowed(
    settings: Settings,
    session: sessions_repo.Session,
    body: str | None,
    http: httpx.AsyncClient,
) -> bool:
    """True when a `<chat-send>` body of a `questions: chat` session links, on a host of
    `chat_link_hosts`, the web UI page of the session itself (`/sessions/<id or slug>`), the
    approvals page, or a task or spec carrying a decision or approval the session asked
    (a taskboard read). Trailing sentence punctuation and markdown emphasis are not part of a
    link. Other links pass; an unreadable taskboard passes with a warning."""
    if not body or not link_guard_on(settings, session):
        return False
    lookups: list[tuple[str, str]] = []
    for match in _URL.finditer(body):
        parts = urlsplit(match.group(0).rstrip(_TRAILING))
        if (parts.hostname or "") not in settings.chat_link_hosts:
            continue
        head, ref = ([unquote(p) for p in parts.path.split("/") if p] + ["", ""])[:2]
        if head == "approvals" or (head == "sessions" and ref in (str(session.id), session.slug)):
            return True
        if head in ("tasks", "specs") and _KEY.fullmatch(ref):
            lookups.append((head, ref.upper()))
    projects = scope_of(session, leader=True)
    for kind, key in dict.fromkeys(lookups):
        try:
            if await taskboard_client.asked_on(
                settings, session.id, session.slug, projects, kind, key, http=http
            ):
                return True
        except taskboard_client.TaskboardUnavailable as exc:
            log.warning("chat link guard: taskboard unavailable (%s), %s %s passes", exc, kind, key)
    return False


async def link_refusals(
    settings: Settings,
    session: sessions_repo.Session | None,
    text: str,
    http: httpx.AsyncClient,
) -> frozenset[int]:
    """Envelope indexes of the `<chat-send>` envelopes in `text` the chat link guard refuses.
    Holds no database connection; the caller's HTTP client serves every taskboard read."""
    if session is None or not link_guard_on(settings, session) or not has_marker(text):
        return frozenset()
    sends = [e for e in parse(text, REGISTRY).envelopes if e.tag == "chat-send" and e.body]
    if not sends:
        return frozenset()
    return frozenset(
        [e.index for e in sends if await link_not_allowed(settings, session, e.body, http)]
    )


async def assistant_link_refusals(
    pool: AsyncConnectionPool,
    settings: Settings,
    http: httpx.AsyncClient,
    session_id: uuid.UUID,
    agent_id: uuid.UUID,
    data: dict[str, Any],
) -> frozenset[int]:
    """`link_refusals` of a fresh `assistant_text` event of a leading agent, read before the
    event's transaction: the session and leadership on a short connection of their own, the
    taskboard with no connection held."""
    text = data.get("text")
    if not settings.chat_link_hosts or not isinstance(text, str) or not has_marker(text):
        return frozenset()
    if not is_main_chain(data):
        return frozenset()
    async with pool.connection() as conn:
        session = await sessions_repo.get(conn, session_id)
        if session is None or not link_guard_on(settings, session):
            return frozenset()
        if not await leadership.leads(conn, session_id, agent_id, alone=session.spec.alone):
            return frozenset()
    return await link_refusals(settings, session, text, http)


def _link_checked(r: Row, tag: str, refused: frozenset[int]) -> Row:
    if tag != "chat-send" or r.status != "queued" or r.envelope_index not in refused:
        return r
    return replace(r, status="invalid", error_code=LINK_NOT_ALLOWED, error=LINK_ERROR)


async def project_assistant_text(
    conn: psycopg.AsyncConnection,
    *,
    session_id: uuid.UUID,
    agent_id: uuid.UUID,
    wrapper_session_id: str,
    event_seq: int,
    data: dict[str, Any],
    link_refused: frozenset[int] = frozenset(),
) -> list[dict[str, Any]]:
    """Store the event's envelope rows. Returns the rows to tell the agent about once the
    caller's transaction has committed (`tell_refused`): the notice must not go out before it."""
    text = data.get("text")
    if not isinstance(text, str) or not has_marker(text) or not is_main_chain(data):
        return []
    parsed = parse(text, REGISTRY)
    if not parsed.envelopes and not parsed.errors:
        return []
    turn_id = data.get("turn_id")
    common: dict[str, Any] = {
        "session_id": session_id,
        "agent_id": agent_id,
        "wrapper_session_id": wrapper_session_id,
        "event_seq": event_seq,
        "turn_id": str(turn_id) if turn_id else None,
    }
    tagged = [(e.tag, _row(e, common)) for e in parsed.envelopes] + [
        (_error_tag(e), _error_row(e, common)) for e in parsed.errors
    ]
    if any(needs_leader(tag) for tag, _ in tagged):
        session = await sessions_repo.get(conn, session_id)
        leads = session is not None and await leadership.leads(
            conn, session_id, agent_id, alone=session.spec.alone
        )
        if not leads:
            tagged = [
                (tag, _not_leader(r, tag, common) if needs_leader(tag) else r) for tag, r in tagged
            ]
    if link_refused:
        tagged = [(tag, _link_checked(r, tag, link_refused)) for tag, r in tagged]
    rows = [r for _, r in tagged]
    inserted = await envelope_outbox.insert_rows(conn, rows)
    if common["turn_id"] is not None:
        return []
    # Without a turn the Stop gate cannot see the row: the agent is told after commit.
    # Only rows this call inserted: a re-ingested event stays silent.
    refused = [stored for stored in inserted if stored["status"] == "invalid"]
    for stored in refused:
        log.warning(
            "invalid envelope row without turn_id agent_id=%s event_seq=%s"
            " envelope_index=%s error_code=%s",
            agent_id,
            event_seq,
            stored["envelope_index"],
            stored["error_code"],
        )
    return refused


async def tell_refused(conn: psycopg.AsyncConnection, rows: list[dict[str, Any]]) -> None:
    """Queue the `refused` notice of each row from `project_assistant_text`; call it only after
    the transaction that inserted the rows is committed."""
    for stored in rows:
        await tell_row(conn, stored, "refused", stored["error_code"])
