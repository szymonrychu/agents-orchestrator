"""The request-free core of the chat relay, shared by the agent routes (`api/chat.py`) and the
envelope relay worker (`envelope_outbox/worker.py`).

One call forwards to the chat upstream as the caller's session (`X-Orch-Session`, `X-Orch-Slug`,
`X-Orch-Agent`), hands a `room_bound` conflict to the occupier relay when asked, stamps the
session's last update on a 2xx and records an outbound chat activity. It takes the already
resolved session, so the leader check, the configured check and the body cap stay with the caller.
"""

from __future__ import annotations

import json
import logging
import uuid
from typing import Any
from urllib.parse import quote

import httpx

from agents_orchestrator import chat_client
from agents_orchestrator.api import chat_relay
from agents_orchestrator.api import forward as forward_core
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Pool
from agents_orchestrator.db import chat_activity
from agents_orchestrator.db.sessions import Session
from agents_orchestrator.settings import Settings

log = logging.getLogger(__name__)

STATE_ATTR = "chat_http"  # app.state attribute of the chat upstream client
AGENT_HEADER = "X-Orch-Agent"  # the calling agent, whose workdir holds `files`


def chat_target(
    settings: Settings, timeout: float = forward_core.TIMEOUT_SECONDS
) -> forward_core.Target:
    return forward_core.Target(
        "chat relay",
        settings.chat_url.rstrip("/") + chat_client.UPSTREAM_PREFIX,
        settings.chat_token,
        STATE_ATTR,
        "chat_unavailable",
        timeout,
    )


async def relay_call(
    pool: Pool,
    http: httpx.AsyncClient,
    settings: Settings,
    target: forward_core.Target,
    own: Session,
    agent_id: uuid.UUID,
    method: str,
    path: str,
    body: bytes | None,
    *,
    query: str | None = None,
    counts_as_update: bool = False,
    relay_bound: bool = False,
    records_activity: bool = False,
    retry_after: list[str] | None = None,
) -> tuple[int, bytes]:
    """Forward one call and return the upstream status and body (the occupier never in it).

    Raises `ApiError` like `forward_http` (503 unavailable) and `chat_relay.relay`.
    """
    status, content = await forward_core.forward_http(
        http,
        target,
        method,
        path,
        body,
        str(own.id),
        own.slug,
        query=query,
        extra_headers={AGENT_HEADER: str(agent_id)},
        retry_after=retry_after,
    )
    occupier = chat_relay.occupier_of(status, content) if relay_bound else None
    if occupier is not None:
        assert body is not None
        response = await chat_relay.relay(
            http, pool, settings, target, agent_id, own, body, occupier, content
        )
        status, content = response.status_code, bytes(response.body)
    else:
        content = chat_relay.without_occupier(content)
    if counts_as_update:
        await forward_core.touch_on_success(pool, own.id, status)
    if records_activity:
        await record_out(pool, own.id, agent_id, status)
    return status, content


async def record_out(pool: Pool, session_id: Any, agent_id: Any, status: int) -> None:
    """Record an outbound chat activity of the caller after a 2xx. Best effort like
    `touch_on_success`: the post already happened, so a failed write is only logged."""
    if not 200 <= status < 300:
        return
    try:
        async with pool.connection() as conn:
            await chat_activity.record(conn, session_id, agent_id, "out")
    except Exception:
        log.exception("chat relay: could not record activity of session %s", session_id)


_UNSET: Any = object()
"""A room lookup that could not be answered (never memoised), as opposed to None: no room."""


async def bound_room(
    pool: Pool, http: httpx.AsyncClient, settings: Settings, own: Session, agent_id: uuid.UUID
) -> Any:
    """The room id the session is bound to, from the upstream room list of the caller (S-252:
    the owner DM guard keys on the destination room, and an omitted room is the bound one).

    None when the session is bound to no room or the chat is not configured; `_UNSET` when the
    upstream cannot answer. The guard falls back to the session's `questions` for both."""
    if not settings.chat_available:
        return None
    try:
        status, content = await relay_call(
            pool, http, settings, chat_target(settings), own, agent_id, "GET", "/rooms", None
        )
        if status != 200:
            return _UNSET
        rooms = json.loads(content)["rooms"]
    except (ApiError, ValueError, KeyError, TypeError):
        return _UNSET
    for room in rooms if isinstance(rooms, list) else []:
        if isinstance(room, dict) and room.get("bound") is True:
            return room.get("room_id") if isinstance(room.get("room_id"), str) else None
    return None


class RoomLookup:
    """Where a post of one agent lands, for the owner DM guard (S-252), looked up upstream
    lazily and memoised: the room list once and each `reply_to` once, so share one per Stop
    request or ingest batch. A lookup the upstream could not answer is never memoised: the next
    call asks again.

    The destination is the explicit `room`; else the room of an `s<n>` `reply_to` (a send of
    the session: `GET /messages/s<n>`); else the bound room (an `m<n>` reply quotes a message
    of the history, which is the bound room's)."""

    def __init__(
        self, pool: Pool, http: httpx.AsyncClient, settings: Settings, agent_id: uuid.UUID
    ) -> None:
        self._pool, self._http, self._settings, self._agent_id = pool, http, settings, agent_id
        self._bound: Any = _UNSET
        self._replies: dict[tuple[uuid.UUID, str], str | None] = {}

    async def bound(self, own: Session) -> str | None:
        if self._bound is _UNSET:
            self._bound = await bound_room(
                self._pool, self._http, self._settings, own, self._agent_id
            )
        return None if self._bound is _UNSET else self._bound

    async def reply_room(self, own: Session, ref: str) -> str | None:
        key = (own.id, ref)
        if key not in self._replies:
            room = await self._lookup_reply(own, ref)
            if room is _UNSET:
                return None
            self._replies[key] = room
        return self._replies[key]

    async def _lookup_reply(self, own: Session, ref: str) -> Any:
        settings = self._settings
        if not settings.chat_available:
            return None
        path = f"/messages/{quote(ref, safe='')}"
        try:
            status, content = await relay_call(
                self._pool,
                self._http,
                settings,
                chat_target(settings),
                own,
                self._agent_id,
                "GET",
                path,
                None,
            )
            room = json.loads(content).get("room_id") if status == 200 else _UNSET
        except (ApiError, ValueError, AttributeError):
            return _UNSET
        return room if isinstance(room, str) else _UNSET

    async def owner_dm(self, own: Session, room: str | None, reply_to: str | None = None) -> bool:
        """True when a post of `own` with `room` and `reply_to` lands in the owner DM: a
        `chat_link_owner_rooms` room, or the bound room of a `questions: links` session. A reply
        to a send whose room cannot be read counts as the owner DM (the strictest rule)."""
        owners = self._settings.chat_link_owner_rooms
        links = own.spec.questions == "links"
        if not (links or owners):
            return False
        dest = room
        if room is None:
            if reply_to is not None and reply_to[:1] in ("s", "S"):
                dest = await self.reply_room(own, reply_to)
                if dest is None:
                    return True
            else:
                dest = await self.bound(own)
        if dest in owners:
            return True
        return links and (dest is None or dest == await self.bound(own))
