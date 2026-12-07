"""Chat relay (`/agent/v1/chat`), served only on the agent port (design D2, D5, D12).

Agents no longer call these routes for messages: they write a <chat-send> envelope in their own
text and the envelope relay (`envelope_outbox/worker.py`, through `chat_core`) delivers it. The
routes stay, undocumented to agents (decision 794).

A session leader reaches the user's chat through the orchestrator: every route runs
`require_agent`, then the leader check of `session_send` (403 `not_leader`), then requires the
chat upstream configured (503 `chat_unconfigured`), then caps the body at 256 KiB (413
`payload_too_large`) and forwards the call to `{ORCH_CHAT_URL}/chat/v1/...`. The forwarded request
carries only the chat bearer (`ORCH_CHAT_TOKEN`), `X-Orch-Session` and `X-Orch-Slug` of the caller
(the slug read from the sessions repo), and for a POST or PUT the body and `Content-Type:
application/json` (a GET or DELETE carries no body); no inbound header and never the agent token.
The upstream status and JSON body come back unchanged, except that the `occupier` field of a
409 `room_bound` never reaches the agent, and `POST /messages` answered 409 `room_bound` with an
occupier is relayed through the occupier's session (`chat_relay`, 202 `relayed`). A `POST
/messages` into the owner DM (a `chat_link_owner_rooms` room, or no room from a `questions: links`
session or a session bound to an owner room) that is not only lab page links plus at most one
short neutral sentence is answered 422 `links_only` before it is forwarded (S-252). A connection
error, a timeout or a non-JSON answer is 503 `chat_unavailable`.
The room notes routes (`/notes`, `/notes/sections/{section}`) are relayed the same way;
the upstream resolves the room from the caller's session binding, so no route takes a room.
The history and attachment routes (`GET /history`, `POST /attachments`, `GET /attachments/{id}`)
are relayed like notes: the query string of a history read goes through as is, the room comes from
the binding upstream, and none of the three counts as a chat update.
The orchestrator does not validate the bodies (the upstream does) and stores nothing. Log lines
carry the method, path and status only, never a token or a body.
"""

from __future__ import annotations

import json
import logging
import uuid
from typing import Annotated, Any
from urllib.parse import quote

import httpx
from fastapi import APIRouter, FastAPI, Query, Request, Response
from pydantic import BaseModel, ConfigDict

from agents_orchestrator import chat_client, chat_links
from agents_orchestrator.api import chat_core, chat_relay
from agents_orchestrator.api import forward as forward_core
from agents_orchestrator.api.agent import Caller, _leads, _session
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Cfg, Pool
from agents_orchestrator.db.sessions import Session
from agents_orchestrator.settings import Settings

log = logging.getLogger(__name__)
router = APIRouter(prefix="/agent/v1/chat", tags=["agent"])

MAX_BODY_BYTES = forward_core.MAX_BODY_BYTES
TIMEOUT_SECONDS = forward_core.TIMEOUT_SECONDS
UPSTREAM_PREFIX = chat_client.UPSTREAM_PREFIX
AGENT_HEADER = chat_core.AGENT_HEADER


def client(app: FastAPI) -> httpx.AsyncClient:
    """The app's upstream client, created on first use; tests set `app.state.chat_http`."""
    return forward_core.client(app, chat_core.STATE_ATTR)


async def close_client(app: FastAPI) -> None:
    await forward_core.close_client(app, chat_core.STATE_ATTR)


class ChatMessageIn(BaseModel):
    """A chat message as the upstream reads it (OpenAPI only; the upstream validates it).

    `text` may be omitted when `files` is given. `files`: workdir-relative paths of files to send
    after the text; the room must allow agent files.
    """

    model_config = ConfigDict(extra="forbid")

    text: str | None = None
    files: list[str] = []
    room: str | None = None
    reply_to: str | None = None


class ChatNoteSectionIn(BaseModel):
    """A replacement of one notes section as the upstream reads it (OpenAPI only; the upstream
    validates it, the section key included)."""

    model_config = ConfigDict(extra="forbid")

    body: str
    expected_version: int


class ChatReactionIn(BaseModel):
    """A reaction as the upstream reads it (OpenAPI only; the upstream validates it)."""

    model_config = ConfigDict(extra="forbid")

    to: str
    key: str


class ChatAttachmentIn(BaseModel):
    """An attachment fetch as the upstream reads it (OpenAPI only; the upstream validates it).

    `id`: the id of a past message of the bound room that has an attachment.
    """

    model_config = ConfigDict(extra="forbid")

    id: str


_PASS_THROUGH = {"description": "The chat upstream's status and JSON body, unchanged"}
_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: {"description": "unauthorized: missing or invalid agent credentials"},
    403: {"description": "forbidden (not a live agent pod) or not_leader"},
    503: {"description": "chat_unconfigured or chat_unavailable"},
}
_POST_RESPONSES: dict[int | str, dict[str, Any]] = {
    **_RESPONSES,
    413: {"description": "payload_too_large: a POST or PUT body exceeds 256 KiB"},
}


def _json_body(model: type[BaseModel]) -> dict[str, Any]:
    schema = {"application/json": {"schema": model.model_json_schema()}}
    return {"requestBody": {"required": True, "content": schema}}


async def _guard_owner_dm(
    request: Request, pool: Pool, settings: Settings, own: Session, agent_id: uuid.UUID, body: bytes
) -> None:
    """422 `links_only` for a message into the owner DM that is not links only (S-252), unless it
    replies to an owner message (T-1220). A body that is not a JSON object, or has neither a string
    `text` nor `files`, is left to the upstream to refuse; a files-only post into the owner DM holds
    no link and is refused. The destination (`chat_core.RoomLookup`) is looked up upstream only
    when it can matter."""
    try:
        data = json.loads(body)
    except ValueError:
        return
    if not isinstance(data, dict):
        return
    text, files = data.get("text"), data.get("files")
    if not (isinstance(text, str) or (text is None and files)):
        return
    room, reply_to = data.get("room"), data.get("reply_to")
    lookup = chat_core.RoomLookup(
        pool, forward_core.client(request.app, chat_core.STATE_ATTR), settings, agent_id
    )
    reply_to = reply_to if isinstance(reply_to, str) else None
    owner = await lookup.owner_dm(own, room if isinstance(room, str) else None, reply_to)
    if chat_links.links_only_refused(settings, owner, text, reply_to):
        raise ApiError(422, chat_links.LINKS_ONLY, chat_links.LINKS_ONLY_TEXT)


def _target(settings: Settings) -> forward_core.Target:
    return chat_core.chat_target(settings, TIMEOUT_SECONDS)


async def _relay(
    request: Request,
    agent: Caller,
    pool: Pool,
    settings: Cfg,
    method: str,
    path: str,
    *,
    counts_as_update: bool = False,
    relay_bound: bool = False,
    records_activity: bool = False,
    owner_guard: bool = False,
) -> Response:
    async with pool.connection() as conn:
        own = await _session(conn, agent)
        if not await _leads(conn, agent, own):
            raise ApiError(403, "not_leader", "only the leader of a session can use the chat")
    if not settings.chat_available:
        raise ApiError(503, "chat_unconfigured", "no chat upstream is configured")
    body = await forward_core.capped_body(request) if method in ("POST", "PUT") else None
    if owner_guard and body is not None:
        await _guard_owner_dm(request, pool, settings, own, agent.id, body)
    status, content = await chat_core.relay_call(
        pool,
        forward_core.client(request.app, chat_core.STATE_ATTR),
        settings,
        _target(settings),
        own,
        agent.id,
        method,
        path,
        body,
        query=request.scope.get("query_string", b"").decode("latin-1"),
        counts_as_update=counts_as_update,
        relay_bound=relay_bound,
        records_activity=records_activity,
    )
    return Response(content, status, media_type="application/json")


@router.get(
    "/rooms",
    summary="Rooms the caller's session may post to (leader only)",
    responses={200: _PASS_THROUGH, **_RESPONSES},
)
async def rooms(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "GET", "/rooms")


@router.post(
    "/messages",
    status_code=202,
    summary="Send a message to the chat (leader only)",
    responses={
        202: {
            "description": "The chat upstream's status and JSON body, unchanged, or ChatRelayed"
            " when the room is held by another session and the post was relayed through it",
            "content": {"application/json": {"schema": chat_relay.ChatRelayed.model_json_schema()}},
        },
        **_POST_RESPONSES,
        409: {
            "description": "room_bound or another upstream conflict, or files_not_relayable: the"
            " room is held by another session and the body has files"
        },
        422: {
            "description": "links_only: a message into the owner DM holds more than lab page"
            " links and one short neutral sentence (S-252), or an upstream validation error",
            "content": {
                "application/json": {"schema": {"$ref": "#/components/schemas/HTTPValidationError"}}
            },
        },
    },
    openapi_extra=_json_body(ChatMessageIn),
)
async def send_message(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(
        request,
        agent,
        pool,
        settings,
        "POST",
        "/messages",
        counts_as_update=True,
        relay_bound=True,
        records_activity=True,
        owner_guard=True,
    )


@router.post(
    "/reactions",
    status_code=202,
    summary="React to a chat message (leader only)",
    responses={202: _PASS_THROUGH, **_POST_RESPONSES},
    openapi_extra=_json_body(ChatReactionIn),
)
async def send_reaction(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "POST", "/reactions", records_activity=True)


@router.get(
    "/messages/{send_id}",
    summary="Delivery status of a send of the caller's session (leader only)",
    responses={200: _PASS_THROUGH, **_RESPONSES},
)
async def message_status(
    send_id: str, request: Request, agent: Caller, pool: Pool, settings: Cfg
) -> Response:
    return await _relay(request, agent, pool, settings, "GET", f"/messages/{_segment(send_id)}")


def _segment(name: str) -> str:
    """One path segment: dots are encoded too, so `.` and `..` cannot walk up the path."""
    return quote(name, safe="").replace(".", "%2E")


@router.get(
    "/notes",
    summary="The notes of the room bound to the caller's session (leader only)",
    responses={200: _PASS_THROUGH, **_RESPONSES},
)
async def notes_get(
    request: Request,
    agent: Caller,
    pool: Pool,
    settings: Cfg,
    section: Annotated[
        str | None,
        Query(description="Read only this section (the upstream validates the key)"),
    ] = None,
) -> Response:
    return await _relay(request, agent, pool, settings, "GET", "/notes")


@router.put(
    "/notes/sections/{section}",
    summary="Replace one section of the notes of the room bound to the caller's session"
    " (leader only)",
    responses={200: _PASS_THROUGH, **_POST_RESPONSES},
    openapi_extra=_json_body(ChatNoteSectionIn),
)
async def notes_section_put(
    section: str, request: Request, agent: Caller, pool: Pool, settings: Cfg
) -> Response:
    return await _relay(
        request, agent, pool, settings, "PUT", f"/notes/sections/{_segment(section)}"
    )


@router.get(
    "/history",
    summary="Past messages of the room bound to the caller's session (leader only)",
    responses={200: _PASS_THROUGH, **_RESPONSES},
)
async def history(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "GET", "/history")


@router.post(
    "/attachments",
    status_code=202,
    summary="Fetch the attachment of a past chat message; it arrives as a new turn (leader only)",
    responses={202: _PASS_THROUGH, **_POST_RESPONSES},
    openapi_extra=_json_body(ChatAttachmentIn),
)
async def attachment_fetch(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "POST", "/attachments")


@router.get(
    "/attachments/{request_id}",
    summary="Status of an attachment fetch of the caller's session (leader only)",
    responses={200: _PASS_THROUGH, **_RESPONSES},
)
async def attachment_status(
    request_id: str, request: Request, agent: Caller, pool: Pool, settings: Cfg
) -> Response:
    return await _relay(
        request, agent, pool, settings, "GET", f"/attachments/{_segment(request_id)}"
    )
