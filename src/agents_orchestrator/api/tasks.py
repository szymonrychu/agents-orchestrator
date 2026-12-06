"""Taskboard relay (`/agent/v1/tasks`), served only on the agent port.

An agent session reaches agents-taskboard through the orchestrator, which vouches for its identity:
every route runs `require_agent`, then requires the taskboard upstream configured (503
`taskboard_unconfigured`), then caps the body at 256 KiB (413 `payload_too_large`) and forwards the
call to `{ORCH_TASKBOARD_URL}/taskboard/api/v1/tasks/...`. There is no trigger-session refusal and
no leader check (leader decision 2026-11-02): trigger-created sessions may use the relay, they still
cannot answer decisions because answering exists only on the web listener, so the relay does not
forward `.../answer` (decisions, approvals) nor `/stream`: any path outside the allowed set is 404
`not_found` here. The forwarded request carries only the taskboard bearer
(`ORCH_TASKBOARD_TOKEN`), `X-Orch-Session` and
`X-Orch-Slug` of the caller (slug read from the sessions repo), `X-Orch-Projects` (the caller's
project scope, `scope.scope_of`: `*` for a superleader, else its project, read live), and for a body
`Content-Type: application/json`; no inbound header and never the agent token. On `GET tasks` a
`labels=mine` parameter becomes one `label` parameter per label of the calling session; an
unlabelled session gets an empty page without calling the upstream. The upstream status and JSON
body come back unchanged; a connection error, a timeout or a non-JSON answer is 503
`taskboard_unavailable`. The relay stores nothing and logs method, path and status only.

A session whose spec has `questions: chat` asks the user in chat (S-181): its POST to
`/tasks/{key}/decisions` or `/tasks/{key}/approvals` without an `answered` object is 409
`ask_in_chat` (the message is the hint); with one it is forwarded unchanged, so it records the
question and the chat answer. Withdraws and every other session are unchanged.
"""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import parse_qsl, urlencode

import httpx
from fastapi import APIRouter, FastAPI, Request, Response

from agents_orchestrator.api import ack as ack_core
from agents_orchestrator.api import forward as forward_core
from agents_orchestrator.api.agent import Caller, _leads, _session
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.scope import projects_header
from agents_orchestrator.api.sessions import Cfg, Pool
from agents_orchestrator.settings import Settings
from agents_orchestrator.taskboard_client import HTTP_STATE_ATTR, UPSTREAM_PREFIX

router = APIRouter(prefix="/agent/v1/tasks", tags=["agent"])
summary_router = APIRouter(prefix="/agent/v1/projects", tags=["agent"])
approvals_router = APIRouter(prefix="/agent/v1/approvals", tags=["agent"])

MAX_BODY_BYTES = forward_core.MAX_BODY_BYTES
TIMEOUT_SECONDS = forward_core.TIMEOUT_SECONDS
STATE_ATTR = HTTP_STATE_ATTR

_ID = r"[A-Za-z0-9_-]+"
_KEY = r"T-[0-9]+"
_ALLOWED = re.compile(
    rf"/tasks(?:|/{_KEY}(?:|/comments|/todo|/todo/{_ID}|/deps|/decisions"
    rf"|/decisions/{_ID}/withdraw|/approvals))"
)
# The relayed writes answered with a `WriteAck` (decision 926): the single-object writes whose
# upstream answer is the written object's view (taskboard SpecDetail, SpecComment, Plan,
# StepsVersion; every mindmap write). Every other write keeps the full upstream body (fail
# closed): the task writes, the spec create and document PUT, the steps push and the claimed
# step are shaped by the plugin itself (plan ruling on 925/926), and a collection answer such as
# the queue move must not be cut down to an ack.
_SPEC = r"/specs/S-[0-9]+"
_ACKED = re.compile(
    rf"{_SPEC}|{_SPEC}/comments(?:|/[0-9]+/resolve|/[0-9]+/dismiss)|{_SPEC}/plan"
    rf"|{_SPEC}/steps/order"
    r"|/maps(?:|/[^/]+(?:|/nodes|/directions|/links))|/nodes/[^/]+(?:|/growth-areas|/links)"
    r"|/growth-areas/[^/]+|/directions/[^/]+|/edges|/knowledge/notes"
)
_APPROVALS = re.compile(r"/approvals")
# The ask routes a `questions: chat` session may call only to record an answer given in chat
# (S-181): decision_ask and plan_questions_ask post to `/decisions`, approval_ask to
# `/approvals`.
_ASKS = re.compile(rf"/tasks/{_KEY}/(?:decisions|approvals)")
ASK_IN_CHAT_HINT = (
    "ask the user in chat with <chat-send>, then record the question and the answer with answered"
)
_SUMMARY = re.compile(r"/projects/summary")


def client(app: FastAPI) -> httpx.AsyncClient:
    """The app's upstream client, created on first use; tests set `app.state.taskboard_http`."""
    return forward_core.client(app, STATE_ATTR)


async def close_client(app: FastAPI) -> None:
    await forward_core.close_client(app, STATE_ATTR)


def _expand_mine(query: str, labels: list[str]) -> str:
    """The query with `labels=mine` replaced by one `label` parameter per session label."""
    pairs: list[tuple[str, str]] = []
    for key, value in parse_qsl(query, keep_blank_values=True):
        if (key, value) == ("labels", "mine"):
            pairs.extend(("label", label) for label in labels)
        else:
            pairs.append((key, value))
    return urlencode(pairs)


def _is_recorded(answered: Any, upstream_path: str) -> bool:
    """A chat answer counts as recorded with a non-empty answer_ref plus the answer (decisions)
    or the verdict (approvals)."""
    if not isinstance(answered, dict) or not answered.get("answer_ref"):
        return False
    return bool(answered.get("answer" if upstream_path.endswith("/decisions") else "verdict"))


def _refuse_unrecorded_ask(own: Any, method: str, upstream_path: str, body: bytes | None) -> None:
    """409 `ask_in_chat` for an ask without a recorded `answered` object from a `questions: chat`
    session; withdraws, reads and every other session pass."""
    if own.spec.questions != "chat" or method != "POST" or not _ASKS.fullmatch(upstream_path):
        return
    try:
        parsed = json.loads(body or b"")
    except ValueError:
        parsed = None
    if not (isinstance(parsed, dict) and _is_recorded(parsed.get("answered"), upstream_path)):
        raise ApiError(409, "ask_in_chat", ASK_IN_CHAT_HINT)


def _wants_mine(request: Request, upstream_path: str) -> bool:
    query = request.scope.get("query_string", b"").decode("latin-1")
    return (
        request.method == "GET"
        and upstream_path == "/tasks"
        and ("labels", "mine") in parse_qsl(query, keep_blank_values=True)
    )


# Relayed writes that count as a user-visible update of the session (spec 3.2).
_WRITES = frozenset({"POST", "PUT", "PATCH"})
_PASS_THROUGH = {"description": "The taskboard upstream's status and JSON body, unchanged"}
_RESPONSES: dict[int | str, dict[str, Any]] = {
    200: _PASS_THROUGH,
    401: {"description": "unauthorized: missing or invalid agent credentials"},
    403: {"description": "forbidden (not a live agent pod)"},
    404: {"description": "not_found: the path is not one the relay forwards"},
    413: {"description": "payload_too_large: the body exceeds 256 KiB"},
    503: {"description": "taskboard_unconfigured or taskboard_unavailable"},
}
_ASK_RESPONSES: dict[int | str, dict[str, Any]] = {
    **_RESPONSES,
    409: {
        "description": "ask_in_chat: a questions: chat session asked a decision or approval"
        " without answered"
    },
}


def taskboard_target(settings: Settings) -> forward_core.Target:
    """The taskboard upstream; callers check `settings.taskboard_available` first."""
    return forward_core.Target(
        "taskboard relay",
        settings.taskboard_url.rstrip("/") + UPSTREAM_PREFIX,
        settings.taskboard_token,
        STATE_ATTR,
        "taskboard_unavailable",
        TIMEOUT_SECONDS,
    )


async def relay(
    request: Request,
    agent: Caller,
    pool: Pool,
    settings: Settings,
    upstream_path: str,
    allowed: re.Pattern[str],
    *,
    target: forward_core.Target,
    available: bool,
    unconfigured: str,
    mine: bool,
) -> Response:
    """Forward one agent call to `target` as the caller's session.

    `upstream_path` is the whole path under the target base (`/tasks/T-1`, `/specs`) and
    `allowed` must match it in full, else 404 `not_found` without an upstream call. `available`
    False answers 503 `unconfigured`. `mine` turns on the taskboard `labels=mine` expansion of
    `GET /tasks`; every other relay passes False.
    """
    if not allowed.fullmatch(upstream_path):
        raise ApiError(404, "not_found", "no such relay path")
    async with pool.connection() as conn:
        own = await _session(conn, agent)
        leader = await _leads(conn, agent, own)
    if not available:
        raise ApiError(503, unconfigured, "no upstream is configured")
    query = None
    if mine and _wants_mine(request, upstream_path):
        if not own.labels:
            empty = json.dumps({"items": [], "next_cursor": None}).encode()
            return Response(empty, 200, media_type="application/json")
        query = _expand_mine(request.scope.get("query_string", b"").decode("latin-1"), own.labels)
    body = None if request.method == "GET" else await forward_core.capped_body(request)
    _refuse_unrecorded_ask(own, request.method, upstream_path, body)
    status, content = await forward_core.forward(
        request,
        target,
        request.method,
        upstream_path,
        body,
        str(own.id),
        own.slug,
        query=query,
        extra_headers=projects_header(own, leader=leader),
        empty_ok=True,
    )
    if not content and status != 204:
        raise ApiError(503, "taskboard_unavailable", "taskboard relay upstream is unavailable")
    if request.method in _WRITES:
        await forward_core.touch_on_success(pool, own.id, status)
    if request.method in _WRITES and 200 <= status < 300 and _ACKED.fullmatch(upstream_path):
        acked = ack_core.json_ack(content, upstream_path)
        if acked is not None:
            content = acked
    if not content:
        return Response(status_code=status)
    return Response(content, status, media_type="application/json")


async def _relay(request: Request, agent: Caller, pool: Pool, settings: Cfg, path: str) -> Response:
    return await relay(
        request,
        agent,
        pool,
        settings,
        "/tasks" + path,
        _ALLOWED,
        target=taskboard_target(settings),
        available=settings.taskboard_available,
        unconfigured="taskboard_unconfigured",
        mine=True,
    )


@router.get(
    "",
    summary="Taskboard tasks collection (list, create) as the caller's session",
    responses=_RESPONSES,
)
@router.post(
    "",
    summary="Taskboard tasks collection (list, create) as the caller's session",
    responses=_RESPONSES,
)
@router.put(
    "",
    summary="Taskboard tasks collection (list, create) as the caller's session",
    responses=_RESPONSES,
)
@router.patch(
    "",
    summary="Taskboard tasks collection (list, create) as the caller's session",
    responses=_RESPONSES,
)
async def collection(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "")


@router.get(
    "/{path:path}",
    summary="Taskboard task, comments, todo and decisions as the caller's session",
    responses=_RESPONSES,
)
@router.post(
    "/{path:path}",
    summary="Taskboard task, comments, todo and decisions as the caller's session",
    responses=_ASK_RESPONSES,
)
@router.put(
    "/{path:path}",
    summary="Taskboard task, comments, todo and decisions as the caller's session",
    responses=_RESPONSES,
)
@router.patch(
    "/{path:path}",
    summary="Taskboard task, comments, todo and decisions as the caller's session",
    responses=_RESPONSES,
)
async def item(path: str, request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await _relay(request, agent, pool, settings, "/" + path)


@summary_router.get(
    "/summary",
    summary="Per-project task and spec counts within the caller's project scope (taskboard relay)",
    responses=_RESPONSES,
)
async def projects_summary(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await relay(
        request,
        agent,
        pool,
        settings,
        "/projects/summary",
        _SUMMARY,
        target=taskboard_target(settings),
        available=settings.taskboard_available,
        unconfigured="taskboard_unconfigured",
        mine=False,
    )


@approvals_router.get(
    "",
    summary="The caller's own taskboard approvals (taskboard relay)",
    responses=_RESPONSES,
)
async def approvals(request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    return await relay(
        request,
        agent,
        pool,
        settings,
        "/approvals",
        _APPROVALS,
        target=taskboard_target(settings),
        available=settings.taskboard_available,
        unconfigured="taskboard_unconfigured",
        mine=False,
    )
