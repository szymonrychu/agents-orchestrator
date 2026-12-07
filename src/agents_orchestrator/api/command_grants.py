"""Command grants (S-230 step 1): `POST|GET /agent/v1/admin/sessions/{slug}/command-grants`.

A superleader turns an owner-answered Go on a command approval of a session into an exact-command
allow grant that expires. The approval is read from the taskboard as the target session (an agent
actor sees only the approvals it asked), so a grant can only come from that session's own Go. The
rule is exactly `Bash(<subject>)`. The grants reach the session's pods through
`app.state.on_grants_changed` (an async callable taking the session id, True when every pod took the
overlay; `api/command_grant_sweep.push_session`), which the create response reports as `push`.

The taskboard approval carries no command discriminator: any answered Go approval of the session is
accepted, and its subject is taken as the command. The superleader's confirmation (the caller of
this route) is the only guard that the approval is about that command; no code check is possible.
"""

from __future__ import annotations

import logging
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from agents_orchestrator import taskboard_client
from agents_orchestrator.api.admin import (
    ADMIN_PREFIX,
    FORBIDDEN,
    AdminRoute,
    Superleader,
    caller_of,
    note_detail,
)
from agents_orchestrator.api.errors import ApiError, not_found
from agents_orchestrator.api.scope import scope_value
from agents_orchestrator.api.sessions import Cfg, Pool
from agents_orchestrator.db import command_grants as grants_repo
from agents_orchestrator.db import sessions as sessions_repo

log = logging.getLogger(__name__)

router = APIRouter(
    prefix=ADMIN_PREFIX, tags=["admin"], route_class=AdminRoute, dependencies=[Superleader]
)
GO = 0
_REFUSED = {
    "description": "approval_not_go, approval_not_answered, command_invalid, ttl_too_long: "
    "the approval cannot become a grant"
}


class CommandGrantIn(BaseModel):
    approval_id: int = Field(ge=1)
    ttl_seconds: int | None = Field(default=None, ge=1)


class CommandGrantView(BaseModel):
    id: int
    session: str
    approval_id: int
    task_key: str
    rule: str
    expires_at: datetime
    confirmed_by: str


class CommandGrantCreated(CommandGrantView):
    push: Literal["ok", "failed"]  # "failed": the sweep retries the push, the grant stands


class CommandGrantList(BaseModel):
    items: list[CommandGrantView]


async def noop_on_grants_changed(session_id: uuid.UUID) -> bool:
    """The hook of an app that was given none: nothing to push, so the push counts as taken."""
    return True


def _view(grant: grants_repo.CommandGrant, slug: str) -> CommandGrantView:
    return CommandGrantView(
        id=grant.id,
        session=slug,
        approval_id=grant.approval_id,
        task_key=grant.task_key,
        rule=grant.rule,
        expires_at=grant.expires_at,
        confirmed_by=grant.confirmed_by,
    )


def _invalid(message: str) -> ApiError:
    return ApiError(422, "command_invalid", message)


def _balanced(command: str) -> bool:
    depth = 0
    for ch in command:
        depth += (ch == "(") - (ch == ")")
        if depth < 0:
            return False
    return depth == 0


def check_approval(approval: dict[str, Any] | None, target: sessions_repo.Session) -> str:
    """The command (the approval subject, stripped) when the approval is an answered Go asked by
    `target` with a one-line subject free of `*`; else the refusing ApiError."""
    if approval is None or approval.get("asking_session") != str(target.id):
        raise ApiError(404, "approval_not_found", "the session has no such approval")
    if approval.get("kind") != "approval":
        raise _invalid("the decision is not an approval")
    if approval.get("status") != "answered":
        raise ApiError(422, "approval_not_answered", "the approval is not answered")
    answer = approval.get("answer")
    choice = answer.get("choice") if isinstance(answer, dict) else None
    if type(choice) is not int or choice != GO:
        raise ApiError(422, "approval_not_go", "the approval was not answered Go")
    subject = approval.get("subject")
    command = subject.strip() if isinstance(subject, str) else ""
    if not command:
        raise _invalid("the approval has no command subject")
    if "\n" in command or "\r" in command:
        raise _invalid("the command must be a single line")
    if "*" in command:
        raise _invalid("the command must not contain *")
    if not _balanced(command):
        raise _invalid("the command must have balanced parentheses")
    return command


async def _target(pool: Pool, slug: str) -> sessions_repo.Session:
    async with pool.connection() as conn:
        target = await sessions_repo.get_by_slug(conn, slug)
    if target is None:
        raise not_found("session")
    return target


@router.post(
    "/sessions/{slug}/command-grants",
    status_code=201,
    response_model=CommandGrantCreated,
    responses={
        403: FORBIDDEN,
        404: {"description": "approval_not_found or not_found: no such approval or session"},
        409: {"description": "grant_exists"},
        422: _REFUSED,
        503: {"description": "taskboard_unavailable"},
    },
)
async def create_command_grant(
    slug: str, body: CommandGrantIn, request: Request, pool: Pool, settings: Cfg
) -> CommandGrantCreated:
    """Grant the target session the exact command of its owner-answered Go approval until the TTL
    (default `command_grant_default_ttl_seconds`, at most `command_grant_max_ttl_seconds`)."""
    _, caller = caller_of(request)
    ttl = (
        settings.command_grant_default_ttl_seconds if body.ttl_seconds is None else body.ttl_seconds
    )
    if ttl > settings.command_grant_max_ttl_seconds:
        raise ApiError(
            422, "ttl_too_long", f"ttl_seconds: at most {settings.command_grant_max_ttl_seconds}"
        )
    note_detail(request, approval_id=body.approval_id, ttl_seconds=ttl)
    target = await _target(pool, slug)
    state = request.app.state
    transport = getattr(state, "taskboard_transport", None)
    try:
        approval = await taskboard_client.get_approval(
            settings,
            target.id,
            target.slug,
            scope_value(target.projects),
            body.approval_id,
            transport=transport,
        )
    except taskboard_client.TaskboardUnavailable:
        raise ApiError(503, "taskboard_unavailable", "the taskboard cannot answer") from None
    command = check_approval(approval, target)
    assert approval is not None
    task_key = str(approval["task_key"])
    expires_at = datetime.now(UTC) + timedelta(seconds=ttl)
    async with pool.connection() as conn:
        try:
            grant = await grants_repo.insert(
                conn,
                target.id,
                body.approval_id,
                task_key,
                command,
                f"Bash({command})",
                caller.slug,
                expires_at,
            )
        except grants_repo.DuplicateGrant:
            raise ApiError(409, "grant_exists", "the approval already has a grant") from None
    view = _view(grant, target.slug)
    log.info(
        "command grant created: session=%s approval=%s rule=%s expires=%s confirmed_by=%s",
        target.slug,
        grant.approval_id,
        grant.rule,
        view.expires_at.isoformat(),
        caller.slug,
    )
    text = (
        f"Command grant: approval {grant.approval_id}, rule {grant.rule}, "
        f"expires {view.expires_at.isoformat()}, confirmed by {caller.slug}."
    )
    await taskboard_client.add_comment(
        settings,
        target.id,
        target.slug,
        scope_value(target.projects),
        task_key,
        text,
        transport=transport,
    )
    hook = getattr(state, "on_grants_changed", None) or noop_on_grants_changed
    try:
        pushed = await hook(target.id)
    except Exception:
        # The grant is stored; the sweep retries the push (the session is flagged).
        log.exception("command grant push failed for session %s", target.slug)
        getattr(state, "grant_push_failed", set()).add(target.id)
        pushed = False
    return CommandGrantCreated(**view.model_dump(), push="ok" if pushed else "failed")


@router.get(
    "/sessions/{slug}/command-grants",
    response_model=CommandGrantList,
    responses={403: FORBIDDEN, 404: {"description": "not_found: no session has that slug"}},
)
async def list_command_grants(slug: str, pool: Pool) -> CommandGrantList:
    """The live (unexpired) command grants of the session."""
    target = await _target(pool, slug)
    async with pool.connection() as conn:
        grants = await grants_repo.list_live(conn, target.id, datetime.now(UTC))
    return CommandGrantList(items=[_view(g, target.slug) for g in grants])
