"""Taskboard events for session hooks (S-215): `POST /internal/v1/hook-events`, served on the
service port only (the taskboard's notices outbox posts each event once it commits)."""

from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, StringConstraints

from agents_orchestrator.api import service_auth
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Pool, hook_starter
from agents_orchestrator.db import hooks, session_messaging

router = APIRouter(prefix="/internal/v1", include_in_schema=False)

_Short = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]


class HookEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: hooks.EventKind
    project: _Short
    spec: _Short | None = None
    task: _Short | None = None
    #: who caused it: `user` for the owner's edits and answers, else the taskboard actor kind
    actor_kind: Annotated[str, StringConstraints(min_length=1, max_length=32)]
    detail: Annotated[str, StringConstraints(strip_whitespace=True, max_length=200)] | None = None
    #: the session that caused the event, when it was one; its superleader notice is skipped
    actor_session: uuid.UUID | None = None


class HookEventFired(BaseModel):
    fired: int


def _superleader_notice(event: hooks.Event) -> str | None:
    """The one-line notice every superleader gets for `event`; None for an event it never sees
    (a spec update other than a status change)."""
    if event.kind == "spec_updated" and not (event.detail or "").startswith("status"):
        return None
    parts = [event.kind, event.project, event.spec or event.task, event.detail]
    return " ".join(p for p in parts if p) + f" by {event.actor_kind}"


@router.post("/hook-events", response_model=HookEventFired, summary="Fire the hooks of an event")
async def hook_event(body: HookEvent, request: Request, pool: Pool) -> HookEventFired:
    """Service port only; the main port answers 404 like an unknown route."""
    if service_auth.calling_service(request) is None:
        raise ApiError(404, "not_found", "not found")
    event = hooks.Event(
        kind=body.kind,
        project=body.project,
        spec=body.spec,
        task=body.task,
        actor_kind=body.actor_kind,
        detail=body.detail or None,
        actor_session=body.actor_session,
    )
    async with pool.connection() as conn:
        fired = await hooks.fire_event(conn, event, hook_starter(request.app))
        if text := _superleader_notice(event):
            await session_messaging.notify_superleaders(
                conn, text, notice=hooks.NOTICE, exclude=[event.actor_session]
            )
    return HookEventFired(fired=fired)
