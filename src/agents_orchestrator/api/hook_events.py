"""Taskboard events for session hooks (S-215): `POST /internal/v1/hook-events`, served on the
service port only (the taskboard's notices outbox posts each event once it commits)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, StringConstraints

from agents_orchestrator.api import service_auth
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Pool, hook_starter
from agents_orchestrator.db import hooks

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


class HookEventFired(BaseModel):
    fired: int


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
    )
    async with pool.connection() as conn:
        fired = await hooks.fire_event(conn, event, hook_starter(request.app))
    return HookEventFired(fired=fired)
