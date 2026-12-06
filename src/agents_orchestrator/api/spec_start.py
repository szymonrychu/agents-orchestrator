"""Attach a taskboard spec to a session (S-251): read the spec and its gate task, render the
spec_start prompt (the stored override, else the default), and make the session the spec's
assignee, which is the hive notice and the web's Progress link.

Used by `POST /api/v1/sessions/{id}/spec` (`messages.py`) and by session create with
`spec_key` (`sessions.create`). Taskboard calls go out as every project (`*`); the caller is a
user, a trigger service or a superleader, never a plain agent.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import httpx
from fastapi import FastAPI
from starlette.concurrency import run_in_threadpool

from agents_orchestrator import rendering, taskboard_client
from agents_orchestrator.api import forward
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.db import sessions as sessions_repo
from agents_orchestrator.db import spec_start_template
from agents_orchestrator.settings import Settings

Trigger = Literal["created", "approved", "unblocked"]

UNKNOWN_SPEC = "unknown_spec: the taskboard has no such spec"
PROJECT_MISMATCH = "spec_project_mismatch: the spec belongs to another project than the session"
TASKBOARD_UNAVAILABLE = "taskboard_unavailable: the taskboard is not configured or cannot answer"


@dataclass(frozen=True)
class SpecStart:
    key: str
    version: int
    text: str
    project: str


def http_client(app: FastAPI) -> httpx.AsyncClient:
    return forward.client(app, taskboard_client.HTTP_STATE_ATTR)


def _unavailable() -> ApiError:
    return ApiError(503, "taskboard_unavailable", "the taskboard cannot answer")


async def prepare(
    http: httpx.AsyncClient, settings: Settings, pool, key: str, trigger: Trigger
) -> SpecStart:
    """The spec's current version and the rendered prompt; 422 `unknown_spec`, 503
    `taskboard_unavailable`."""
    try:
        spec = await taskboard_client.get_spec(http, settings, key)
        gate = await taskboard_client.spec_gate_task(http, settings, key)
    except taskboard_client.SpecNotFound:
        raise ApiError(422, "unknown_spec", f"no spec {key}") from None
    except taskboard_client.TaskboardUnavailable:
        raise _unavailable() from None
    async with pool.connection() as conn:
        stored = await spec_start_template.get(conn)
    context = {
        "spec_key": spec.key,
        "spec_title": spec.title,
        "spec_url": spec.url,
        "gate_task_key": gate,
        "trigger": trigger,
    }
    text = await run_in_threadpool(
        rendering.render_spec_start, stored[0] if stored else None, context
    )
    return SpecStart(spec.key, spec.version, text, spec.project)


def check_project(start: SpecStart | None, session: sessions_repo.Session) -> None:
    """422 `spec_project_mismatch` unless the spec and the session are of one project; no spec
    (`start` None) is nothing to check."""
    if start is not None and start.project != session.project:
        raise ApiError(
            422,
            "spec_project_mismatch",
            f"spec {start.key} is of project {start.project}, the session of {session.project}",
        )


async def assign(
    http: httpx.AsyncClient, settings: Settings, session: sessions_repo.Session, start: SpecStart
) -> None:
    """Make the session the spec's assignee, re-reading the version once on a stale one; 422
    `unknown_spec`, 503 `taskboard_unavailable`, 409 `spec_conflict` when it is stale twice."""
    version = start.version
    try:
        for attempt in range(2):
            if await taskboard_client.assign_spec(
                http, settings, start.key, version, session.id, session.slug
            ):
                return
            if attempt == 0:
                version = (await taskboard_client.get_spec(http, settings, start.key)).version
    except taskboard_client.SpecNotFound:
        raise ApiError(422, "unknown_spec", f"no spec {start.key}") from None
    except taskboard_client.TaskboardUnavailable:
        raise _unavailable() from None
    raise ApiError(409, "spec_conflict", "the spec changed while it was assigned; retry")
