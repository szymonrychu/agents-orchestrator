"""Template preview: render a template against a fixed sample context for an editor."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Literal

from agents_common import templating
from fastapi import APIRouter, Response
from pydantic import BaseModel, ConfigDict

from agents_orchestrator import rendering
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Pool
from agents_orchestrator.db import spec_start_template
from agents_orchestrator.rendering import SAMPLES, Surface, preview_name

router = APIRouter(prefix="/api/v1")


class PreviewIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    template: str
    surface: Surface
    context: dict[str, Any] | None = None


class PreviewError(BaseModel):
    line: int | None
    message: str


class PreviewOut(BaseModel):
    rendered: str | None
    error: PreviewError | None
    variables: list[str]


@router.post("/templates/preview", response_model=PreviewOut)
async def preview(body: PreviewIn) -> dict[str, Any]:
    """Render `template` with the surface's sample context, `context` overriding top-level keys."""
    context = {**SAMPLES[body.surface], **(body.context or {})}
    if body.surface == "archive_name":
        return await asyncio.to_thread(preview_name, body.template, context)
    return await asyncio.to_thread(templating.preview, body.template, context)


class SpecStartTemplateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    template: str


class SpecStartTemplateView(BaseModel):
    template: str
    default: str
    source: Literal["database", "default"]
    updated_at: datetime | None


async def _spec_start_view(pool: Pool) -> SpecStartTemplateView:
    async with pool.connection() as conn:
        stored = await spec_start_template.get(conn)
    return SpecStartTemplateView(
        template=stored[0] if stored else rendering.DEFAULT_SPEC_START,
        default=rendering.DEFAULT_SPEC_START,
        source="database" if stored else "default",
        updated_at=stored[1] if stored else None,
    )


@router.get("/settings/spec-start-template", response_model=SpecStartTemplateView)
async def get_spec_start_template(pool: Pool, response: Response) -> SpecStartTemplateView:
    """The template the spec start prompt renders from: the override, else the default."""
    response.headers["Cache-Control"] = "no-store"
    return await _spec_start_view(pool)


@router.put("/settings/spec-start-template", response_model=SpecStartTemplateView)
async def put_spec_start_template(
    body: SpecStartTemplateIn, pool: Pool, response: Response
) -> SpecStartTemplateView:
    """Save the override; an empty template restores the default. A template that does not
    render against the sample context is refused (422)."""
    response.headers["Cache-Control"] = "no-store"
    if body.template.strip():
        error, _ = await asyncio.to_thread(rendering.problem, body.template, "spec_start", {})
        if error:
            raise ApiError(422, "invalid_template", error)
    async with pool.connection() as conn:
        if body.template.strip():
            await spec_start_template.put(conn, body.template)
        else:
            await spec_start_template.clear(conn)
    return await _spec_start_view(pool)
