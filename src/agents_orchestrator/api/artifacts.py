"""Project artifact gallery of the main port (S-219): version metadata and the sandboxed page.

A version is served as its own document under a CSP sandbox (opaque origin, no network but the
allowed CDNs), with a small injected listener that prints or saves a PNG on a message from the
embedding page. The frame never posts back."""

from __future__ import annotations

import json
import re
import uuid
from typing import Annotated

from fastapi import APIRouter, Path
from fastapi.responses import HTMLResponse

from agents_orchestrator.api.agent import ArtifactMetaOut
from agents_orchestrator.api.errors import not_found
from agents_orchestrator.api.sessions import Pool
from agents_orchestrator.db import artifacts
from agents_orchestrator.db import projects as projects_repo

router = APIRouter(prefix="/api/v1")

CSP = (
    "sandbox allow-scripts allow-modals allow-downloads; default-src 'none'; "
    "script-src 'unsafe-inline' https://cdnjs.cloudflare.com https://cdn.jsdelivr.net "
    "https://unpkg.com https://cdn.tailwindcss.com https://code.jquery.com; "
    "style-src 'unsafe-inline' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; "
    "img-src data: blob: https:; connect-src 'none'; frame-ancestors 'self'"
)
HEADERS = {
    "Content-Security-Policy": CSP,
    "Cache-Control": "private, max-age=31536000, immutable",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}
HTML2CANVAS = "https://cdnjs.cloudflare.com/ajax/libs/html2canvas/1.4.1/html2canvas.min.js"
# %s is the PNG file name as a JSON string.
LISTENER = (
    "<script>(function(){var file=%s,lib;"
    "function png(){(lib=lib||new Promise(function(ok,ko){"
    'var s=document.createElement("script");s.src="' + HTML2CANVAS + '";'
    "s.onload=ok;s.onerror=ko;document.documentElement.appendChild(s)}))"
    ".then(function(){return html2canvas(document.documentElement)})"
    '.then(function(c){var a=document.createElement("a");a.href=c.toDataURL("image/png");'
    "a.download=file;document.documentElement.appendChild(a);a.click();a.remove()})}"
    'addEventListener("message",function(e){if(e.source!==parent)return;'
    'if(e.data==="print")print();else if(e.data==="png")png()})})()</script>'
)
_DOCTYPE = re.compile(r"\s*<!doctype[^>]*>", re.IGNORECASE)


class ArtifactVersionOut(ArtifactMetaOut):
    session_id: uuid.UUID | None


def page(name: str, version: int, body: str) -> str:
    """The listener, then the agent's body; after a leading doctype, which must stay first or
    the page falls into quirks mode."""
    listener = LISTENER % json.dumps(f"{name}-v{version}.png").replace("<", "\\u003c")
    doctype = _DOCTYPE.match(body)
    cut = doctype.end() if doctype else 0
    return body[:cut] + listener + body[cut:]


@router.get(
    "/projects/{slug}/artifacts",
    response_model=list[ArtifactVersionOut],
    summary="Every artifact version of a project, without bodies",
)
async def list_artifacts(slug: str, pool: Pool) -> list[ArtifactVersionOut]:
    """Every version of every artifact of the project, by name, newest version first. Artifacts
    outlive their session (`session_id` null once it is gone)."""
    async with pool.connection() as conn:
        if await projects_repo.get_project(conn, slug) is None:
            raise not_found(f"project {slug}")
        rows = await artifacts.list_versions(conn, slug)
    return [ArtifactVersionOut(**vars(m)) for m in rows]


@router.get(
    "/projects/{slug}/artifacts/{name}/{version}",
    response_class=HTMLResponse,
    summary="One artifact version as a sandboxed HTML page",
)
async def get_artifact(
    slug: str, name: str, version: Annotated[int, Path(ge=1)], pool: Pool
) -> HTMLResponse:
    """The version as `text/html` under a CSP sandbox, for an iframe of the UI. Posting
    "print" or "png" to the frame prints it or downloads `<name>-v<version>.png`."""
    async with pool.connection() as conn:
        found = await artifacts.get(conn, slug, name, version)
    if found is None:
        raise not_found("artifact")
    return HTMLResponse(page(name, version, found.body), headers=HEADERS)
