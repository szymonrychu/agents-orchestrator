"""Open WebUI relay (`/agent/v1/openwebui`), served only on the agent port (S-214).

Any agent of a session whose spec sets `openwebui` reaches the agents-openwebui-connector agent
listener through the orchestrator: the caller is verified (`require_agent`), a session without
`spec.openwebui` is 403 `openwebui_not_enabled`, an unset `ORCH_OPENWEBUI_URL` is 503
`openwebui_unavailable`, the body is capped at `ORCH_OPENWEBUI_MAX_BODY_BYTES` (25 MiB; 413
`payload_too_large`), and the call goes
to `{ORCH_OPENWEBUI_URL}/openwebui/v1/{path}` carrying only the service bearer
(`ORCH_OPENWEBUI_TOKEN`), `X-Orch-Session`, `X-Orch-Slug` and `X-Orch-Agent` of the caller (the
shared `forward` core, never an inbound header). The upstream status and JSON body (a 204 stays a
204) come back unchanged; a failed call is 503 `openwebui_unavailable`. A path with `..`, `.` or
empty segments is 404 `not_found` without an upstream call.
"""

from __future__ import annotations

from fastapi import APIRouter, Request, Response

from agents_orchestrator.api import chat_core
from agents_orchestrator.api import forward as forward_core
from agents_orchestrator.api.agent import Caller, _session
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.api.sessions import Cfg, Pool
from agents_orchestrator.settings import Settings

router = APIRouter(prefix="/agent/v1/openwebui", tags=["agent"])

STATE_ATTR = "openwebui_http"
# the connector's agent listener serves its API under this prefix
UPSTREAM_PREFIX = "/openwebui/v1"
_WRITES = ("POST", "PUT", "PATCH", "DELETE")

_PASS_THROUGH = {"description": "The connector's status and JSON body, unchanged"}
_RESPONSES: dict[int | str, dict[str, str]] = {
    200: _PASS_THROUGH,
    204: {"description": "No content, passed through"},
    401: {"description": "unauthorized: missing or invalid agent credentials"},
    403: {"description": "forbidden (not a live agent pod) or openwebui_not_enabled"},
    404: {"description": "not_found: the path has an empty, . or .. segment"},
    413: {"description": "payload_too_large: the body exceeds ORCH_OPENWEBUI_MAX_BODY_BYTES"},
    503: {"description": "openwebui_unavailable: no connector configured or the call failed"},
}


def openwebui_target(settings: Settings) -> forward_core.Target:
    """The connector upstream; callers check `settings.openwebui_available` first."""
    return forward_core.Target(
        "openwebui relay",
        settings.openwebui_url.rstrip("/") + UPSTREAM_PREFIX,
        settings.openwebui_token,
        STATE_ATTR,
        "openwebui_unavailable",
        settings.openwebui_timeout_seconds,
    )


_SUMMARY = "Open WebUI session chat (connector) as the caller's session"


@router.get("/{path:path}", summary=_SUMMARY, responses=_RESPONSES)
@router.post("/{path:path}", summary=_SUMMARY, responses=_RESPONSES)
@router.put("/{path:path}", summary=_SUMMARY, responses=_RESPONSES)
@router.patch("/{path:path}", summary=_SUMMARY, responses=_RESPONSES)
@router.delete("/{path:path}", summary=_SUMMARY, responses=_RESPONSES)
async def item(path: str, request: Request, agent: Caller, pool: Pool, settings: Cfg) -> Response:
    if any(seg in ("", ".", "..") for seg in path.split("/")) or any(c in path for c in "?#\\"):
        raise ApiError(404, "not_found", "no such relay path")
    async with pool.connection() as conn:
        own = await _session(conn, agent)
    if not own.spec.openwebui:
        raise ApiError(403, "openwebui_not_enabled", "this session has no Open WebUI chat")
    if not settings.openwebui_available:
        raise ApiError(503, "openwebui_unavailable", "no Open WebUI connector is configured")
    body = (
        await forward_core.capped_body(request, settings.openwebui_max_body_bytes)
        if request.method in _WRITES
        else None
    )
    status, content = await forward_core.forward(
        request,
        openwebui_target(settings),
        request.method,
        "/" + path,
        body,
        str(own.id),
        own.slug,
        extra_headers={chat_core.AGENT_HEADER: str(agent.id)},
        empty_ok=True,
    )
    if request.method in _WRITES:
        await forward_core.touch_on_success(pool, own.id, status)
    if not content:
        return Response(status_code=status)
    return Response(content, status, media_type="application/json")
