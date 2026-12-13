"""The forwarding core shared by the chat relay and the admin relay (superleader-crud D10).

One call to an upstream carries only the service bearer, `X-Orch-Session` and `X-Orch-Slug` of the
caller, for a body `Content-Type: application/json`, and the headers the orchestrator itself sets
(`extra_headers`: the caller's `X-Orch-Projects` scope, a proposal's `If-Match`, the writer in
`X-Orch-Written-By`); never an inbound header and never the agent token, so an agent cannot forge
its project scope. The upstream status and body come back unchanged. A connection error, a
timeout or a non-JSON answer is a 503 with the
caller's `unavailable` code. Log lines carry the label, method, path and status only, never a token
or a body.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import httpx
from fastapi import FastAPI, Request

from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.db import sessions as sessions_repo

log = logging.getLogger(__name__)

MAX_BODY_BYTES = 256 * 1024
TIMEOUT_SECONDS = 10.0


def new_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=TIMEOUT_SECONDS)


def client(app: FastAPI, attr: str) -> httpx.AsyncClient:
    """The upstream client kept in `app.state.<attr>`, created on first use (tests set it)."""
    http = getattr(app.state, attr, None)
    if http is None:
        http = new_client()
        setattr(app.state, attr, http)
    return http


async def close_client(app: FastAPI, attr: str) -> None:
    http = getattr(app.state, attr, None)
    if http is not None:
        setattr(app.state, attr, None)
        await http.aclose()


async def touch_on_success(pool: Any, session_id: uuid.UUID, status: int) -> None:
    """Count a relayed call as a user-visible update of the session (`last_update_at`) when the
    upstream answered 2xx. Best effort: the upstream call already happened, so a failed stamp is
    logged and the answer still goes back."""
    if not 200 <= status < 300:
        return
    try:
        async with pool.connection() as conn:
            await sessions_repo.touch_update(conn, session_id)
    except Exception:
        log.exception("relay: could not stamp last_update_at of session %s", session_id)


def too_large(limit: int = MAX_BODY_BYTES) -> ApiError:
    return ApiError(413, "payload_too_large", f"the request body exceeds {limit} bytes")


async def capped_body(request: Request, limit: int = MAX_BODY_BYTES) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise too_large(limit)
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise too_large(limit)
        chunks.append(chunk)
    return b"".join(chunks)


@dataclass(frozen=True)
class Target:
    """One upstream: where it is, which bearer it takes, and how its failures are named."""

    label: str  # the log prefix, for example "chat relay"
    base: str  # the URL the path is appended to
    token: str
    state_attr: str  # the `app.state` name of its httpx client
    unavailable: str  # the 503 code of a failed call
    timeout: float = TIMEOUT_SECONDS


async def forward(
    request: Request,
    target: Target,
    method: str,
    path: str,
    body: bytes | None,
    session: str,
    slug: str,
    *,
    empty_ok: bool = False,
    query: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
) -> tuple[int, bytes]:
    """Send one call and return the upstream status and raw body.

    `path` is appended to `target.base`; the request's query string is passed on. With
    `empty_ok` an empty body is accepted (a 204), otherwise the answer must be JSON. `query`
    replaces the request's query string when given; `extra_headers` (`X-Orch-Projects`, `If-Match`)
    are sent as well.
    """
    if query is None:
        query = request.scope.get("query_string", b"").decode("latin-1")
    return await forward_http(
        client(request.app, target.state_attr),
        target,
        method,
        path,
        body,
        session,
        slug,
        empty_ok=empty_ok,
        query=query,
        extra_headers=extra_headers,
    )


async def forward_http(
    http: httpx.AsyncClient,
    target: Target,
    method: str,
    path: str,
    body: bytes | None,
    session: str,
    slug: str,
    *,
    empty_ok: bool = False,
    query: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
    retry_after: list[str] | None = None,
) -> tuple[int, bytes]:
    """`forward` without a request: the caller supplies the client and the query string (none by
    default). The relay worker calls it directly; `forward` is its request-bound wrapper. When
    `retry_after` is given, the upstream's `Retry-After` header value is appended to it."""
    url = target.base.rstrip("/") + path
    if query:
        url += "?" + query
    headers = {
        "Authorization": f"Bearer {target.token}",
        "X-Orch-Session": session,
        "X-Orch-Slug": slug,
        **(extra_headers or {}),
    }
    if body is not None:
        headers["Content-Type"] = "application/json"
    unavailable = ApiError(503, target.unavailable, f"{target.label} upstream is unavailable")
    try:
        async with asyncio.timeout(target.timeout):
            upstream = await http.request(
                method, url, content=body, headers=headers, timeout=target.timeout
            )
    except (httpx.HTTPError, TimeoutError) as exc:
        log.warning("%s %s %s unavailable: %s", target.label, method, path, type(exc).__name__)
        raise unavailable from None
    if not (empty_ok and not upstream.content):
        try:
            json.loads(upstream.content)
        except ValueError:
            log.warning(
                "%s %s %s status %s: not JSON", target.label, method, path, upstream.status_code
            )
            raise unavailable from None
    if retry_after is not None and "retry-after" in upstream.headers:
        retry_after.append(upstream.headers["retry-after"])
    log.info("%s %s %s status %s", target.label, method, path, upstream.status_code)
    return upstream.status_code, upstream.content
