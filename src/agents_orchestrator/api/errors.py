"""Error shape shared with the wrapper: {"error": {"code", "message"}}, plus `retry_after` and
any extra fields a code documents (`usage_quota` adds `usage`)."""

from __future__ import annotations

import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from agents_orchestrator.db import projects

log = logging.getLogger(__name__)

_CODES = {
    400: "bad_request",
    403: "forbidden",
    404: "not_found",
    409: "conflict",
    422: "invalid_request",
}


class ApiError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        retry_after: int | None = None,
        extra: dict | None = None,
    ):
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after  # seconds; sent as the Retry-After header and in the body
        self.extra = extra  # more fields of the error object (JSON values)
        super().__init__(message)


def error_body(
    code: str, message: str, retry_after: int | None = None, extra: dict | None = None
) -> dict:
    body = {"code": code, "message": message, **(extra or {})}
    if retry_after is not None:
        body["retry_after"] = retry_after
    return {"error": body}


def error_response(
    status: int,
    code: str,
    message: str,
    headers: dict[str, str] | None = None,
    retry_after: int | None = None,
    extra: dict | None = None,
) -> JSONResponse:
    if retry_after is not None:
        headers = {**(headers or {}), "Retry-After": str(retry_after)}
    body = error_body(code, message, retry_after, extra)
    return JSONResponse(body, status_code=status, headers=headers)


def not_found(what: str) -> ApiError:
    return ApiError(404, "not_found", f"{what} not found")


def not_manageable(kind: str) -> ApiError:
    """The refusal of a write on a target the superleader may read but not manage (decision 388)."""
    return ApiError(
        403,
        "not_manageable",
        f"this {kind} is not superleader_manageable: writes need the user's approval",
    )


def project_error(exc: Exception) -> ApiError:
    """The api error for a projects repository exception."""
    match exc:
        case projects.UnknownProject():
            return ApiError(422, "unknown_project", f"project {exc} does not exist")
        case projects.ProjectArchived():
            return ApiError(422, "project_archived", f"project {exc} is archived")
        case projects.DefaultProject():
            return ApiError(409, "default_project", "the default project cannot be archived")
        case projects.ProjectExists():
            return ApiError(409, "project_exists", f"project {exc} already exists")
    raise TypeError(f"not a project error: {exc!r}")


# Where an overrides object sits in a request body (S-128).
_OVERRIDES_AT: tuple[tuple[str, ...], ...] = (
    ("body", "overrides"),
    ("body", "session_overrides"),
    ("body", "entrypoint", "overrides"),
)


def _override_fields(errors) -> list[str]:
    """The unknown keys under an overrides object (S-128), spelled from inside it (`image`,
    `usage_quota.foo`), sorted; empty unless every error is one."""
    fields = set()
    for err in errors:
        loc = tuple(str(p) for p in err["loc"])
        at = next((a for a in _OVERRIDES_AT if loc[: len(a)] == a and len(loc) > len(a)), None)
        if err["type"] != "extra_forbidden" or at is None:
            return []
        fields.add(".".join(loc[len(at) :]))
    return sorted(fields)


def install(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api(_: Request, exc: ApiError):
        return error_response(
            exc.status, exc.code, exc.message, retry_after=exc.retry_after, extra=exc.extra
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http(_: Request, exc: StarletteHTTPException):
        code = _CODES.get(exc.status_code, "bad_request" if exc.status_code < 500 else "internal")
        return error_response(exc.status_code, code, str(exc.detail), exc.headers)

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError):
        if fields := _override_fields(exc.errors()):
            return error_response(
                422,
                "override_field_not_allowed",
                "not overridable here: " + ", ".join(fields),
                extra={"fields": fields},
            )
        parts = []
        for err in exc.errors():
            loc = ".".join(str(p) for p in err["loc"])
            parts.append(f"{loc}: {err['msg']}")
        return error_response(422, "invalid_request", "; ".join(parts) or "invalid request")

    @app.exception_handler(Exception)
    async def _internal(_: Request, exc: Exception):
        log.exception("unhandled error", exc_info=exc)
        return error_response(500, "internal", "internal error")
