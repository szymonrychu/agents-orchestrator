"""The usage gate: where the account's usage stands (`UsageSource`) and whether a start or
scale-up must be refused (`gate`, raised as `refusal` by `check` and `enforce`): a hard breach
on either window (409 `usage_quota`), or the weekly soft limit (409 `usage_soft_quota`).

The usage service (agents-usage) answers `GET /usage/v1/current`. Missing or reset data never
gates: an unreachable service, a timeout, a bad answer, an absent window or a window that has
already reset all mean "allow", with one warning per cache period. A stale reading still gates
when it breaches the quota: usage in a window only grows until reset, so it is a lower bound.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, StrictBool, StrictFloat, StrictInt, ValidationError

from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.spec import UsageQuota, UsageState

log = logging.getLogger(__name__)

#: The only windows that gate; every other window is shown by the usage page and never gates.
GATED_METRICS = ("five_hour", "seven_day")

CURRENT_PATH = "/usage/v1/current"


@dataclass(frozen=True)
class UsageWindow:
    percent: float
    resets_at: datetime
    stale: bool
    # Display only (the admin usage route): not part of a window's identity.
    observed_at: datetime | None = field(default=None, compare=False)
    source: str | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Breach:
    metric: str
    percent: float
    limit: int
    resets_at: datetime
    stale: bool = False
    code: Literal["usage_quota", "usage_soft_quota"] = "usage_quota"


def _hard_breaches(
    windows: dict[str, UsageWindow] | None,
    quota: UsageQuota | None,
    default_pct: int,
    now: datetime,
) -> list[Breach]:
    """The hard breaches, one per breached metric.

    A metric gates when its window exists, has not reset yet and `percent >= limit` (`>=`, so
    the default 100 gates at the real limit). A stale reading gates too (agents go quiet at
    quota, so the newest reading is old exactly then, and usage only grows until reset); the
    breach says so in `stale`. The limit is the quota's value for that metric, else
    `default_pct`.
    """
    found: list[Breach] = []
    for metric in GATED_METRICS:
        window = (windows or {}).get(metric)
        if window is None or window.resets_at <= now:
            continue
        limit = getattr(quota, f"{metric}_pct", None) if quota is not None else None
        limit = default_pct if limit is None else limit
        if window.percent >= limit:
            found.append(Breach(metric, window.percent, limit, window.resets_at, window.stale))
    return found


def _soft_breach(
    windows: dict[str, UsageWindow] | None,
    quota: UsageQuota | None,
    now: datetime,
) -> Breach | None:
    """The weekly soft breach: `seven_day` at or above `seven_day_soft_pct`. No soft limit
    unless the spec sets one; there is no five-hour soft limit."""
    soft = quota.seven_day_soft_pct if quota is not None else None
    window = (windows or {}).get("seven_day")
    if soft is None or window is None or window.resets_at <= now or window.percent < soft:
        return None
    return Breach(
        "seven_day", window.percent, soft, window.resets_at, window.stale, "usage_soft_quota"
    )


def gate(
    windows: dict[str, UsageWindow] | None,
    quota: UsageQuota | None,
    default_pct: int,
    now: datetime,
) -> Breach | None:
    """The breach to report, or None when a start may proceed. With several breaches (hard on
    either metric, soft on `seven_day`) the one with the latest `resets_at` is reported, with
    its own code: that is when a start can succeed. A tie reports the hard one."""
    found = _hard_breaches(windows, quota, default_pct, now)
    soft = _soft_breach(windows, quota, now)
    if soft is not None:
        found.append(soft)
    return max(found, key=lambda b: b.resets_at, default=None)


def state_of(found: Breach | None) -> UsageState:
    """The usage state a `gate` result stands for."""
    if found is None:
        return "ok"
    return "soft" if found.code == "usage_soft_quota" else "hard"


def usage_state(
    windows: dict[str, UsageWindow] | None,
    quota: UsageQuota | None,
    default_pct: int,
    now: datetime,
) -> UsageState | None:
    """Where the session stands against the weekly limits (`seven_day` only; a five-hour breach
    never changes it); None when the usage is unknown."""
    if not windows:
        return None
    weekly = {"seven_day": windows["seven_day"]} if "seven_day" in windows else {}
    hard = _hard_breaches(weekly, quota, default_pct, now)
    if hard:
        return "hard"
    return "soft" if _soft_breach(weekly, quota, now) else "ok"


def refusal(b: Breach, now: datetime) -> ApiError:
    """409 `b.code` with the breach as `usage` (`stale` true for an old reading) and the
    seconds until it resets, at least 1, as `retry_after` (body and `Retry-After` header)."""
    resets_at = b.resets_at.isoformat()
    reading = " (stale reading, a lower bound)" if b.stale else ""
    kind = "soft limit" if b.code == "usage_soft_quota" else "quota"
    return ApiError(
        409,
        b.code,
        f"{b.metric} usage {b.percent:g}%{reading} is at or above the {kind} {b.limit}% "
        f"until {resets_at}",
        retry_after=max(1, math.ceil((b.resets_at - now).total_seconds())),
        extra={
            "usage": {
                "metric": b.metric,
                "percent": b.percent,
                "limit": b.limit,
                "resets_at": resets_at,
                "stale": b.stale,
            }
        },
    )


def check(
    windows: dict[str, UsageWindow] | None,
    quota: UsageQuota | None,
    default_pct: int,
    now: datetime,
) -> None:
    """Raise the refusal when the windows breach the quota; return otherwise."""
    found = gate(windows, quota, default_pct, now)
    if found is not None:
        raise refusal(found, now)


async def enforce(source: UsageSource | None, quota: UsageQuota | None, default_pct: int) -> None:
    """Fetch the usage (cached) and `check` it; no source (gate off) allows."""
    if source is None:
        return
    windows = await source.current()
    check(windows, quota, default_pct, datetime.now(UTC))


class _Window(BaseModel):
    model_config = ConfigDict(extra="ignore")

    percent: StrictFloat | StrictInt
    resets_at: datetime
    stale: StrictBool
    observed_at: datetime | None = None
    source: str | None = None


class _Current(BaseModel):
    model_config = ConfigDict(extra="ignore")

    windows: dict[str, _Window]


def _utc(moment: datetime) -> datetime:
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def _parse(body: bytes) -> dict[str, UsageWindow]:
    current = _Current.model_validate_json(body)
    return {
        metric: UsageWindow(
            float(w.percent),
            _utc(w.resets_at),
            w.stale,
            _utc(w.observed_at) if w.observed_at else None,
            w.source,
        )
        for metric, w in current.windows.items()
    }


class UsageSource:
    """Reads the usage windows from agents-usage, caching the answer, and a failure just as
    long, for `cache_seconds`. One refresh at a time: a burst at expiry sends one request."""

    def __init__(
        self,
        url: str,
        token: str,
        cache_seconds: float,
        timeout: float,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._url = url.rstrip("/") + CURRENT_PATH
        self._timeout = timeout
        self._cache_seconds = cache_seconds
        self._clock = clock
        self._client = httpx.AsyncClient(
            headers={"Authorization": f"Bearer {token}"}, timeout=timeout, transport=transport
        )
        self._lock = asyncio.Lock()
        self._fetched_at: float | None = None
        self._windows: dict[str, UsageWindow] | None = None

    def _fresh(self) -> bool:
        return (
            self._fetched_at is not None and self._clock() - self._fetched_at < self._cache_seconds
        )

    async def current(self) -> dict[str, UsageWindow] | None:
        """The windows by metric, or None when the usage service has no usable answer."""
        if self._fresh():
            return self._windows
        async with self._lock:
            if not self._fresh():
                self._windows = await self._fetch()
                self._fetched_at = self._clock()
            return self._windows

    async def _fetch(self) -> dict[str, UsageWindow] | None:
        try:
            async with asyncio.timeout(self._timeout):
                response = await self._client.get(self._url)
            response.raise_for_status()
            return _parse(response.content)
        except (httpx.HTTPError, TimeoutError, ValidationError) as exc:
            # Never the exception text: an httpx message can carry the request URL.
            log.warning(
                "usage unavailable, the gate allows for %ss: %s",
                self._cache_seconds,
                type(exc).__name__,
            )
            return None

    async def aclose(self) -> None:
        await self._client.aclose()
