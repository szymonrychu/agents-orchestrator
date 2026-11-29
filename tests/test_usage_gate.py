"""The usage gate's pure breach rule and the cached usage source (no database)."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from agents_orchestrator.api.errors import ApiError, error_response
from agents_orchestrator.api.usage_gate import (
    GATED_METRICS,
    Breach,
    UsageSource,
    UsageWindow,
    check,
    enforce,
    gate,
    refusal,
    usage_state,
)
from agents_orchestrator.spec import UsageQuota

NOW = datetime(2026, 11, 1, 12, tzinfo=UTC)


def W(p, stale=False, hours=24):
    return UsageWindow(p, NOW + timedelta(hours=hours), stale)


def test_gated_metrics():
    assert GATED_METRICS == ("five_hour", "seven_day")


def test_default_100_gates_at_100():
    assert gate({"seven_day": W(100.0)}, None, 100, NOW) == Breach(
        "seven_day", 100.0, 100, NOW + timedelta(hours=24)
    )


def test_over_100_gates():
    assert gate({"seven_day": W(103.0)}, None, 100, NOW) == Breach(
        "seven_day", 103.0, 100, NOW + timedelta(hours=24)
    )


def test_below_quota_passes():
    assert gate({"seven_day": W(79.99)}, UsageQuota(seven_day_pct=80), 100, NOW) is None


def test_at_quota_gates():
    got = gate({"seven_day": W(80.0)}, UsageQuota(seven_day_pct=80), 100, NOW)
    assert got == Breach("seven_day", 80.0, 80, NOW + timedelta(hours=24))


def test_default_applies_without_quota_for_that_metric():
    quota = UsageQuota(five_hour_pct=50)
    assert gate({"seven_day": W(99.0)}, quota, 100, NOW) is None
    assert gate({"seven_day": W(99.0)}, quota, 90, NOW).limit == 90


def test_quota_per_metric():
    quota = UsageQuota(five_hour_pct=50)
    windows = {"five_hour": W(60.0, hours=3), "seven_day": W(99.0)}
    got = gate(windows, quota, 100, NOW)
    assert got == Breach("five_hour", 60.0, 50, NOW + timedelta(hours=3))


def test_stale_breaching_reading_still_gates():
    got = gate({"seven_day": W(99.0, stale=True)}, UsageQuota(seven_day_pct=10), 100, NOW)
    assert got == Breach("seven_day", 99.0, 10, NOW + timedelta(hours=24), stale=True)


def test_fresh_breach_is_not_marked_stale():
    assert gate({"seven_day": W(99.0)}, None, 90, NOW).stale is False


def test_stale_non_breaching_reading_passes():
    assert gate({"seven_day": W(9.0, stale=True)}, UsageQuota(seven_day_pct=10), 100, NOW) is None


def test_stale_reading_already_reset_passes():
    stale_reset = W(99.0, stale=True, hours=0)
    assert gate({"seven_day": stale_reset}, UsageQuota(seven_day_pct=10), 100, NOW) is None


def test_missing_data_passes():
    assert gate(None, None, 100, NOW) is None
    assert gate({}, None, 100, NOW) is None
    assert gate({"seven_day": W(99.0)}, None, 90, NOW).metric == "seven_day"
    assert gate({"other": W(99.0)}, None, 90, NOW) is None


def test_reset_window_never_gates():
    assert gate({"seven_day": W(99.0, hours=0)}, UsageQuota(seven_day_pct=10), 100, NOW) is None
    assert gate({"seven_day": W(99.0, hours=-1)}, UsageQuota(seven_day_pct=10), 100, NOW) is None


def test_absent_and_unavailable():
    quota = UsageQuota(seven_day_pct=10)
    assert gate({}, quota, 100, NOW) is None
    assert gate(None, quota, 100, NOW) is None


def test_ungated_metric_ignored():
    assert gate({"seven_day_opus": W(100.0)}, None, 100, NOW) is None


def test_latest_reset_reported():
    windows = {"five_hour": W(100.0, hours=2), "seven_day": W(100.0, hours=48)}
    got = gate(windows, None, 100, NOW)
    assert got.metric == "seven_day"
    assert got.resets_at == NOW + timedelta(hours=48)
    windows = {"five_hour": W(100.0, hours=60), "seven_day": W(100.0, hours=48)}
    assert gate(windows, None, 100, NOW).metric == "five_hour"


def Q(soft=None, hard=None, five=None):
    return UsageQuota(seven_day_soft_pct=soft, seven_day_pct=hard, five_hour_pct=five)


@pytest.mark.parametrize(
    ("windows", "quota", "code", "metric", "limit"),
    [
        ({"seven_day": W(95.0)}, Q(90, 100), "usage_soft_quota", "seven_day", 90),
        ({"seven_day": W(100.0)}, Q(90, 100), "usage_quota", "seven_day", 100),
        ({"seven_day": W(89.0)}, Q(90, 100), None, None, None),
        ({"seven_day": W(99.0)}, None, None, None, None),  # Q4: no soft limit unless set
        ({"five_hour": W(100.0)}, Q(90, 100), "usage_quota", "five_hour", 100),
        ({"five_hour": W(95.0)}, Q(90, 100), None, None, None),  # Q5: weekly only
        ({"seven_day": W(95.0, hours=0)}, Q(90, 100), None, None, None),  # window reset
        (
            {"five_hour": W(100.0), "seven_day": W(95.0)},
            Q(90, 100),
            "usage_quota",
            "five_hour",
            100,
        ),  # hard first over both metrics
    ],
)
def test_gate_refuses_by_level(windows, quota, code, metric, limit):
    got = gate(windows, quota, 100, NOW)
    if code is None:
        assert got is None
    else:
        assert (got.code, got.metric, got.limit) == (code, metric, limit)


@pytest.mark.parametrize(
    ("windows", "expected"),
    [
        (None, None),
        ({}, None),
        ({"seven_day": W(50.0)}, "ok"),
        ({"seven_day": W(90.0)}, "soft"),
        ({"seven_day": W(100.0)}, "hard"),
        ({"seven_day": W(95.0, stale=True)}, "soft"),
        ({"seven_day": W(95.0, hours=0)}, "ok"),
        ({"five_hour": W(100.0)}, "ok"),
        ({"five_hour": W(100.0), "seven_day": W(50.0)}, "ok"),
    ],
)
def test_usage_state(windows, expected):
    assert usage_state(windows, Q(90, 100), 100, NOW) == expected


def test_soft_refusal_body():
    b = gate({"seven_day": W(95.0)}, Q(90, 100), 100, NOW)
    err = refusal(b, NOW)
    assert (err.status, err.code) == (409, "usage_soft_quota")
    assert err.extra["usage"] == {
        "metric": "seven_day",
        "percent": 95.0,
        "limit": 90,
        "resets_at": (NOW + timedelta(hours=24)).isoformat(),
        "stale": False,
    }
    assert err.retry_after == 24 * 3600
    response = error_response(
        err.status, err.code, err.message, retry_after=err.retry_after, extra=err.extra
    )
    assert response.headers["Retry-After"] == str(err.retry_after)


def test_gate_reports_latest_reset_among_breaches():
    windows = {"five_hour": W(100.0, hours=2), "seven_day": W(95.0, hours=120)}
    got = gate(windows, Q(90, 100), 100, NOW)
    assert got.code == "usage_soft_quota"
    assert got.metric == "seven_day"
    assert refusal(got, NOW).retry_after == 120 * 3600


def test_gate_reports_hard_when_it_resets_last():
    windows = {"five_hour": W(100.0, hours=2), "seven_day": W(100.0, hours=120)}
    assert gate(windows, Q(90, 100), 100, NOW).code == "usage_quota"


# --- UsageSource ---------------------------------------------------------------------------

RESETS = "2026-11-02T12:00:00+00:00"
OBSERVED = "2026-11-01T11:58:00+00:00"
BODY = {
    "windows": {
        "seven_day": {"percent": 22.0, "resets_at": RESETS, "observed_at": OBSERVED, "stale": False}
    },
    "last_poll": {"at": OBSERVED, "ok": True, "error": None},
}


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def source(handler, clock=None, timeout=3.0):
    return UsageSource(
        "http://usage:8000",
        "t",
        cache_seconds=30,
        timeout=timeout,
        transport=httpx.MockTransport(handler),
        clock=clock or Clock(),
    )


class Counting:
    def __init__(self, response):
        self.response = response
        self.requests: list[httpx.Request] = []

    def __call__(self, request):
        self.requests.append(request)
        return self.response(request) if callable(self.response) else self.response


async def test_source_parses_and_sends_bearer():
    def handler(request):
        assert request.headers["Authorization"] == "Bearer t"
        assert request.url.path == "/usage/v1/current"
        return httpx.Response(200, json=BODY)

    src = source(handler)
    assert await src.current() == {
        "seven_day": UsageWindow(22.0, datetime(2026, 11, 2, 12, tzinfo=UTC), False)
    }
    await src.aclose()


async def test_source_keeps_the_base_url_prefix():
    seen = []

    def handler(request):
        seen.append(str(request.url))
        return httpx.Response(200, json=BODY)

    src = UsageSource(
        "http://usage:8000/prefix/",
        "t",
        cache_seconds=30,
        timeout=3,
        transport=httpx.MockTransport(handler),
    )
    assert await src.current() is not None
    assert seen == ["http://usage:8000/prefix/usage/v1/current"]
    await src.aclose()


async def test_source_empty_windows_is_available_but_empty():
    src = source(Counting(httpx.Response(200, json={"windows": {}, "last_poll": None})))
    assert await src.current() == {}


async def test_source_caches_30s():
    clock = Clock()
    handler = Counting(httpx.Response(200, json=BODY))
    src = source(handler, clock)
    await src.current()
    clock.now = 29
    await src.current()
    assert len(handler.requests) == 1
    clock.now = 31
    await src.current()
    assert len(handler.requests) == 2


async def test_source_failure_cached(caplog):
    clock = Clock()
    handler = Counting(httpx.Response(500, text="boom"))
    src = source(handler, clock)
    with caplog.at_level(logging.WARNING, logger="agents_orchestrator.api.usage_gate"):
        assert await src.current() is None
        clock.now = 10
        assert await src.current() is None
    assert len(handler.requests) == 1
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "usage unavailable" in warnings[0].getMessage()
    clock.now = 31
    assert await src.current() is None
    assert len(handler.requests) == 2


async def test_source_recovers_after_cached_failure():
    clock = Clock()
    answers = [httpx.Response(503), httpx.Response(200, json=BODY)]
    src = source(Counting(lambda request: answers.pop(0)), clock)
    assert await src.current() is None
    clock.now = 31
    assert (await src.current())["seven_day"].percent == 22.0


async def test_source_timeout_is_unavailable():
    async def handler(request):
        await asyncio.sleep(5)
        return httpx.Response(200, json=BODY)

    src = source(handler, timeout=0.05)
    started = asyncio.get_running_loop().time()
    assert await src.current() is None
    assert asyncio.get_running_loop().time() - started < 2


async def test_source_transport_error_is_unavailable():
    def handler(request):
        raise httpx.ConnectError("refused", request=request)

    assert await source(handler).current() is None


async def test_source_read_timeout_is_unavailable():
    def handler(request):
        raise httpx.ReadTimeout("slow", request=request)

    assert await source(handler).current() is None


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="not json"),
        httpx.Response(200, json={"windows": {"x": {"percent": "a"}}}),
        httpx.Response(200, json={"windows": []}),
        httpx.Response(200, json=[]),
        httpx.Response(200, json={"last_poll": None}),
        httpx.Response(
            200,
            json={"windows": {"seven_day": {"percent": 1, "resets_at": "soon", "stale": False}}},
        ),
        httpx.Response(
            200,
            json={"windows": {"seven_day": {"percent": True, "resets_at": RESETS, "stale": False}}},
        ),
    ],
)
async def test_source_bad_body_is_unavailable(response):
    assert await source(lambda request: response).current() is None


async def test_source_single_flight_at_expiry():
    clock = Clock()

    async def handler(request):
        await asyncio.sleep(0.05)
        return httpx.Response(200, json=BODY)

    seen = Counting(handler)
    src = source(seen, clock)
    results = await asyncio.gather(*(src.current() for _ in range(10)))
    assert len(seen.requests) == 1
    assert all(r == results[0] and r is not None for r in results)
    clock.now = 31
    await asyncio.gather(*(src.current() for _ in range(10)))
    assert len(seen.requests) == 2


async def test_source_never_logs_the_token(caplog):
    src = UsageSource(
        "http://usage:8000",
        "secret-token-value",
        cache_seconds=30,
        timeout=3,
        transport=httpx.MockTransport(lambda request: httpx.Response(500)),
    )
    with caplog.at_level(logging.DEBUG):
        await src.current()
    assert "secret-token-value" not in caplog.text
    assert "secret-token-value" not in repr(src)


def test_refusal_body():
    resets = NOW + timedelta(hours=2, seconds=0.5)
    err = refusal(Breach("seven_day", 85.0, 80, resets), NOW)
    assert (err.status, err.code, err.retry_after) == (409, "usage_quota", 7201)
    assert err.message == (
        f"seven_day usage 85% is at or above the quota 80% until {resets.isoformat()}"
    )
    assert err.extra == {
        "usage": {
            "metric": "seven_day",
            "percent": 85.0,
            "limit": 80,
            "resets_at": resets.isoformat(),
            "stale": False,
        }
    }


def test_refusal_names_a_stale_reading():
    resets = NOW + timedelta(hours=2)
    err = refusal(Breach("five_hour", 91.0, 90, resets, stale=True), NOW)
    assert err.extra["usage"]["stale"] is True
    assert err.message == (
        f"five_hour usage 91% (stale reading, a lower bound) is at or above the quota 90% "
        f"until {resets.isoformat()}"
    )


def test_refusal_retry_after_at_least_one():
    assert refusal(Breach("five_hour", 100.0, 100, NOW), NOW).retry_after == 1
    assert refusal(Breach("five_hour", 100.0, 100, NOW - timedelta(hours=1)), NOW).retry_after == 1


def test_check_raises_the_refusal_or_passes():
    quota = UsageQuota(seven_day_pct=80)
    with pytest.raises(ApiError) as caught:
        check({"seven_day": W(85.0)}, quota, 100, NOW)
    assert caught.value.code == "usage_quota"
    assert caught.value.extra["usage"]["limit"] == 80
    check({"seven_day": W(79.0)}, quota, 100, NOW)
    check(None, quota, 100, NOW)


def _current(percent):
    resets = (datetime.now(UTC) + timedelta(days=1)).isoformat()
    window = {"percent": percent, "resets_at": resets, "stale": False}
    return httpx.Response(200, json={"windows": {"seven_day": window}})


async def test_enforce_fetches_and_raises():
    src = source(lambda request: _current(90.0))
    with pytest.raises(ApiError) as caught:
        await enforce(src, UsageQuota(seven_day_pct=80), 100)
    assert caught.value.code == "usage_quota"
    await enforce(src, None, 100)
    await src.aclose()


async def test_enforce_without_source_allows():
    await enforce(None, UsageQuota(seven_day_pct=1), 1)


async def test_enforce_unavailable_allows():
    await enforce(source(lambda request: httpx.Response(503)), UsageQuota(seven_day_pct=1), 1)
