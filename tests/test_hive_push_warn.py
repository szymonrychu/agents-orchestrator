"""The pressure push logs a permanent 4xx once per policy body; transient failures stay info."""

from __future__ import annotations

import logging
import uuid
from types import SimpleNamespace

import pytest

from agents_orchestrator.dispatcher import hive
from agents_orchestrator.wrapper.models import WrapperError, WrapperUnreachable

LOGGER = "agents_orchestrator.dispatcher.hive"


class RefusingClient:
    def __init__(self, error: Exception, get_error: Exception | None = None) -> None:
        self.error = error
        self.get_error = get_error

    async def get_pressure(self, wsid):
        if self.get_error is not None:
            raise self.get_error
        return SimpleNamespace(version=1)

    async def put_pressure(self, wsid, body):
        raise self.error


def _target(agent_id: uuid.UUID, body_hash: str, wsid: str = "ses_1") -> hive._PressureTarget:
    return hive._PressureTarget(
        agent_id=agent_id,
        session_id=uuid.uuid4(),
        url="http://w",
        wrapper_session_id=wsid,
        body={},
        hash=body_hash,
    )


async def _ticks(state, error, hashes):
    agent_id = uuid.uuid4()
    client = RefusingClient(error)
    for n, body_hash in enumerate(hashes):
        await hive._push_policy(
            _target(agent_id, body_hash), state, lambda *_: client, now=float(n * 100)
        )


def _levels(caplog) -> list[int]:
    return [r.levelno for r in caplog.records if r.name == LOGGER]


async def test_permanent_4xx_warns_once_per_policy_body(caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    state = hive.HiveState()
    error = WrapperError(422, "invalid_request", "texts: each text must be at most 4000 characters")
    await _ticks(state, error, ["a"] * 5)
    assert _levels(caplog) == [logging.WARNING]
    assert "422" in caplog.text and "invalid_request" in caplog.text and "a" in caplog.text


async def test_changed_policy_body_warns_again(caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    error = WrapperError(422, "invalid_request", "too long")
    await _ticks(hive.HiveState(), error, ["a", "a", "b", "b"])
    assert _levels(caplog) == [logging.WARNING, logging.WARNING]


@pytest.mark.parametrize("status", [401, 403, 408, 429])
async def test_non_body_4xx_stays_info_every_tick(caplog, status):
    caplog.set_level(logging.INFO, logger=LOGGER)
    state = hive.HiveState()
    await _ticks(state, WrapperError(status, "denied", "no"), ["a"] * 3)
    assert _levels(caplog) == [logging.INFO] * 3
    assert state.pressure_warned == {}


async def test_new_wrapper_session_warns_again_for_the_same_body(caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    state = hive.HiveState()
    client = RefusingClient(WrapperError(422, "invalid_request", "too long"))
    agent_id = uuid.uuid4()
    for n, wsid in enumerate(["s1", "s1", "s2", "s2"]):
        await hive._push_policy(
            _target(agent_id, "H", wsid), state, lambda *_: client, now=float(n * 100)
        )
    assert _levels(caplog) == [logging.WARNING, logging.WARNING]


async def test_get_4xx_is_not_logged_as_a_policy_refusal(caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    state = hive.HiveState()
    client = RefusingClient(
        WrapperError(500, "x", "unused"), get_error=WrapperError(400, "bad_request", "no")
    )
    agent_id = uuid.uuid4()
    await hive._push_policy(_target(agent_id, "a"), state, lambda *_: client, now=0.0)
    assert _levels(caplog) == [logging.INFO]
    assert "refused" not in caplog.text
    assert state.pressure_warned == {}


@pytest.mark.parametrize(
    "error",
    [
        WrapperUnreachable("down"),
        TimeoutError(),
        WrapperError(500, "internal", "boom"),
        WrapperError(404, "not_found", "no route"),
        WrapperError(409, "pressure_disabled", "off"),
        WrapperError(409, "stale_version", "older"),
    ],
)
async def test_transient_and_off_answers_never_warn(caplog, error):
    caplog.set_level(logging.INFO, logger=LOGGER)
    await _ticks(hive.HiveState(), error, ["a"] * 3)
    assert logging.WARNING not in _levels(caplog)


async def test_warned_entry_of_a_gone_agent_is_pruned(monkeypatch):
    agent_id = uuid.uuid4()
    state = hive.HiveState()
    state.pressure_warned[agent_id] = ("ses_1", "a")

    class _Conn:
        def transaction(self):
            return self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class _Pool:
        def connection(self):
            return _Conn()

    async def no_targets(conn, settings, state):
        return []

    monkeypatch.setattr(hive, "_pressure_targets", no_targets)
    await hive._push_pressure(_Pool(), None, lambda *_: None, state, lambda: 0.0)
    assert agent_id not in state.pressure_warned
