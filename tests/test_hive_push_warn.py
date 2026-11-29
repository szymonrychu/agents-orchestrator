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
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def get_pressure(self, wsid):
        return SimpleNamespace(version=1)

    async def put_pressure(self, wsid, body):
        raise self.error


def _target(agent_id: uuid.UUID, body_hash: str) -> hive._PressureTarget:
    return hive._PressureTarget(
        agent_id=agent_id,
        session_id=uuid.uuid4(),
        url="http://w",
        wrapper_session_id="ses_1",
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
    state.pressure_warned[agent_id] = "a"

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
