"""Texts of the weekly usage limits (S-101): the notices to a session's leader and the owner's
taskboard notice task. Plain ASCII."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from agents_orchestrator.spec import UsageState

NOTICE_SOFT = "usage_soft"
NOTICE_HARD = "usage_hard"
NOTICE_LIFTED = "usage_lifted"
TASK_LABEL = "usage"

# A Level is a usage state with a limit reached.
Level = Literal["soft", "hard"]


def _at(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def soft_text(percent: float, limit: int, resets_at: datetime, *, can_self_close: bool) -> str:
    """A session that cannot self-close (a superleader) is not asked to."""
    close = ", then self-close (orchestrator_self_close)" if can_self_close else ""
    return (
        f"Orchestrator notice (usage soft limit): weekly usage is {percent:g}%, at or above"
        f" this session's soft limit of {limit}% until {_at(resets_at)}. Take no new work:"
        " answer new requests that the usage soft limit is reached, finish the current"
        " assignment, digest pending and incoming work into taskboard tasks or specs with enough"
        f" context to resume{close}."
    )


def hard_text(percent: float, limit: int, resets_at: datetime, handoff_seconds: int) -> str:
    return (
        f"Orchestrator notice (usage hard limit): weekly usage is {percent:g}%, at or above"
        f" the hard limit of {limit}% until {_at(resets_at)}. Stop now and write the handoff:"
        " what is done, what is next, where the work is. This session is stopped"
        f" {handoff_seconds / 60:g} minutes after this message reached you."
    )


def lifted_text(resets_at: datetime) -> str:
    return (
        "Orchestrator notice (usage limits lifted): weekly usage is below this session's limits"
        f" (the window resets {_at(resets_at)}). Normal work may resume."
    )


def window_of(resets_at: datetime) -> datetime:
    """The weekly window a reading belongs to: its reset to the minute, since readings of one
    window carry `resets_at` a few seconds apart."""
    return resets_at.astimezone(UTC).replace(second=0, microsecond=0)


def client_key(level: Level, resets_at: datetime) -> str:
    """One owner task per weekly window and level."""
    return f"usage-{level}-{window_of(resets_at):%Y%m%dT%H%M%SZ}"


def task_title(level: Level, resets_at: datetime) -> str:
    return f"Weekly usage {level} limit reached until {_at(resets_at)}"


def task_body(level: Level, resets_at: datetime) -> str:
    effect = (
        "Sessions at their soft limit take no new work, finish their assignment and self-close."
        if level == "soft"
        else "Sessions at the hard limit write a handoff and are stopped."
    )
    return f"- Window: weekly, resets {_at(resets_at)}\n- {effect}"
