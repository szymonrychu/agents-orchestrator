"""handoff_texts: no time words, the checklists per profile, the submit tool named."""

import re
from datetime import UTC, datetime

import pytest

from agents_orchestrator import handoff_texts as t
from agents_orchestrator import inactivity

PROFILES = ("work", "chat")
HANDOFF = {
    "doing": "wiring the pressure push",
    "done": ["commit abc"],
    "next": ["open the PR", "watch CI"],
    "abandoned": [{"item": "task:bf3a", "why": "stale CI watcher, not needed"}],
}


def _all_texts() -> list[str]:
    out = [
        t.PRESSURE_LINE,
        t.SHUTDOWN_NOTICE,
        t.SHUTDOWN_REQUEST,
        t.resubmit_text(),
        t.resume_text(["T-1", "T-2"], "open the PR"),
        t.resume_text([], None),
        t.waiting_on_text(),
        t.escalation_text("s", "agent-s-0", 3, 97.0, ["next"], ["background task bf3a"]),
        t.escalation_text("s", "agent-s-0", 2, None, [], []),
        t.escalation_title("s", "agent-s-0"),
        t.stuck_title("s", "agent-s-0"),
        t.stuck_nudge_text(),
        t.stuck_text("s", "agent-s-0", "moving", "2026-11-16T10:00:00+00:00", None),
        t.shutdown_successor("agent-s-0", "text"),
        t.return_text(HANDOFF, cleared=True),
        t.return_text(HANDOFF, cleared=False),
    ]
    for level in (1, 2, 3):
        out.append(t.nudge_text(level))
    for profile in PROFILES:
        for hive in (True, False):
            for level in (1, 2, 3):
                out.append(t.checklist(profile, level, hive=hive))
            for forms in t.level_texts(profile, hive).values():
                out.extend(forms.values())
    return out


def test_no_time_words_in_any_text():
    for text in _all_texts():
        assert not re.search(r"minute|deadline|second", text, re.I), text
        assert not re.search(r"\bin \d+", text), text


def test_all_texts_plain_ascii():
    for text in _all_texts():
        assert text.isascii(), text


def test_chat_checklist_mentions_open_requests_and_never_room_reply():
    text = t.checklist("chat", 2, hive=True)
    assert "every open member request" in text
    assert "open request" in text and "who asked" in text
    assert "never send the handoff as a room reply" in text
    assert "room notes" in text


def test_work_checklist_mentions_commit_push_task_todo():
    text = t.checklist("work", 2, hive=False)
    for word in ("commit and push every worktree", "task and todo", "background task", "subagent"):
        assert word in text


def test_l2_texts_name_the_submit_tool():
    for profile in PROFILES:
        for hive in (True, False):
            texts = t.level_texts(profile, hive)
            assert set(texts) == {"l1", "l2", "l3"}
            for key in ("l2", "l3"):
                for form in ("full", "short"):
                    assert "orchestrator_handoff_submit" in texts[key][form], (key, form)
            assert "orchestrator_handoff_submit" in t.nudge_text(2)
    for level in (2, 3):
        assert "orchestrator_handoff_submit" in t.checklist("work", level, hive=True)


def test_level_texts_carry_the_line_with_the_level_name():
    texts = t.level_texts("work", True)
    assert "Level: plan." in texts["l1"]["full"]
    assert "Level: hand off." in texts["l2"]["short"]
    assert "Level: critical." in texts["l3"]["full"]
    assert "{level}" not in texts["l3"]["full"]
    assert "{pct}" in texts["l2"]["full"]


def test_shutdown_request_starts_with_write_your_handoff_now():
    assert t.SHUTDOWN_REQUEST.startswith("Write your handoff now")


def test_nudge_text_opens_with_safe_point():
    assert t.nudge_text(2).startswith("You are at a safe point: hand off now")


def test_texts_tell_agent_to_persist_scratch():
    for text in (
        t.checklist("work", 2, hive=False),
        t.checklist("chat", 3, hive=True),
        t.waiting_on_text(),
        t.SHUTDOWN_NOTICE,
        t.SHUTDOWN_REQUEST,
    ):
        assert ".scratchpad/<name>/" in text and "/tmp" in text, text


def test_checklist_rejects_unknown_level():
    with pytest.raises(ValueError):
        t.checklist("work", 4, hive=True)


def test_resume_text_is_an_instruction_list():
    text = t.resume_text(["T-9"], "finish step 3")
    assert text.startswith("Resume now: 1. call orchestrator_me")
    assert "T-9" in text and "finish step 3" in text


def test_return_text_resumes_with_next_first_and_renders_fields():
    text = t.return_text(HANDOFF, cleared=True)
    assert "Resume now:" in text and "continue with: open the PR" in text
    assert "Doing: wiring the pressure push" in text
    assert "Next, in order:\n- open the PR\n- watch CI" in text
    assert "- task:bf3a: stale CI watcher, not needed" in text
    kept = t.return_text(HANDOFF, cleared=False)
    assert "context was kept" in kept and "Resume now" not in kept


RETRO = "record what you learned (room notes, mind map, skills; volume_save for changed skills)"


@pytest.mark.parametrize(
    ("text", "then"),
    [
        (
            lambda: inactivity.close_text(
                quiet_seconds=60,
                deadline=datetime(2026, 11, 2, tzinfo=UTC),
                grace_seconds=30,
                chat=False,
                taskboard=False,
                workdir_saved=False,
            ),
            "orchestrator_self_close",
        ),
        (
            lambda: inactivity.autoclose_text(
                after_seconds=3600,
                deadline=datetime(2026, 11, 2, tzinfo=UTC),
                grace_seconds=30,
                chat=True,
                taskboard=True,
                workdir_saved=True,
                can_self_close=True,
            ),
            "orchestrator_self_close",
        ),
        (lambda: t.checklist("work", 1, hive=False), t.SUBMIT_TOOL),
        (lambda: t.checklist("work", 2, hive=False), t.SUBMIT_TOOL),
        (lambda: t.checklist("chat", 1, hive=False), t.SUBMIT_TOOL),
        (lambda: t.checklist("chat", 2, hive=False), t.SUBMIT_TOOL),
    ],
    ids=["close", "autoclose", "work1", "work2", "chat1", "chat2"],
)
def test_retro_step_in_texts(text, then):
    """Decision 940: the retro step is one step of each list, before the closing call, and the
    joins render clean punctuation."""
    rendered = text()
    assert RETRO in rendered
    assert rendered.index(RETRO) < rendered.index(then)
    assert not any(bad in rendered for bad in ("..", ".,", ".;"))


@pytest.mark.parametrize("chat", [True, False])
def test_resume_lead_after_a_clear_follows_the_profile(chat):
    # ruling 8: a cleared leader's resume list has the room notes step only for a chat agent
    text = t.resume_lead_text("cleared", HANDOFF, chat=chat)
    assert t.resume_text([], "open the PR", chat=chat) in text
    assert ("read your room notes" in text) == chat
