"""In-process fake of the claude-code-wrapper /v1 API, served by uvicorn on 127.0.0.1.

It listens on a real socket so SSE, timeouts and connection resets behave as over the network.
tests/test_fake_wrapper_contract.py runs one suite against this fake and the real wrapper image,
which keeps it honest. Turns stay `running` until a test calls `complete_turn`.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import functools
import json
import logging
import mimetypes
import os
import re
import secrets
import shutil
import socket
import stat
import tempfile
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import quote

import uvicorn
from claude_code_wrapper.events import EVENT_TYPES
from fastapi import FastAPI, Request, WebSocket
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from starlette.requests import HTTPConnection

from agents_orchestrator.k8s.render import CLIENT_COMMANDS

MAX_SESSIONS = 4
REPLAY = 100
MAX_PAGE = 1000
BINARY_SNIFF_BYTES = 8192
DOWNLOAD_CHUNK_BYTES = 1 << 20
# RFC 5987 attr-char punctuation `quote` does not already leave alone (as in the wrapper)
_ATTR_CHAR_SAFE = "!#$&+^`|"
RESUMABLE = ("stopped", "failed", "dead")
_NOTE_KEY = re.compile(r"^[a-z0-9_]{1,40}$")
_ATTACHMENT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_CLOSE = object()

log = logging.getLogger(__name__)

# the wrapper terminal protocol (wrapper README, design D2/D3)
TERMINAL_ID_RE = re.compile(r"^term_[0-9a-f]{12}$")
TERMINALS_MAX = 8
TERMINAL_SCROLLBACK_BYTES = 262144
TERMINAL_MAX_FRAME_BYTES = 65536
TERMINAL_SIZE = range(1, 1001)
ACTIVE_STATES = ("ready", "busy")


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _iso(timestamp: float) -> str:
    stamp = datetime.fromtimestamp(timestamp, UTC).isoformat(timespec="milliseconds")
    return stamp.replace("+00:00", "Z")


def _confine(workdir: Path, rel: str) -> Path:
    """The wrapper's confinement rule: relative, no NUL, real path inside the real workdir."""
    if "\x00" in rel or os.path.isabs(rel):
        raise _Err(400, "invalid_path", "path must be relative and free of NUL bytes")
    root = Path(os.path.realpath(workdir))
    resolved = Path(os.path.realpath(root / rel))
    if resolved != root and not resolved.is_relative_to(root):
        raise _Err(400, "invalid_path", "path escapes the workdir")
    return resolved


def _entry_type(mode: int) -> str:
    if stat.S_ISDIR(mode):
        return "dir"
    if stat.S_ISREG(mode):
        return "file"
    if stat.S_ISLNK(mode):
        return "symlink"
    return "other"


def _target_type(root: Path, resolved: Path, name: str) -> str | None:
    """The wrapper's rule: `dir`, `file` or `other` for a symlink resolving to an existing path
    inside the workdir; None for a dangling or looping link and one leaving the workdir."""
    rel = "" if resolved == root else resolved.relative_to(root).as_posix()
    try:
        target = _confine(root, f"{rel}/{name}" if rel else name)
        return _entry_type(os.stat(target).st_mode)
    except (_Err, OSError):
        return None


def _content_disposition(name: str) -> str:
    """The wrapper's RFC 6266 `attachment` value: ASCII `filename` fallback (everything outside
    printable ASCII, `"` and backslash becomes `_`) plus the RFC 5987 `filename*`."""
    printable = name.encode("utf-8", "replace").decode("utf-8")
    fallback = "".join(c if " " <= c <= "~" and c not in '"\\' else "_" for c in printable)
    encoded = quote(printable, safe=_ATTR_CHAR_SAFE)
    return f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}"


class _Err(Exception):
    def __init__(self, status: int, code: str, message: str = "") -> None:
        self.status, self.code, self.message = status, code, message or code


def _write_body(body: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    """The wrapper's write body: `content` (text a file can hold) and `expected`, both required,
    no other key; `expected` is null or exactly `{mtime: str, size: int >= 0}`."""
    content, expected = body.get("content"), body.get("expected")
    stamp_ok = expected is None or (
        isinstance(expected, dict)
        and set(expected) == {"mtime", "size"}
        and isinstance(expected["mtime"], str)
        and isinstance(expected["size"], int)
        and not isinstance(expected["size"], bool)
        and expected["size"] >= 0
    )
    if isinstance(content, str):
        try:
            content.encode("utf-8")
        except UnicodeEncodeError:
            content = None  # a lone surrogate is not text a file can hold
    if set(body) != {"content", "expected"} or not isinstance(content, str) or not stamp_ok:
        raise _Err(422, "invalid_request", "body must be {content: str, expected: stamp | null}")
    return content, expected


def _replace_file(target: Path, data: bytes, mode: int) -> os.stat_result:
    """The wrapper's atomic replace: a temporary file next to the target, created exclusively
    with the target's permission bits, renamed over it; removed again on a failure."""
    tmp = target.with_name(f".{target.name[:200]}.{secrets.token_hex(8)}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        try:
            os.fchmod(fd, mode)
            os.write(fd, data)
            os.fsync(fd)
            new = os.fstat(fd)
        finally:
            os.close(fd)
        os.replace(tmp, target)
    except BaseException:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise
    return new


@dataclass
class _Turn:
    turn_id: str
    text: str
    metadata: dict[str, Any]
    started_at: str
    state: str = "running"
    final_text: str | None = None
    completed_at: str | None = None

    def record(self, session_id: str) -> dict[str, Any]:
        return {
            "turn_id": self.turn_id,
            "session_id": session_id,
            "origin": "client",
            "state": self.state,
            "text": self.text,
            "final_text": self.final_text,
            "stop_reason": "end_turn" if self.state == "completed" else None,
            "error": None,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "annotations": {},
            "metadata": self.metadata,
        }

    def summary(self) -> dict[str, Any]:
        rec = self.record("")
        return {
            k: rec[k]
            for k in ("turn_id", "origin", "state", "started_at", "completed_at", "stop_reason")
        }


@dataclass
class _Session:
    session_id: str
    name: str | None
    workdir: str  # the path the real wrapper would report (logical)
    model: str | None
    backing_dir: str = ""  # the real temp directory behind the file and terminal routes
    state: str = "creating"
    has_transcript: bool = False
    idle_since: str | None = None
    context: dict[str, Any] | None = None
    current_turn_id: str | None = None
    stop_texts: list[dict[str, str]] = field(default_factory=list)  # main-chain blocks of the turn
    waiting: dict[str, Any] | None = None
    outstanding_subagents: int = 0
    bootstrap_steps: list[dict[str, Any]] = field(default_factory=list)
    error: dict[str, Any] | None = None
    permission_mode_state: str | None = None
    permission_mode_reason: str | None = None
    auth_state: str | None = None
    auth_reason: str | None = None
    turns: dict[str, _Turn] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)
    next_seq: int = 1
    turns_completed: int = 0
    created_at: str = field(default_factory=_now)
    subscribers: set[asyncio.Queue[Any]] = field(default_factory=set)

    def snapshot(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "name": self.name,
            "state": self.state,
            "step": self.state,
            "error": self.error,
            "workdir": self.workdir,
            "model": self.model,
            "effort": None,
            "created_at": self.created_at,
            "updated_at": _now(),
            "last_activity_at": _now(),
            "idle_since": self.idle_since if self.state == "ready" else None,
            "turns_completed": self.turns_completed,
            "outstanding_subagents": self.outstanding_subagents,
            "current_turn_id": self.current_turn_id,
            "stall_suspected_since": None,
            "restarts": 0,
            "context": self.context,
            "waiting": self.waiting,
            "permission_mode_state": self.permission_mode_state,
            "permission_mode_reason": self.permission_mode_reason,
            "auth_state": self.auth_state,
            "auth_reason": self.auth_reason,
            "bootstrap": {"steps": self.bootstrap_steps},
        }


@dataclass
class _Terminal:
    terminal_id: str
    session_id: str
    rows: int
    cols: int
    created_at: str = field(default_factory=_now)
    alive: bool = True
    exit_code: int | None = None
    scrollback: bytearray = field(default_factory=bytearray)
    clients: set[asyncio.Queue[Any]] = field(default_factory=set)

    def record(self) -> dict[str, Any]:
        return {
            "terminal_id": self.terminal_id,
            "session_id": self.session_id,
            "created_at": self.created_at,
            "alive": self.alive,
            "exit_code": self.exit_code,
            "attached": len(self.clients),
            "rows": self.rows,
            "cols": self.cols,
        }

    def output(self, data: bytes) -> None:
        """Append to the replay buffer (capped) and fan the bytes out to every client."""
        self.scrollback += data
        del self.scrollback[:-TERMINAL_SCROLLBACK_BYTES]
        for queue in list(self.clients):
            queue.put_nowait(data)

    def finish(self, code: int) -> None:
        """The shell exited: every client gets the exit frame, then a clean close."""
        self.alive, self.exit_code = False, code
        for queue in list(self.clients):
            queue.put_nowait({"type": "exit", "code": code})
            queue.put_nowait(1000)


class FakeWrapper:
    def __init__(self, token: str = "test-token", ping_interval: float = 15.0) -> None:
        self.token = token
        self.ping_interval = ping_interval
        self.sessions: dict[str, _Session] = {}
        self.peers: dict[str, Any] = {"enabled": False}
        self.received_turns = 0
        self.turn_texts: list[str] = []
        self.turn_metadata: list[dict[str, Any]] = []
        self.turn_lanes: list[str] = []
        self.queued_messages: list[str] = []
        self.queued_message_ids: list[str] = []  # the message_id of every text typed into a turn
        self.busy_refuses_idle = False  # knob: answer 409 busy to an idle send on a running turn
        self.turn_message_ids: list[str | None] = []  # the message_id of every POST /turns
        # the `attachments` of every POST /turns that reached the workdir (None when absent)
        self.turn_attachments: list[list[dict[str, Any]] | None] = []
        self._create_error: tuple[int, str] | None = None
        self._create_delay: tuple[float, str] | None = None
        self._create_gate: asyncio.Event | None = None
        self._create_step = "mise_install"
        self.create_entered = asyncio.Event()
        self._status_code: str | None = None
        self.last_turn_id = ""
        self._ids = 0
        self._booting = False
        self._status: int | None = None
        self._status_after: int | None = None
        self._delay = 0.0
        self._reset_after = False
        self._reset_before = False
        self._unreachable = False
        self._uv: uvicorn.Server | None = None
        self._task: asyncio.Task[None] | None = None
        self._port = 0
        # file API: every session gets a backing temp dir under this root (removed with the fake)
        self._tmp = tempfile.TemporaryDirectory(prefix="fake-wrapper-")
        self.files_max_entries = 2000
        self.file_preview_max_bytes = 1048576
        # terminal API: per-process registry, as in the wrapper
        self.terminals: dict[str, _Terminal] = {}
        self.terminals_max = TERMINALS_MAX
        # notes inbox: every accepted push per session, in arrival order; the held store keeps
        # one keyed note per key (newest wins) and appends the rest, as the wrapper does
        self.notes: dict[str, list[dict[str, Any]]] = {}
        self.notes_enabled = True
        self.notes_max_chars = 2000
        self._notes_delay = 0.0
        # context pressure (wrapper >= 0.19.0): the policy per session, the in-flight inventory
        # the gate reads, and a switch for `pressure.enabled false` (409 pressure_disabled)
        self.pressure: dict[str, dict[str, Any]] = {}
        self.pressure_enabled = True
        self.inflight: dict[str, dict[str, Any]] = {}
        self.requests: list[tuple[str, str]] = []  # (method, path) of every authenticated call
        # dialog API: the open dialog per session (the wrapper's `dialog_view` shape), the ids
        # answered so far, and the body of every accepted answer
        self._dialogs: dict[str, dict[str, Any]] = {}
        self._dialog_resolved: set[str] = set()
        self.dialog_answers: list[dict[str, Any]] = []
        # `sessions.commands.client` as the orchestrator renders it: a client command outside it
        # is 403 command_not_allowed, as in the wrapper
        self.client_commands: list[str] = list(CLIENT_COMMANDS)
        self.app = self._build_app()

    # ------------------------------------------------------------------ lifecycle

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._port}"

    @staticmethod
    def _bind(port: int = 0) -> socket.socket:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))
        sock.listen(128)
        sock.setblocking(False)
        return sock

    async def start(self) -> None:
        sock = self._bind()
        self._port = sock.getsockname()[1]
        config = uvicorn.Config(
            self.app,
            log_level="warning",
            lifespan="off",
            timeout_graceful_shutdown=1,
            ws="websockets-sansio",
        )
        self._uv = uvicorn.Server(config)
        self._task = asyncio.create_task(self._uv.serve(sockets=[sock]))
        while not self._uv.started:
            if self._task.done():
                self._task.result()
            await asyncio.sleep(0.01)

    async def stop(self) -> None:
        if self._uv is None or self._task is None:
            return
        self.drop_streams()
        self._uv.should_exit = True
        await asyncio.wait_for(self._task, 10)
        self._uv = self._task = None

    async def __aenter__(self) -> FakeWrapper:
        await self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.stop()

    # ------------------------------------------------------------------ test controls

    def workdir(self, session_id: str | None = None) -> Path:
        """The real backing directory of a session workdir (default: the newest session)."""
        return Path(self._session(session_id).backing_dir)

    def terminal(self, terminal_id: str | None = None) -> _Terminal:
        """A terminal by id (default: the newest one)."""
        if terminal_id is not None:
            return self.terminals[terminal_id]
        return next(reversed(self.terminals.values()))

    def terminal_output(self, data: bytes, terminal_id: str | None = None) -> None:
        """Make the shell print `data`: buffered for replay and sent to every attached client."""
        self.terminal(terminal_id).output(data)

    def exit_terminal(self, terminal_id: str | None = None, code: int = 0) -> None:
        """The shell exits with `code`; the terminal stays listed, not alive, until deleted."""
        self.terminal(terminal_id).finish(code)

    def _session(self, session_id: str | None = None) -> _Session:
        if session_id is not None:
            return self.sessions[session_id]
        return next(reversed(self.sessions.values()))

    def emit(self, type: str, data: dict[str, Any] | None = None, session_id: str | None = None):
        """Append an event to the session log (default: the newest session) and fan it out."""
        ses = self._session(session_id)
        env = {
            "seq": ses.next_seq,
            "ts": _now(),
            "session_id": ses.session_id,
            "type": type,
            "data": data or {},
        }
        ses.next_seq += 1
        ses.events.append(env)
        for q in list(ses.subscribers):
            q.put_nowait(env)
        return env

    def deliver_queued(self, message_id: str, session_id: str | None = None) -> dict[str, Any]:
        """The model took a text typed into the running turn: `prompt_delivered`, as wrapper
        0.24.1 emits it for a delivery within that turn."""
        assert message_id in self.queued_message_ids, f"{message_id} was never typed in"
        ses = self._session(session_id)
        data = {
            "message_id": message_id,
            "lane": "idle",
            "turn_id": ses.current_turn_id,
            "new_turn": False,
        }
        return self.emit("prompt_delivered", data, ses.session_id)

    def _set_state(self, ses: _Session, state: str) -> None:
        ses.state = state
        since = _now()
        if state == "ready":
            ses.idle_since = since
        self.emit("session_state", {"state": state, "since": since}, ses.session_id)

    async def complete_turn(self, turn_id: str, text: str = "done") -> None:
        for ses in self.sessions.values():
            turn = ses.turns.get(turn_id)
            if turn is None:
                continue
            turn.state, turn.final_text, turn.completed_at = "completed", text, _now()
            ses.turns_completed += 1
            ses.has_transcript = True
            ses.current_turn_id = None
            self.emit(
                "assistant_text",
                {"text": text, "turn_id": turn_id, "sidechain": False},
                ses.session_id,
            )
            # the real wrapper logs the idle transition before turn_completed
            self._set_state(ses, "ready")
            self.emit("turn_completed", {"record": turn.record(ses.session_id)}, ses.session_id)
            await asyncio.sleep(0)
            return
        raise KeyError(turn_id)

    def say(self, text: str, session_id: str | None = None, sidechain: bool = False):
        """An `assistant_text` event of the running turn, as the real wrapper emits it (`turn_id`
        and `sidechain`); a main-chain block is also kept for the onStop payload."""
        ses = self._session(session_id)
        message_id = self._new_id("msg")
        if not sidechain:
            ses.stop_texts.append({"message_id": message_id, "text": text})
        return self.emit(
            "assistant_text",
            {"text": text, "turn_id": ses.current_turn_id, "sidechain": sidechain},
            ses.session_id,
        )

    def on_stop_payload(self, session_id: str | None = None) -> dict[str, Any]:
        """The onStop webhook body (payload envelope) for the running turn, as the real wrapper
        sends it: `data.assistant_texts` holds the main-chain blocks of the turn."""
        ses = self._session(session_id)
        return {
            "event": "onStop",
            "session_id": ses.session_id,
            "turn_id": ses.current_turn_id,
            "ts": _now(),
            "data": {
                "turn_id": ses.current_turn_id,
                "stop_hook_active": False,
                "last_assistant_message": ses.stop_texts[-1]["text"] if ses.stop_texts else None,
                "background_tasks": [],
                "session_crons": [],
                "transcript_path": None,
                "assistant_texts": list(ses.stop_texts),
                "assistant_texts_truncated": False,
            },
        }

    async def call_on_stop(
        self, url: str, headers: dict[str, str], session_id: str | None = None
    ) -> dict[str, Any]:
        """POST the onStop webhook to `url` as the wrapper does; returns the JSON answer."""
        import httpx

        async with httpx.AsyncClient() as http:
            r = await http.post(
                url,
                json=self.on_stop_payload(session_id),
                headers={"X-CCW-Event": "onStop", **headers},
            )
        r.raise_for_status()
        return r.json()

    def set_context(
        self,
        used_tokens: int | None = None,
        window_tokens: int | None = None,
        used_percentage: float | None = None,
        model: str = "claude-sonnet-4-5",
        session_id: str | None = None,
    ) -> None:
        """Set the snapshot context; no arguments clears it (null)."""
        ses = self._session(session_id)
        if used_tokens is None and window_tokens is None:
            ses.context = None
            return
        if used_percentage is None and used_tokens is not None and window_tokens:
            used_percentage = min(100.0, max(0.0, used_tokens / window_tokens * 100))
        ses.context = {
            "used_tokens": used_tokens,
            "window_tokens": window_tokens,
            "used_percentage": used_percentage,
            "model": model,
            "source": "statusline",
            "updated_at": _now(),
        }

    def set_snapshot_waiting(
        self, reason: str | None, since: str | None = None, session_id: str | None = None
    ) -> None:
        """Set the snapshot `waiting` (wrapper 0.7.0); None clears it."""
        self._session(session_id).waiting = (
            None if reason is None else {"reason": reason, "since": since or _now()}
        )

    def set_dialog(self, state: dict[str, Any] | None, session_id: str | None = None) -> None:
        """Open a dialog (wrapper 0.11.0 `dialog_view` shape: kind, since, permission, tail).

        None or kind "none" closes it.
        """
        sid = self._session(session_id).session_id
        if state is None or state.get("kind") == "none":
            self._dialogs.pop(sid, None)
        else:
            self._dialogs[sid] = state

    def set_outstanding_subagents(self, count: int, session_id: str | None = None) -> None:
        """Set the snapshot `outstanding_subagents` (wrapper 0.10.0)."""
        self._session(session_id).outstanding_subagents = count

    def set_snapshot_permission_mode(
        self, state: str | None, reason: str | None = None, session_id: str | None = None
    ) -> None:
        """Set the snapshot `permission_mode_state` and `_reason` (wrapper 0.7.1); None clears."""
        sess = self._session(session_id)
        sess.permission_mode_state, sess.permission_mode_reason = state, reason

    def set_snapshot_auth(
        self, state: str | None, reason: str | None = None, session_id: str | None = None
    ) -> None:
        """Set the snapshot `auth_state` and `auth_reason` (wrapper T-225 release); None clears."""
        sess = self._session(session_id)
        sess.auth_state, sess.auth_reason = state, reason

    def set_bootstrap_steps(
        self, steps: list[dict[str, Any]], session_id: str | None = None
    ) -> None:
        """Set the snapshot `bootstrap.steps` (wrapper 0.7.0)."""
        self._session(session_id).bootstrap_steps = steps

    def fail_session(
        self,
        step: str,
        message: str,
        session_id: str | None = None,
        *,
        has_transcript: bool = False,
    ) -> None:
        """The session failed to bootstrap: state `failed` with the wrapper's `error`."""
        ses = self._session(session_id)
        ses.error = {"step": step, "message": message}
        ses.bootstrap_steps = [
            {"step": step, "status": "failed", "message": message[:200]},
        ]
        self.set_session_state("failed", has_transcript=has_transcript, session_id=ses.session_id)

    def set_create_error(self, status: int | None, code: str = "bootstrap_failed") -> None:
        """Answer `POST /v1/sessions` with this error status (None restores success)."""
        self._create_error = None if status is None else (status, code)

    def delay_create(self, seconds: float, step: str = "mise_install") -> None:
        """`POST /v1/sessions` registers the session at `step`, then answers after `seconds`."""
        self._create_delay = (seconds, step)

    def gate_create(self, step: str = "mise_install") -> asyncio.Event:
        """`POST /v1/sessions` registers the session at `step` (setting `create_entered`), then
        answers only once the returned event is set: an event-driven alternative to a delay."""
        self._create_gate = asyncio.Event()
        self._create_step = step
        self.create_entered.clear()
        return self._create_gate

    def drop_streams(self) -> None:
        """End every open SSE stream, as a network disconnect would."""
        for ses in self.sessions.values():
            for q in list(ses.subscribers):
                q.put_nowait(_CLOSE)

    def skip_seq(self, n: int, session_id: str | None = None) -> None:
        """Burn n sequence numbers, as a log rotation that lost those events would."""
        self._session(session_id).next_seq += n

    def set_booting(self, booting: bool) -> None:
        self._booting = booting

    def set_turn_status(self, code: int | None, error_code: str | None = None) -> None:
        """Answer every turn submission with this status (None restores normal behaviour).

        `error_code` overrides the wrapper error code (409 dialog_open, dead, ...).
        """
        self._status = code
        self._status_code = error_code

    def delay_turn_response(self, seconds: float) -> None:
        """Record the turn, then answer after `seconds` (a client timeout sees a started turn)."""
        self._delay = seconds

    def disable_pressure(self, disabled: bool = True) -> None:
        """Answer 409 pressure_disabled, as a wrapper with pressure.enabled false."""
        self.pressure_enabled = not disabled

    def set_inflight(self, session_id: str, **fields: Any) -> None:
        """Set the `GET /inflight` body of a session (subagents, background_tasks, ...)."""
        self.inflight[session_id] = fields

    def disable_notes(self, disabled: bool = True) -> None:
        """Answer 409 notes_disabled, as a wrapper with notes.enabled false."""
        self.notes_enabled = not disabled

    def delay_notes(self, seconds: float) -> None:
        """Answer every note push after `seconds` (a hanging wrapper)."""
        self._notes_delay = seconds

    def held_notes(self, session_id: str) -> list[dict[str, Any]]:
        """The notes the session would hold: keyed (newest per key) first, then appended."""
        pushed = self.notes.get(session_id, [])
        keyed: dict[str, dict[str, Any]] = {}
        for note in pushed:
            if note["key"] is not None:
                keyed.pop(note["key"], None)
                keyed[note["key"]] = note
        return [*keyed.values(), *(n for n in pushed if n["key"] is None)]

    def fail_turn_after_receive(self, code: int | None) -> None:
        """Record the turn, then answer the submission with this status (None restores)."""
        self._status_after = code

    def reset_connection_after_receive(self, enabled: bool = True) -> None:
        """Record the turn (or the text typed into a running turn), then drop the connection
        without answering."""
        self._reset_after = enabled

    def reset_connection_before_receive(self, enabled: bool = True) -> None:
        """Drop the connection after the request arrived, recording no turn."""
        self._reset_before = enabled

    async def set_unreachable(self, unreachable: bool) -> None:
        """Stop listening (connections are refused) or listen again on the same port."""
        uv = self._uv
        if uv is None or unreachable == self._unreachable:
            return
        self._unreachable = unreachable
        if unreachable:
            for server in uv.servers:
                server.close()
            for conn in list(uv.server_state.connections):
                conn.transport.abort()
            await asyncio.sleep(0.05)  # let pooled client connections notice the reset
            return
        factory = functools.partial(
            uv.config.http_protocol_class,
            config=uv.config,
            server_state=uv.server_state,
            app_state=uv.lifespan.state,
        )
        loop = asyncio.get_running_loop()
        uv.servers = [await loop.create_server(factory, sock=self._bind(self._port))]

    def set_session_state(
        self, state: str, has_transcript: bool | None = None, session_id: str | None = None
    ) -> None:
        ses = self._session(session_id)
        if has_transcript is not None:
            ses.has_transcript = has_transcript
        if state != "busy":
            ses.current_turn_id = None
        self._set_state(ses, state)

    def add_persisted_session(
        self,
        workdir: str,
        *,
        name: str | None = None,
        model: str | None = None,
        turns_completed: int = 1,
        created_at: str | None = None,
    ) -> str:
        """A session found on disk at start, as the wrapper's `load_persisted` lists it.

        A session persisted live comes back `stopped` (its claude died with the old process),
        with its completed turns and transcript, so the wrapper's resume accepts it. No event
        is emitted: the fake starts with it rather than observing a transition. `workdir` is
        the path the wrapper reports (`/workdir/...`). Returns the session id.
        """
        sid = self._new_id("ses_")
        backing = Path(self._tmp.name, sid).resolve()
        backing.mkdir(exist_ok=True)
        ses = _Session(sid, name, workdir, model, backing_dir=str(backing), state="stopped")
        ses.turns_completed = turns_completed
        ses.has_transcript = turns_completed > 0
        if created_at is not None:
            ses.created_at = created_at
        self.sessions[sid] = ses
        return sid

    # ------------------------------------------------------------------ http

    def _abort(self, request: Request) -> None:
        assert self._uv is not None
        peer = tuple(request.scope["client"])
        for conn in list(self._uv.server_state.connections):
            if conn.transport.get_extra_info("peername") == peer:
                conn.transport.abort()

    def _auth(self, request: HTTPConnection) -> None:
        if request.headers.get("authorization") != f"Bearer {self.token}":
            raise _Err(401, "unauthorized", "missing or invalid bearer token")
        method = request.scope.get("method") or request.scope["type"]
        self.requests.append((method, request.url.path))

    def _get(self, session_id: str) -> _Session:
        ses = self.sessions.get(session_id)
        if ses is None:
            raise _Err(404, "not_found", f"unknown session {session_id}")
        return ses

    def _new_id(self, prefix: str) -> str:
        self._ids += 1
        return f"{prefix}{self._ids:012x}"

    def _build_app(self) -> FastAPI:  # noqa: C901, PLR0915
        app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

        @app.exception_handler(_Err)
        async def _err(_r: Request, exc: _Err) -> JSONResponse:
            headers = {"WWW-Authenticate": "Bearer"} if exc.status == 401 else None
            body = {"error": {"code": exc.code, "message": exc.message}}
            return JSONResponse(body, status_code=exc.status, headers=headers)

        @app.exception_handler(RequestValidationError)
        async def _invalid(_r: Request, exc: RequestValidationError) -> JSONResponse:
            body = {"error": {"code": "invalid_request", "message": str(exc.errors())[:200]}}
            return JSONResponse(body, status_code=422)

        @app.get("/healthz")
        async def healthz() -> dict[str, str]:
            return {"status": "ok"}

        @app.get("/readyz")
        async def readyz() -> dict[str, str]:
            return {"status": "ready"}

        @app.get("/v1/sessions")
        async def list_sessions(request: Request, state: str | None = None) -> dict[str, Any]:
            self._auth(request)
            snaps = [s.snapshot() for s in self.sessions.values() if state in (None, s.state)]
            return {"sessions": snaps}

        @app.post("/v1/sessions", status_code=201)
        async def create_session(request: Request) -> dict[str, Any]:
            self._auth(request)
            body = await self._json_body(request)
            if self._create_error is not None:
                raise _Err(*self._create_error)
            live = [s for s in self.sessions.values() if s.state in ("creating", "ready", "busy")]
            if len(live) >= MAX_SESSIONS:
                raise _Err(429, "too_many_sessions")
            sid = self._new_id("ses_")
            name = body.get("name")
            backing = Path(self._tmp.name, sid).resolve()
            backing.mkdir(exist_ok=True)
            workdir = f"/workdir/{body.get('workdir') or name or sid}"
            ses = _Session(sid, name, workdir, None, backing_dir=str(backing))
            ses.model = body.get("model")
            self.sessions[sid] = ses
            self._set_state(ses, "creating")
            if self._create_gate is not None:
                ses.bootstrap_steps = [{"step": self._create_step, "status": "running"}]
                self.create_entered.set()
                await self._create_gate.wait()
            elif self._create_delay is not None:
                seconds, step = self._create_delay
                ses.bootstrap_steps = [{"step": step, "status": "running"}]
                await asyncio.sleep(seconds)
            self._set_state(ses, "ready")
            return ses.snapshot()

        @app.get("/v1/sessions/{session_id}")
        async def get_session(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            return self._get(session_id).snapshot()

        @app.delete("/v1/sessions/{session_id}")
        async def delete_session(
            session_id: str, request: Request, purge: bool = False
        ) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            if ses.state == "creating":
                raise _Err(409, "invalid_state", "the session is still creating")
            if ses.state != "stopped":
                self._set_state(ses, "stopped")
            snap = ses.snapshot()
            self._close_terminals(session_id)
            self.emit("session_closed", {}, session_id)
            for q in list(ses.subscribers):
                q.put_nowait(_CLOSE)
            if purge:
                del self.sessions[session_id]
                shutil.rmtree(ses.backing_dir, ignore_errors=True)
            return snap

        @app.post("/v1/sessions/{session_id}/resume")
        async def resume(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            if ses.state not in RESUMABLE:
                raise _Err(409, "not_resumable", f"state is {ses.state}")
            if not ses.has_transcript:
                raise _Err(409, "not_resumable", "no transcript (claude never took a turn)")
            self._set_state(ses, "ready")
            return ses.snapshot()

        @app.post("/v1/sessions/{session_id}/turns", status_code=202)
        async def submit_turn(session_id: str, request: Request) -> Any:  # noqa: C901
            self._auth(request)
            ses = self._get(session_id)
            body = await self._json_body(request)
            if self._reset_before:
                self._abort(request)
                return JSONResponse({}, status_code=500)
            if self._status is not None:
                code = self._status
                raise _Err(
                    code,
                    self._status_code or {409: "busy", 503: "booting"}.get(code, f"http_{code}"),
                )
            if self._booting or ses.state == "creating":
                raise _Err(503, "booting", "the session is still booting")
            if ses.state != "ready" and ses.state != "busy":
                raise _Err(503, "dead", f"the session is {ses.state}")
            lane = body.get("lane", "regular")
            text, metadata = body.get("text"), body.get("metadata", {})
            if not isinstance(text, str) or not isinstance(metadata, dict):
                raise _Err(422, "invalid_request", "text must be a string, metadata an object")
            if ses.state == "busy" and lane == "idle" and self.busy_refuses_idle:
                raise _Err(409, "busy", "a turn is already running")
            if ses.state == "busy" and lane == "idle" and ses.current_turn_id:
                # wrapper 0.24.1: the text is typed into the running turn, no new turn starts
                self.queued_messages.append(text)
                queued_id = body.get("message_id") or self._new_id("msg-")
                self.queued_message_ids.append(queued_id)
                if self._reset_after:
                    self._abort(request)
                return {
                    "turn_id": ses.current_turn_id,
                    "state": "running",
                    "lane": lane,
                    "queued": True,
                    "message_id": queued_id,
                }
            message_id = body.get("message_id")
            self.turn_message_ids.append(message_id)
            self._write_turn_files(ses, body.get("files"))
            attachments = body.get("attachments")
            self._write_turn_attachments(ses, message_id, attachments)
            self.turn_attachments.append(attachments)
            turn = _Turn(self._new_id("turn-"), text, metadata, _now())
            ses.turns[turn.turn_id] = turn
            ses.current_turn_id = turn.turn_id
            ses.stop_texts = []
            self.received_turns += 1
            self.turn_texts.append(text)
            self.turn_metadata.append(metadata)
            self.turn_lanes.append(lane)
            self.last_turn_id = turn.turn_id
            self._set_state(ses, "busy")
            sid = ses.session_id
            self.emit(
                "user_message",
                {"turn_id": turn.turn_id, "origin": "client", "text": text, "files": []},
                sid,
            )  # noqa: E501
            self.emit(
                "turn_started", {"turn_id": turn.turn_id, "origin": "client", "text": text}, sid
            )  # noqa: E501
            if self._reset_after:
                self._abort(request)
            if self._status_after is not None:
                code = self._status_after
                raise _Err(code, f"http_{code}")
            if self._delay:
                await asyncio.sleep(self._delay)
            return {"turn_id": turn.turn_id, "state": "running"}

        @app.get("/v1/sessions/{session_id}/turns")
        async def list_turns(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            return {"turns": [t.summary() for t in self._get(session_id).turns.values()]}

        @app.get("/v1/sessions/{session_id}/turns/{turn_id}")
        async def get_turn(session_id: str, turn_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            turn = self._get(session_id).turns.get(turn_id)
            if turn is None:
                raise _Err(404, "not_found", f"unknown turn {turn_id}")
            return turn.record(session_id)

        @app.post("/v1/sessions/{session_id}/interrupt")
        async def interrupt(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            turn = ses.turns.get(ses.current_turn_id or "")
            if turn is not None:
                turn.state, turn.completed_at = "interrupted", _now()
                ses.current_turn_id = None
                self.emit("turn_failed", {"record": turn.record(session_id)}, session_id)
                self._set_state(ses, "ready")
            return ses.snapshot()

        @app.post("/v1/sessions/{session_id}/commands", status_code=202)
        async def commands(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            body = await self._json_body(request)
            name = body.get("name") or body.get("command")
            if name not in self.client_commands:
                raise _Err(403, "command_not_allowed", f"command {name} is not allowed")
            self.emit("command_queued", {"name": name}, session_id)
            return {"command_id": self._new_id("cmd-"), "state": "queued"}

        @app.get("/v1/sessions/{session_id}/dialog")
        async def get_dialog(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            return self._dialogs.get(
                session_id, {"kind": "none", "since": None, "permission": None, "tail": None}
            )

        @app.post("/v1/sessions/{session_id}/dialog")
        async def answer_dialog(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            body = await self._json_body(request)
            action, request_id = body.get("action"), body.get("request_id")
            if action not in ("allow", "deny", "dismiss"):
                raise _Err(422, "invalid_request", "action: allow, deny or dismiss")
            if action != "dismiss" and not request_id:
                raise _Err(422, "invalid_request", "request_id: required for allow and deny")
            dialog = self._dialogs.get(session_id)
            perm = dialog.get("permission") if dialog else None
            if action != "dismiss":
                if request_id in self._dialog_resolved:
                    raise _Err(409, "permission_resolved", "already answered")
                if perm is None:
                    raise _Err(409, "no_dialog", "no permission request is open")
                if perm["request_id"] != request_id:
                    raise _Err(409, "dialog_changed", "another request is open")
                self._dialog_resolved.add(request_id)
                self._dialogs.pop(session_id)
                self.dialog_answers.append(body)
                return {"status": "answered", "request_id": request_id, "behavior": action}
            if dialog is None:
                raise _Err(409, "no_dialog", "no dialog is open")
            since = body.get("expect_since")
            if since is not None and since != dialog.get("since"):
                raise _Err(409, "dialog_changed", "the dialog changed")
            if dialog["kind"] in ("permission", "usage_wait"):
                raise _Err(409, "not_dismissable", f"a {dialog['kind']} dialog is not dismissable")
            self._dialogs.pop(session_id)
            self.dialog_answers.append(body)
            return {"status": "dismissed", "escape_sent": True}

        @app.post("/v1/sessions/{session_id}/notes", status_code=202)
        async def push_note(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            if self._notes_delay:
                await asyncio.sleep(self._notes_delay)
            body = await self._json_body(request)
            if not self.notes_enabled:
                raise _Err(409, "notes_disabled", "notes are disabled (notes.enabled is false)")
            ses = self._get(session_id)
            if ses.state in RESUMABLE:
                raise _Err(409, "invalid_state", f"state is {ses.state}")
            text, key, source = body.get("text"), body.get("key"), body.get("source")
            if set(body) - {"text", "key", "source"}:
                raise _Err(422, "invalid_request", "unknown field")
            if not isinstance(text, str) or not text:
                raise _Err(422, "invalid_request", "text: must be a non-empty string")
            if key is not None and not (isinstance(key, str) and _NOTE_KEY.fullmatch(key)):
                raise _Err(422, "invalid_request", "key: must match ^[a-z0-9_]{1,40}$")
            if source is not None and not (isinstance(source, str) and len(source) <= 80):
                raise _Err(422, "invalid_request", "source: must be a string of at most 80")
            if len(text) > self.notes_max_chars:
                raise _Err(422, "invalid_request", f"text: at most {self.notes_max_chars} chars")
            self.notes.setdefault(session_id, []).append(
                {"text": text, "key": key, "source": source}
            )
            payload = {"key": key, "source": source, "text": text, "chars": len(text)}
            self.emit("note_received", payload, session_id)
            return {"key": key, "pending": len(self.held_notes(session_id))}

        @app.put("/v1/sessions/{session_id}/pressure")
        async def put_pressure(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            body = await self._json_body(request)
            if not self.pressure_enabled:
                raise _Err(409, "pressure_disabled", "context pressure is disabled")
            self._get(session_id)
            version = body.get("version")
            if not isinstance(version, int) or version < 1:
                raise _Err(422, "invalid_request", "version: must be an integer of at least 1")
            cur = self.pressure.get(session_id)
            if cur is not None and version < cur["version"]:
                raise _Err(409, "stale_version", f"policy version {version} is older")
            result = "unchanged" if cur == body else "set"
            self.pressure[session_id] = body
            return {"version": version, "result": result, "level": 0}

        @app.get("/v1/sessions/{session_id}/pressure")
        async def get_pressure(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            pol = self.pressure.get(session_id)
            return {
                "version": pol["version"] if pol else None,
                "level": 0,
                "context": self._get(session_id).context,
                "handoff_state": pol.get("handoff_state", "none") if pol else "none",
                "deliveries": 0,
                "stop_blocks_this_turn": 0,
            }

        @app.delete("/v1/sessions/{session_id}/pressure", status_code=204)
        async def delete_pressure(session_id: str, request: Request) -> Response:
            self._auth(request)
            self._get(session_id)
            self.pressure.pop(session_id, None)
            return Response(status_code=204)

        @app.get("/v1/sessions/{session_id}/inflight")
        async def get_inflight(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            return self.inflight.get(session_id, {})

        @app.get("/v1/sessions/{session_id}/files")
        async def list_files(
            session_id: str, request: Request, path: str = "", offset: int = 0
        ) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            if offset < 0:
                raise _Err(422, "invalid_request", "offset must be >= 0")
            root, resolved = self._locate(ses, path)
            if not resolved.exists():
                raise _Err(404, "not_found", "no such file or directory")
            if not resolved.is_dir():
                raise _Err(400, "not_a_directory", "path is not a directory")
            rows = []
            for entry in os.scandir(resolved):
                st = entry.stat(follow_symlinks=False)
                kind = _entry_type(st.st_mode)
                target_type = (
                    _target_type(root, resolved, entry.name) if kind == "symlink" else None
                )
                rows.append(
                    (
                        kind != "dir",
                        os.fsencode(entry.name),
                        {
                            "name": entry.name,
                            "type": kind,
                            "size": st.st_size if kind == "file" else None,
                            "mtime": _iso(st.st_mtime),
                            "target_type": target_type,
                        },
                    )
                )
            rows.sort(key=lambda row: (row[0], row[1]))
            size = self.files_max_entries
            more = offset + size < len(rows)
            return {
                "session_id": session_id,
                "root": ses.workdir,  # the reported (logical) workdir, as the real wrapper does
                "path": "" if resolved == root else resolved.relative_to(root).as_posix(),
                "entries": [row[2] for row in rows[offset : offset + size]],
                "next_offset": offset + size if more else None,
            }

        @app.get("/v1/sessions/{session_id}/files/content")
        async def file_content(session_id: str, request: Request, path: str = "") -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            root, resolved = self._locate(ses, path)
            if not resolved.exists():
                raise _Err(404, "not_found", "no such file or directory")
            st = resolved.stat()
            if not stat.S_ISREG(st.st_mode):
                raise _Err(400, "not_a_file", "path is not a regular file")
            out: dict[str, Any] = {
                "session_id": session_id,
                "path": "" if resolved == root else resolved.relative_to(root).as_posix(),
                "size": st.st_size,
                "mtime": _iso(st.st_mtime),
                "mime": mimetypes.guess_type(resolved.name)[0],
                "kind": "too_large",
                "content": None,
            }
            if st.st_size > self.file_preview_max_bytes:
                return out
            data = resolved.read_bytes()
            try:
                if b"\x00" in data[:BINARY_SNIFF_BYTES]:
                    raise UnicodeDecodeError("utf-8", b"", 0, 1, "NUL byte")
                out["content"], out["kind"] = data.decode("utf-8"), "text"
            except UnicodeDecodeError:
                out["kind"] = "binary"
            return out

        @app.put("/v1/sessions/{session_id}/files/content")
        async def write_file_content(
            session_id: str, request: Request, path: str = ""
        ) -> dict[str, Any]:
            self._auth(request)
            content, expected = _write_body(await self._json_body(request))
            ses = self._get(session_id)
            root, resolved = self._locate(ses, path)
            data = content.encode("utf-8")
            if len(data) > self.file_preview_max_bytes:
                limit = self.file_preview_max_bytes
                raise _Err(413, "too_large", f"content is over the {limit} byte limit")
            if resolved == root:
                raise _Err(400, "not_a_file", "path is not a regular file")
            if not resolved.exists():
                raise _Err(404, "not_found", "no such file or directory")
            st = resolved.stat()
            if not stat.S_ISREG(st.st_mode):
                raise _Err(400, "not_a_file", "path is not a regular file")
            if expected is not None and (
                expected["mtime"] != _iso(st.st_mtime) or expected["size"] != st.st_size
            ):
                raise _Err(409, "file_changed", "the file changed since it was read")
            new = _replace_file(resolved, data, stat.S_IMODE(st.st_mode))
            return {
                "session_id": session_id,
                "path": resolved.relative_to(root).as_posix(),
                "size": new.st_size,
                "mtime": _iso(new.st_mtime),
            }

        @app.get("/v1/sessions/{session_id}/files/download")
        async def file_download(
            session_id: str, request: Request, path: str = ""
        ) -> StreamingResponse:
            self._auth(request)
            ses = self._get(session_id)
            _, resolved = self._locate(ses, path)
            if not resolved.exists():
                raise _Err(404, "not_found", "no such file or directory")
            size = resolved.stat().st_size
            if not resolved.is_file():
                raise _Err(400, "not_a_file", "path is not a regular file")

            async def stream() -> AsyncIterator[bytes]:
                with resolved.open("rb") as handle:
                    while chunk := await asyncio.to_thread(handle.read, DOWNLOAD_CHUNK_BYTES):
                        yield chunk

            return StreamingResponse(
                stream(),
                headers={
                    "Content-Type": mimetypes.guess_type(resolved.name)[0]
                    or "application/octet-stream",
                    "Content-Length": str(size),
                    "Content-Disposition": _content_disposition(
                        PurePosixPath(os.path.normpath(path)).name
                    ),
                    "X-Content-Type-Options": "nosniff",
                    "Cache-Control": "no-store",
                },
            )

        @app.post("/v1/sessions/{session_id}/terminals", status_code=201)
        async def create_terminal(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            body = await self._json_body(request)
            if set(body) - {"rows", "cols"}:
                raise _Err(422, "invalid_request", "only rows and cols are accepted")
            size = {"rows": body.get("rows", 24), "cols": body.get("cols", 80)}
            for value in size.values():
                if not isinstance(value, int) or isinstance(value, bool):
                    raise _Err(422, "invalid_request", "rows and cols must be integers")
                if value not in TERMINAL_SIZE:
                    raise _Err(422, "invalid_size", "rows and cols must be between 1 and 1000")
            if ses.state not in ACTIVE_STATES:
                raise _Err(409, "session_not_active", f"the session is {ses.state}")
            if len(self.terminals) >= self.terminals_max:
                raise _Err(409, "terminal_limit", "too many terminals")
            tid = f"term_{secrets.token_hex(6)}"  # unique across fakes, like the wrapper
            term = _Terminal(tid, session_id, **size)
            self.terminals[tid] = term
            return term.record()

        @app.get("/v1/sessions/{session_id}/terminals")
        async def list_terminals(session_id: str, request: Request) -> dict[str, Any]:
            self._auth(request)
            self._get(session_id)
            rows = [t.record() for t in self.terminals.values() if t.session_id == session_id]
            return {"terminals": rows}

        @app.delete("/v1/sessions/{session_id}/terminals/{terminal_id}", status_code=204)
        async def delete_terminal(session_id: str, terminal_id: str, request: Request) -> Response:
            self._auth(request)
            self._get(session_id)
            self._terminal_of(session_id, terminal_id).finish(-9)
            del self.terminals[terminal_id]
            return Response(status_code=204)

        @app.websocket("/v1/sessions/{session_id}/terminals/{terminal_id}/attach")
        async def attach_terminal(ws: WebSocket, session_id: str, terminal_id: str) -> None:
            try:  # denied before accept with the HTTP status the real wrapper answers
                self._auth(ws)
                ses = self._get(session_id)
                term = self._terminal_of(session_id, terminal_id)
                if ses.state not in ACTIVE_STATES:
                    raise _Err(409, "session_not_active", f"the session is {ses.state}")
            except _Err as exc:
                body = {"error": {"code": exc.code, "message": exc.message}}
                await ws.send_denial_response(JSONResponse(body, status_code=exc.status))
                return
            await ws.accept()
            await self._serve_terminal(ws, term)

        @app.get("/v1/peers")
        async def peers(request: Request) -> dict[str, Any]:
            self._auth(request)
            return self.peers

        @app.get("/v1/sessions/{session_id}/history")
        async def history(
            session_id: str,
            request: Request,
            after_seq: int = 0,
            limit: int = 100,
            before_seq: int | None = None,
            types: str | None = None,
        ) -> dict[str, Any]:
            self._auth(request)
            ses = self._get(session_id)
            if limit < 1 or after_seq < 0 or (before_seq is not None and before_seq < 0):
                raise _Err(422, "invalid_request", "bad query values")
            wanted: set[str] | None = None
            if types is not None:
                names = {t.strip() for t in types.split(",") if t.strip()}
                unknown = sorted(names - set(EVENT_TYPES))
                if unknown or not names:
                    raise _Err(400, "invalid_request", f"unknown event types: {unknown}")
                wanted = names
            if before_seq is not None and "after_seq" in request.query_params:
                raise _Err(400, "invalid_request", "before_seq and after_seq are exclusive")
            size = min(limit, MAX_PAGE)
            match = [e for e in ses.events if wanted is None or e["type"] in wanted]
            if before_seq is not None:
                older = [e for e in match if e["seq"] < before_seq]
                page, more = older[-size:], len(older) > size
                next_seq = page[-1]["seq"] if page else before_seq
                return {
                    "events": page,
                    "next_seq": next_seq,
                    "has_more": any(e["seq"] > next_seq for e in match),
                    "prev_seq": page[0]["seq"] if page and more else None,
                    "has_more_before": more,
                }
            newer = [e for e in match if e["seq"] > after_seq]
            page = newer[:size]
            return {
                "events": page,
                "next_seq": page[-1]["seq"] if page else after_seq,
                "has_more": len(newer) > size,
            }

        @app.get("/v1/sessions/{session_id}/events")
        async def events(
            session_id: str, request: Request, after_seq: int | None = None
        ) -> StreamingResponse:
            self._auth(request)
            ses = self._get(session_id)
            start = after_seq
            last_id = request.headers.get("last-event-id")
            if last_id is not None and last_id.strip():
                try:
                    start = max(0, int(last_id))
                except ValueError as exc:
                    raise _Err(
                        400, "invalid_last_event_id", "Last-Event-ID must be an integer"
                    ) from exc
            queue: asyncio.Queue[Any] = asyncio.Queue()
            ses.subscribers.add(queue)
            replay = (
                ses.events[-REPLAY:]
                if start is None
                else [e for e in ses.events if e["seq"] > start]
            )
            return StreamingResponse(
                self._stream(ses, queue, replay, start or 0),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache"},
            )

        return app

    def _terminal_of(self, session_id: str, terminal_id: str) -> _Terminal:
        if not TERMINAL_ID_RE.fullmatch(terminal_id):
            raise _Err(422, "invalid_request", "invalid terminal id")
        term = self.terminals.get(terminal_id)
        if term is None or term.session_id != session_id:
            raise _Err(404, "terminal_not_found", f"unknown terminal {terminal_id}")
        return term

    def _close_terminals(self, session_id: str) -> None:
        for tid, term in list(self.terminals.items()):
            if term.session_id == session_id:
                term.finish(-9)
                del self.terminals[tid]

    async def _serve_terminal(self, ws: WebSocket, term: _Terminal) -> None:
        """The wrapper attach protocol: replay, echo input as output, resize/ping, exit frame."""
        for start in range(0, len(term.scrollback), TERMINAL_MAX_FRAME_BYTES):
            await ws.send_bytes(bytes(term.scrollback[start : start + TERMINAL_MAX_FRAME_BYTES]))
        if not term.alive:
            await ws.send_text(json.dumps({"type": "exit", "code": term.exit_code}))
            await ws.close(1000)
            return
        queue: asyncio.Queue[Any] = asyncio.Queue()
        term.clients.add(queue)
        pump = asyncio.create_task(self._pump(ws, queue))
        try:
            while True:
                msg = await ws.receive()
                if msg["type"] == "websocket.disconnect":
                    return
                if msg.get("bytes") is not None:
                    if len(msg["bytes"]) > TERMINAL_MAX_FRAME_BYTES:
                        queue.put_nowait(1009)
                        continue
                    term.output(msg["bytes"])
                elif not self._control(term, msg.get("text") or "", queue):
                    queue.put_nowait(1003)
        finally:
            term.clients.discard(queue)
            pump.cancel()

    @staticmethod
    async def _pump(ws: WebSocket, queue: asyncio.Queue[Any]) -> None:
        """Send queued items: bytes as binary, dicts as JSON text, an int closes with that code."""
        while True:
            item = await queue.get()
            if isinstance(item, bytes):
                await ws.send_bytes(item)
            elif isinstance(item, dict):
                await ws.send_text(json.dumps(item))
            else:
                await ws.close(item)
                return

    @staticmethod
    def _control(term: _Terminal, text: str, queue: asyncio.Queue[Any]) -> bool:
        """Handle one JSON control frame; False for a frame the protocol does not know."""
        try:
            frame = json.loads(text)
        except ValueError:
            return False
        kind = frame.get("type") if isinstance(frame, dict) else None
        if kind == "ping":
            queue.put_nowait({"type": "pong"})
        elif kind == "resize":
            rows, cols = frame.get("rows"), frame.get("cols")
            if all(
                isinstance(v, int) and not isinstance(v, bool) and v in TERMINAL_SIZE
                for v in (rows, cols)
            ):
                term.rows, term.cols = rows, cols
            else:
                log.warning("ignored bad resize frame %r", frame)
        else:
            return False
        return True

    @staticmethod
    def _locate(ses: _Session, rel: str) -> tuple[Path, Path]:
        """(real root, resolved) inside the backing dir: a vanished workdir is not_found,
        an escape invalid_path."""
        if not os.path.isdir(ses.backing_dir):
            raise _Err(404, "not_found", "the session workdir does not exist")
        return Path(os.path.realpath(ses.backing_dir)), _confine(Path(ses.backing_dir), rel)

    def _write_turn_files(self, ses: _Session, files: Any) -> None:
        """The turn `files` field: relative path to text, written into the workdir first."""
        if files is None:
            return
        if not isinstance(files, dict) or not all(isinstance(v, str) for v in files.values()):
            raise _Err(422, "invalid_request", "files must map paths to text")
        for rel, content in files.items():
            target = _confine(Path(ses.backing_dir), rel)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")

    def _write_turn_attachments(self, ses: _Session, message_id: Any, attachments: Any) -> None:
        """The turn `attachments` field, as the real wrapper writes it: bytes under
        `.attachments/<message_id>/<name>` plus `.attachments/.gitignore`; a repeat overwrites."""
        if attachments is None:
            return
        if not isinstance(attachments, list) or not isinstance(message_id, str) or not message_id:
            raise _Err(400, "invalid_attachment", "attachments need a list and a message_id")
        decoded: list[tuple[str, bytes]] = []
        for item in attachments:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                raise _Err(400, "invalid_attachment", "attachment must be an object with a name")
            if not _ATTACHMENT_NAME.fullmatch(item["name"]):
                raise _Err(400, "invalid_attachment", "bad attachment name")
            try:
                data = base64.b64decode(item.get("data_b64", ""), validate=True)
            except (ValueError, TypeError) as exc:
                raise _Err(400, "invalid_attachment", "data_b64 is not base64") from exc
            if not data:
                raise _Err(400, "invalid_attachment", "empty attachment")
            decoded.append((item["name"], data))
        root = _confine(Path(ses.backing_dir), ".attachments")
        folder = _confine(Path(ses.backing_dir), f".attachments/{message_id}")
        folder.mkdir(parents=True, exist_ok=True)
        (root / ".gitignore").write_text("*\n", encoding="utf-8")
        for name, data in decoded:
            (folder / name).write_bytes(data)

    @staticmethod
    async def _json_body(request: Request) -> dict[str, Any]:
        raw = await request.body()
        if not raw:
            return {}
        try:
            body = json.loads(raw)
        except ValueError as exc:
            raise _Err(422, "invalid_request", "body is not JSON") from exc
        if not isinstance(body, dict):
            raise _Err(422, "invalid_request", "body must be an object")
        return body

    @staticmethod
    def _frame(env: dict[str, Any], with_id: bool = True) -> bytes:
        head = f"id: {env['seq']}\n" if with_id else ""
        data = json.dumps(env, separators=(",", ":"))
        return f"{head}event: {env['type']}\ndata: {data}\n\n".encode()

    async def _stream(
        self,
        ses: _Session,
        queue: asyncio.Queue[Any],
        replay: list[dict[str, Any]],
        sent: int,
    ) -> AsyncIterator[bytes]:
        try:
            for env in replay:
                sent = max(sent, env["seq"])
                yield self._frame(env)
                if env["type"] == "session_closed":
                    return
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), self.ping_interval)
                except TimeoutError:
                    yield b": ping\n\n"
                    continue
                if item is _CLOSE:
                    return
                if item["seq"] <= sent:
                    continue
                sent = item["seq"]
                yield self._frame(item)
                if item["type"] == "session_closed":
                    return
        finally:
            ses.subscribers.discard(queue)
            with contextlib.suppress(Exception):
                queue.put_nowait(_CLOSE)
