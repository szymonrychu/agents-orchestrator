"""SessionSpec model and the validation that needs server settings."""

from __future__ import annotations

import hashlib
import json
import posixpath
import re
import secrets
import string
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Annotated, Any, Literal, NamedTuple, TypeGuard
from urllib.parse import urlparse

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_serializer,
    model_validator,
)

from agents_orchestrator import rendering

if TYPE_CHECKING:
    from agents_orchestrator.settings import Settings

# Bounds of an inactivity limit (0 = off); shared by the ORCH_INACTIVITY_* settings and
# `spec.inactivity`.
INACTIVITY_MIN_SECONDS = 60
INACTIVITY_MAX_SECONDS = 2592000

# Kubernetes access tiers of a namespace, weakest first (the canonical order of a spec list).
KUBE_TIERS: tuple[str, ...] = ("read", "port-forward", "exec", "edit", "admin")
KubeTier = Literal["read", "port-forward", "exec", "edit", "admin"]
# Tiers without a built-in ClusterRole: bound to custom roles named `<role prefix><tier>`.
KUBE_CUSTOM_ROLE_TIERS: tuple[str, ...] = ("port-forward", "exec")
_NAMESPACE_RE = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")

SLUG_MAX = 40
RESERVED_PLUGIN = "orchestrator"
_LABEL_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_ENV_KEY_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_RESERVED_ENV_PREFIXES = ("CCW_", "CLAUDE_", "ANTHROPIC_", "ORCH_")
_RESERVED_ENV_SUFFIXES = ("_PROXY", "_BASE_URL")
_QUANTITY_RE = re.compile(
    r"([+-]?(?:\d+\.?\d*|\.\d+))(Ki|Mi|Gi|Ti|Pi|Ei|[numkMGTPE]|[eE][+-]?\d+)?"
)
_SUFFIX: dict[str, Decimal] = {
    "n": Decimal("1e-9"),
    "u": Decimal("1e-6"),
    "m": Decimal("1e-3"),
    "": Decimal(1),
    "k": Decimal("1e3"),
    "M": Decimal("1e6"),
    "G": Decimal("1e9"),
    "T": Decimal("1e12"),
    "P": Decimal("1e15"),
    "E": Decimal("1e18"),
    "Ki": Decimal(2**10),
    "Mi": Decimal(2**20),
    "Gi": Decimal(2**30),
    "Ti": Decimal(2**40),
    "Pi": Decimal(2**50),
    "Ei": Decimal(2**60),
}


class SpecInvalid(ValueError):
    """A spec that breaks server-side rules; `errors` names every violation."""

    def __init__(self, errors: list[str]):
        self.errors = errors
        super().__init__("invalid session spec: " + "; ".join(errors))


def _reserved_env_name(name: str) -> bool:
    return name == "POD_NAME" or name.startswith(_RESERVED_ENV_PREFIXES)


def slugify(text: str, max_len: int = SLUG_MAX) -> str:
    """Lowercase `text` to a DNS-1123 label body of at most `max_len`; "" if nothing is usable."""
    body = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return body[:max_len].rstrip("-")


def _random_suffix() -> str:
    return "".join(secrets.choice(string.ascii_lowercase) for _ in range(4))


def generated_slug(name: str, rand: Callable[[], str] | None = None) -> str:
    """`<base>-<4 random letters>` from a display name, always valid and at most SLUG_MAX."""
    room = SLUG_MAX - 5
    base = slugify(name, room) or "session"
    if base == "orchestrator" or base.startswith("orchestrator-"):
        base = slugify(f"p-{base}", room)
    return f"{base}-{(rand or _random_suffix)()}"


def validate_slug(slug: str) -> None:
    if not isinstance(slug, str) or len(slug) > SLUG_MAX or not _LABEL_RE.fullmatch(slug):
        raise ValueError(f"slug {slug!r} must be a DNS-1123 label of at most {SLUG_MAX} characters")
    if slug == "orchestrator" or slug.startswith("orchestrator-"):
        raise ValueError(f"slug {slug!r} is reserved (orchestrator, orchestrator-*)")


def parse_quantity(value: str) -> Decimal:
    """Parse a Kubernetes quantity (e.g. 500m, 20Gi, 1e3) into a Decimal."""
    m = _QUANTITY_RE.fullmatch(value) if isinstance(value, str) else None
    if not m:
        raise ValueError(f"{value!r} is not a Kubernetes quantity")
    number, suffix = m.group(1), m.group(2) or ""
    try:
        if suffix[:1] in ("e", "E") and suffix not in _SUFFIX:
            return Decimal(number + suffix)
        return Decimal(number) * _SUFFIX[suffix]
    except (InvalidOperation, KeyError):
        raise ValueError(f"{value!r} is not a Kubernetes quantity") from None


def _quantity(value: str) -> str:
    if parse_quantity(value) <= 0:
        raise ValueError(f"{value!r} must be a positive quantity")
    return value


Quantity = Annotated[str, Field(min_length=1)]


class Resources(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requests: dict[str, str] = {}
    limits: dict[str, str] = {}

    @field_validator("requests", "limits")
    @classmethod
    def _cpu_memory(cls, v: dict[str, str]) -> dict[str, str]:
        for key, qty in v.items():
            if key not in ("cpu", "memory"):
                raise ValueError(f"only cpu and memory are allowed, got {key!r}")
            _quantity(qty)
        return v


# Mount point of the shared workspace; a session works in WORKDIR_ROOT/<spec.workdir>.
WORKDIR_ROOT = "/workdir"
# Directory under the workdir where init scripts and their log are surfaced to the agent.
INIT_DIR = ".agent-init"
ANY_MCP_SOURCES_MAX = 20
ANY_MCP_SOURCE_MAX_CHARS = 500
_PLUGIN_NAME = re.compile(r"^[a-z][a-z0-9_-]{0,19}$")
_PLUGIN_NAME_MAX = 20


def remote_source_problem(source: str) -> str | None:
    """Why a plugin source is refused, or None: only remote https git sources are accepted."""
    from any_mcp.errors import ConfigError
    from any_mcp.sources import parse_source

    try:
        parsed = parse_source(source)
    except ConfigError as exc:
        return str(exc)
    if parsed.kind != "git" or parsed.url is None or not parsed.url.startswith("https://"):
        return (
            f"plugin source '{source}': only https git sources are accepted "
            "(git::https://<host>/<path> or github.com/<owner>/<repo>, with optional "
            "//<subdir> and ?ref=<ref>)"
        )
    authority = parsed.url[len("https://") :].split("/", 1)[0]
    if "@" in authority:
        redacted = source.replace(authority, "***@" + authority.rsplit("@", 1)[1], 1)
        return f"plugin source '{redacted}': credentials in the URL are not allowed"
    return None


def source_plugin_name(source: str) -> str:
    """The plugin name of a parsed source: last subdir segment, else the repo name without .git.

    Lower-cased, characters outside [a-z0-9_-] replaced by '-', cut to 20. The result is not
    validated here; `validate_spec` reports names that do not fit.
    """
    from any_mcp.sources import parse_source

    parsed = parse_source(source)
    if parsed.subdir:
        base = parsed.subdir.rsplit("/", 1)[-1]
    else:
        base = (parsed.url or "").rstrip("/").rsplit("/", 1)[-1].removesuffix(".git")
    return re.sub(r"[^a-z0-9_-]", "-", base.lower())[:_PLUGIN_NAME_MAX]


INIT_SCRIPTS_MAX = 20
VAULT_REFS_MAX = 100
_VAULT_ENV_RE = re.compile(r"[A-Z_][A-Z0-9_]{0,127}")

CACHE_EXCLUDE_MAX = 50
CACHE_EXCLUDE_ENTRY_MAX = 256
# Always left out of a backup archive, besides the entry's exclude.
CACHE_ALWAYS_EXCLUDE = (INIT_DIR,)
# Left out of the /sessions transcript archive (fnmatch on the path relative to /sessions; `*`
# crosses `/`, so the second entry covers `.credentials.json` at any depth). Claude credential
# files must never reach the object store.
SESSIONS_EXCLUDE = (".credentials.json", "*/.credentials.json")
# S3 and RGW cap one PUT at 5 GiB.
CACHE_MAX_BYTES_LIMIT = 5368709120
INIT_SCRIPT_MAX_CHARS = 16384


def init_scripts_hash(scripts: list[str], rendered: list[str] | None = None) -> str:
    """sha256 hex of the compact JSON list; the identity of an init script set.

    Scripts are templates: when `rendered` differs from them, the hash covers both, so an edit of
    a template and a change of what it renders to (the session env) each move it. Without
    templating the payload is the plain list, as before.
    """
    payload = scripts if rendered is None or rendered == scripts else [scripts, rendered]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class HookEventSpec:
    """One wrapper hook event and what its actions may carry (served by `/meta`)."""

    name: str
    can_veto: bool = False
    supports_matcher: bool = False
    supports_when: bool = False
    supports_interval: bool = False
    interval_required: bool = False


_TICK = {"supports_when": True, "supports_interval": True, "interval_required": True}
# The wrapper's hook events, in its config order. The wrapper is only a dev dependency, so this is
# an equal copy; tests/fixtures/wrapper_hook_events.json snapshots the wrapper's list and a test
# asserts equality.
HOOK_EVENT_SPECS: tuple[HookEventSpec, ...] = (
    HookEventSpec("onCreate", can_veto=True),
    HookEventSpec("onResume", can_veto=True),
    HookEventSpec("onDestroy"),
    HookEventSpec("onTurn", can_veto=True),
    HookEventSpec("onTurnComplete"),
    HookEventSpec("onStop"),
    HookEventSpec("onTick", **_TICK),
    HookEventSpec("onAgentResponse"),
    HookEventSpec("onAgentToolCall", can_veto=True, supports_matcher=True),
    HookEventSpec("onToolResult", supports_matcher=True),
    HookEventSpec("onSubagentStart"),
    HookEventSpec("onSubagentStop"),
    HookEventSpec("onInterrupt"),
    HookEventSpec("onCommand", can_veto=True),
    HookEventSpec("onCommandComplete"),
    HookEventSpec("onError"),
    HookEventSpec("preJoin", can_veto=True),
    HookEventSpec("postJoin"),
    HookEventSpec("preLeave"),
    HookEventSpec("postLeave"),
    HookEventSpec("onStart", can_veto=True),
)
PERMISSION_MODES: tuple[dict[str, str], ...] = (
    {"value": "bypassPermissions", "label": "Allow all"},
    {"value": "auto", "label": "Auto"},
)
HOOK_EVENTS: tuple[str, ...] = tuple(s.name for s in HOOK_EVENT_SPECS)
TOOL_EVENTS: tuple[str, ...] = tuple(s.name for s in HOOK_EVENT_SPECS if s.supports_matcher)
HOOK_ACTIONS_MAX = 20
# Cap on the serialized PUT body `{"overlay": ...}` (compact JSON), so an edge-size overlay fails
# at validation, not with a 413 at session start.
MANAGED_SETTINGS_MAX = 64 * 1024
_MANAGED_ENV_SECRET_RE = re.compile(r"TOKEN|KEY|SECRET|PASSWORD|AUTH|CREDENTIAL", re.IGNORECASE)
HOOK_RUN_MAX_CHARS = 16384
INSTRUCTIONS_MAX = 2000
SYSTEM_APPEND_MAX = 16384
RESERVED_MCP_SERVERS = ("any-mcp", "ccw")
WELL_KNOWN_MARKETPLACES = frozenset({"claude-plugins-official"})
AGENT_COMMANDS = ("compact", "context", "mcp", "reload-plugins", "reload-skills")
_MCP_NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_PLUGIN_RE = re.compile(r"^[^@\s]+@[^@\s]+$")
_INSTRUCTIONS_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")
_HTTP_URL_RE = re.compile(r"^https?://[^/\s]+")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _HookAction(_Strict):
    timeout_seconds: float | None = Field(default=None, gt=0)
    blocking: bool | None = None
    on_error: Literal["allow", "deny"] | None = None
    matcher: str | None = None
    interval_seconds: float | None = Field(default=None, gt=0)
    when: Literal["busy", "always"] | None = None

    @field_validator("matcher")
    @classmethod
    def _compiles(cls, v: str | None) -> str | None:
        if v is not None:
            try:
                re.compile(v)
            except re.error as exc:
                raise ValueError(f"invalid regex: {exc}") from exc
        return v


_LEGACY_ENV = "legacy_env"


def legacy_context(pins: Mapping[str, Any] | None) -> dict[str, Any]:
    """The validation context of a stored session's spec: the env names of its legacy pins.

    Migration 0041 removed the protected variables from session specs and kept their pins (a
    ps-* Secret name, str), which still render into the pod env; a `${NAME}` reference to one
    stays valid. Pass it as `SessionSpec.model_validate(raw, context=...)`.
    """
    return {_LEGACY_ENV: sorted(k for k, v in (pins or {}).items() if isinstance(v, str))}


def transcripts_enabled(spec: SessionSpec) -> bool:
    """True when the session keeps its Claude transcripts in the object store: a read-write
    `backup_restore` volume is mounted at the workdir or below it (the successor of the old
    workspace backup entry that enabled the transcripts target; the startup migration mounts a
    workspace entry exactly there), or the stored spec still carried a workspace entry when it
    was loaded (a session alive across the removal; see `load_stored_spec`)."""
    if spec._legacy_transcripts:
        return True
    workdir = f"{WORKDIR_ROOT}/{spec.workdir}"
    return any(
        a.backup_restore
        and a.mode == "rw"
        and a.mount_path is not None
        and (a.mount_path == workdir or a.mount_path.startswith(workdir + "/"))
        for a in spec.volumes or []
    )


def without_legacy_backup(raw: dict[str, Any]) -> dict[str, Any]:
    """A stored spec without the removed `backup` key (S-77: backup entries became volumes).

    Stored rows written before the removal still carry it; the volume migration moves a preset's
    entries to volumes from the raw JSON, and every other read drops the key so the row loads.
    """
    return {k: v for k, v in raw.items() if k != "backup"} if "backup" in raw else raw


def load_stored_spec(raw: dict[str, Any], pins: Mapping[str, Any] | None) -> SessionSpec:
    """The one loader of a stored session spec: the legacy `backup` key dropped, the legacy pins
    as validation context, and the transcripts flag kept when a workspace entry was dropped (the
    old transcripts target rode on it), so a session alive across the removal keeps saving its
    transcripts."""
    spec = SessionSpec.model_validate(without_legacy_backup(raw), context=legacy_context(pins))
    spec._legacy_transcripts = any(
        isinstance(e, dict) and e.get("root") == "workspace" for e in raw.get("backup") or []
    )
    return spec


class Ref(NamedTuple):
    """A vault reference: the entry id and the entry's env name."""

    vault: uuid.UUID
    env: str


class EnvVar(_Strict):
    """One session env variable, GitLab CI style: `{value, expand}`, or a vault reference.

    A plain variable carries its value; `expand` gates `$` handling of it. A vault reference
    `{vault, env}` names an agents-vault entry and its env; the entry's value is resolved by the
    vault at session create. A reference carries nothing else.
    """

    value: str | None = None
    expand: bool = Field(default=False, strict=True)
    vault: uuid.UUID | None = None
    env: str | None = None

    @property
    def is_ref(self) -> bool:
        return self.vault is not None

    @model_validator(mode="after")
    def _shape(self) -> EnvVar:
        if self.vault is not None or self.env is not None:
            if self.vault is None or self.env is None:
                raise ValueError("a vault reference needs both vault and env")
            if not _VAULT_ENV_RE.fullmatch(self.env):
                raise ValueError("a vault reference env must match [A-Z_][A-Z0-9_]{0,127}")
            if self.value is not None or self.expand:
                raise ValueError("a vault reference carries only vault and env")
        elif self.value is None:
            raise ValueError("a variable needs a value or a vault reference")
        return self

    @model_serializer(mode="wrap")
    def _sparse(self, handler: Any) -> dict[str, Any]:
        if self.is_ref:
            return {"vault": str(self.vault), "env": self.env}
        data = handler(self)
        for key in ("vault", "env"):
            data.pop(key, None)
        return data


_REF_RE = re.compile(r"\$\$|\$\{(?P<name>[A-Za-z_][A-Za-z0-9_]*)(?P<default>:-[^}]*)?\}")


def _refs(value: object) -> set[str]:
    """Variable names a string, or the strings of a mapping, reference as `${NAME}`.

    `$$` is the escape for a literal `$`. A `${NAME:-default}` reference never fails, so it names
    nothing that must exist.
    """
    if isinstance(value, str):
        return {
            m.group("name")
            for m in _REF_RE.finditer(value)
            if m.group("name") and m.group("default") is None
        }
    if isinstance(value, dict):
        return set().union(*(_refs(v) for v in value.values()))
    return set()


class CommandHook(_HookAction):
    type: Literal["command"]
    run: str = Field(min_length=1, max_length=HOOK_RUN_MAX_CHARS)
    env: dict[str, str] | None = None

    @field_validator("env")
    @classmethod
    def _env_keys(cls, v: dict[str, str] | None) -> dict[str, str] | None:
        bad = [key for key in v or {} if not _ENV_KEY_RE.fullmatch(key)]
        if bad:
            raise ValueError("env keys must match [A-Z_][A-Z0-9_]*: " + ", ".join(sorted(bad)))
        return v


class WebhookHook(_HookAction):
    type: Literal["webhook"]
    url: str
    secret: str | None = None
    headers: dict[str, str] | None = None
    retries: int | None = Field(default=None, ge=0)

    @field_validator("url")
    @classmethod
    def _http(cls, v: str) -> str:
        if not _HTTP_URL_RE.match(v):
            raise ValueError("must be an http or https URL")
        return v


HookAction = Annotated[CommandHook | WebhookHook, Field(discriminator="type")]


class McpStdio(_Strict):
    type: Literal["stdio"]
    command: str = Field(min_length=1)
    args: list[str] | None = None
    env: dict[str, str] | None = None


class McpRemote(_Strict):
    type: Literal["http", "sse"]
    url: str
    headers: dict[str, str] | None = None


McpServer = Annotated[McpStdio | McpRemote, Field(discriminator="type")]


class AutoCompact(_Strict):
    idle_seconds: float | None = Field(default=None, ge=0)
    instructions: str | None = None
    min_context_tokens: int | None = Field(default=None, ge=0)

    @field_validator("instructions")
    @classmethod
    def _one_line(cls, v: str | None) -> str | None:
        if v is not None:
            if _INSTRUCTIONS_CONTROL.search(v):
                raise ValueError("must be one line without control characters")
            if len(v) > INSTRUCTIONS_MAX:
                raise ValueError(f"must not exceed {INSTRUCTIONS_MAX} characters")
        return v


class ToolHygiene(_Strict):
    deny_wait: bool | None = None
    read_max_bytes: int | None = Field(default=None, ge=1)


class Permissions(_Strict):
    allow: list[str] | None = None
    deny: list[str] | None = None


class Marketplace(_Strict):
    name: str = Field(min_length=1)
    source: str = Field(min_length=1)


class PluginInstall(_Strict):
    plugin: str
    scope: Literal["user", "project", "local"] | None = None
    required: bool | None = None

    @field_validator("plugin")
    @classmethod
    def _shape(cls, v: str) -> str:
        if not _PLUGIN_RE.match(v):
            raise ValueError("must look like name@marketplace")
        return v


class Plugins(_Strict):
    marketplaces: list[Marketplace] | None = None
    install: list[PluginInstall] | None = None

    @model_validator(mode="after")
    def _marketplaces_known(self) -> Plugins:
        known = {m.name for m in self.marketplaces or []} | WELL_KNOWN_MARKETPLACES
        for i, entry in enumerate(self.install or []):
            market = entry.plugin.rsplit("@", 1)[1]
            if market not in known:
                raise ValueError(
                    f"wrapper.plugins.install.{i}.plugin: marketplace {market!r} is not listed in "
                    "marketplaces or claude-plugins-official"
                )
        return self


class WrapperSettings(_Strict):
    """Typed claude-code-wrapper settings a session may carry (create-time only)."""

    # an error text must not echo the overlay (an env name or value the validator refused)
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    hooks: dict[str, list[HookAction]] | None = None
    auto_compact: AutoCompact | None = None
    tool_hygiene: ToolHygiene | None = None
    system_append: str | None = Field(default=None, max_length=SYSTEM_APPEND_MAX)
    permissions: Permissions | None = None
    mcp_servers: dict[str, McpServer] | None = None
    plugins: Plugins | None = None
    turn_stall_seconds: float | None = Field(default=None, ge=0)
    max_restarts: int | None = Field(default=None, ge=0, le=10)
    restart_continue_prompt: str | None = None
    turn_max_seconds: float | None = Field(default=None, ge=0)
    permission_mode: Literal["bypassPermissions", "auto"] | None = None
    agent_commands: (
        list[Literal["compact", "context", "mcp", "reload-plugins", "reload-skills"]] | None
    ) = None
    managed_settings: dict[str, Any] | None = None

    @field_validator("managed_settings")
    @classmethod
    def _managed_settings(cls, v: dict[str, Any] | None):
        if v is None:
            return v
        size = len(json.dumps({"overlay": v}, separators=(",", ":")))
        if size > MANAGED_SETTINGS_MAX:
            raise ValueError(
                f"wrapper.managed_settings is too large: at most {MANAGED_SETTINGS_MAX} bytes"
            )
        env = v.get("env")
        if isinstance(env, dict) and any(_MANAGED_ENV_SECRET_RE.search(str(n)) for n in env):
            raise ValueError("wrapper.managed_settings.env may not carry credentials")
        return v

    @field_validator("hooks")
    @classmethod
    def _hooks(cls, v: dict[str, list[CommandHook | WebhookHook]] | None):
        errors: list[str] = []
        for event, actions in (v or {}).items():
            if event not in HOOK_EVENTS:
                errors.append(f"wrapper.hooks.{event}: unknown hook event")
                continue
            if len(actions) > HOOK_ACTIONS_MAX:
                errors.append(
                    f"wrapper.hooks.{event}: has {len(actions)} actions, at most {HOOK_ACTIONS_MAX}"
                )
            for i, action in enumerate(actions):
                at = f"wrapper.hooks.{event}.{i}"
                if action.matcher is not None and event not in TOOL_EVENTS:
                    errors.append(f"{at}.matcher: only allowed on {', '.join(TOOL_EVENTS)}")
                for key in ("interval_seconds", "when"):
                    if event != "onTick" and getattr(action, key) is not None:
                        errors.append(f"{at}.{key}: only allowed on onTick")
                if event == "onTick" and action.interval_seconds is None:
                    errors.append(f"{at}.interval_seconds: required on onTick")
        if errors:
            raise ValueError("; ".join(errors))
        return v

    @field_validator("mcp_servers")
    @classmethod
    def _mcp_names(cls, v: dict[str, McpServer] | None):
        return check_mcp_names(v, "wrapper.mcp_servers")


def check_mcp_names(v: dict[str, Any] | None, at: str) -> dict[str, Any] | None:
    """MCP server names: not reserved and `[A-Za-z0-9_-]{1,64}`; ValueError naming `at`."""
    for name in v or {}:
        if name in RESERVED_MCP_SERVERS:
            raise ValueError(f"{at}.{name}: the name is reserved")
        if not _MCP_NAME_RE.fullmatch(name):
            raise ValueError(f"{at}.{name!r}: name must match [A-Za-z0-9_-]{{1,64}}")
    return v


def check_exclude(v: list[str]) -> list[str]:
    """Validate backup exclude entries (count, length, relative with no '..'); ValueError."""
    if len(v) > CACHE_EXCLUDE_MAX:
        raise ValueError(f"at most {CACHE_EXCLUDE_MAX} exclude entries")
    for entry in v:
        if not entry or len(entry) > CACHE_EXCLUDE_ENTRY_MAX:
            raise ValueError(f"exclude entries are 1 to {CACHE_EXCLUDE_ENTRY_MAX} characters")
        if entry.startswith("/") or ".." in entry.split("/"):
            raise ValueError(f"exclude {entry!r} must be relative with no '..' segment")
    return v


VOLUME_PATH_MAX = 200


class VolumeAttachment(_Strict):
    """One shared volume mounted into the session pod. `mount_path` unset means
    `/volumes/<volume name>`, filled at preset save. `backup_restore` opts this attachment into
    the volume's automatic restore and save-on-last-release."""

    volume: uuid.UUID
    mount_path: str | None = None
    mode: Literal["ro", "rw"]
    backup_restore: bool = False


def effective_mount_path(att: VolumeAttachment, volume_name: str) -> str:
    return att.mount_path if att.mount_path is not None else f"/volumes/{volume_name}"


def _mount_path_problem(path: str) -> str | None:
    if not path.startswith("/"):
        return "must be absolute"
    if ".." in path.split("/"):
        return "must not contain '..'"
    if path == "/":
        return "must not be '/'"
    if len(path) > VOLUME_PATH_MAX:
        return f"is longer than {VOLUME_PATH_MAX} characters"
    if path.startswith("//") or posixpath.normpath(path) != path:
        return "must be normalised (no '//', '.', or trailing '/')"
    return None


def _volume_problems(spec: SessionSpec, max_per_preset: int) -> list[str]:
    """Shape rules of `spec.volumes`; existence, scope and default paths are the save's."""
    atts = spec.volumes or []
    errors: list[str] = []
    if len(atts) > max_per_preset:
        errors.append(f"volumes: at most {max_per_preset} entries")
    seen_volumes: set[uuid.UUID] = set()
    seen_paths: set[str] = set()
    for i, att in enumerate(atts):
        if att.volume in seen_volumes:
            errors.append(f"volumes[{i}]: volume {att.volume} is attached more than once")
        seen_volumes.add(att.volume)
        if att.mount_path is None:
            continue
        if (problem := _mount_path_problem(att.mount_path)) is not None:
            errors.append(f"volumes[{i}].mount_path: {problem}")
        elif att.mount_path in seen_paths:
            errors.append(f"volumes[{i}].mount_path: {att.mount_path} is used more than once")
        seen_paths.add(att.mount_path)
    return errors


#: Where a session stands against the account's weekly usage limits (`sessions.usage_state`).
UsageState = Literal["ok", "soft", "hard"]


class UsageQuota(_Strict):
    """Per-preset ceilings, in percent of the account's usage windows, below the default
    (`ORCH_USAGE_QUOTA_DEFAULT`) at which starting or growing a session is refused. A metric
    left unset uses the default. `seven_day_soft_pct` is the weekly soft limit: at or above it no
    session of the preset starts or scales up (409 `usage_soft_quota`); unset means no soft
    limit."""

    five_hour_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_soft_pct: int | None = Field(default=None, ge=1, le=100)

    @model_validator(mode="after")
    def _soft_below_hard(self) -> UsageQuota:
        if (
            self.seven_day_soft_pct is not None
            and self.seven_day_pct is not None
            and self.seven_day_soft_pct >= self.seven_day_pct
        ):
            raise ValueError("seven_day_soft_pct must be lower than seven_day_pct")
        return self


class InactivityLimits(_Strict):
    """Per-preset inactivity limits, in seconds, overriding `ORCH_INACTIVITY_REMINDER_SECONDS` and
    `ORCH_INACTIVITY_CLOSE_SECONDS`: unset uses the setting, 0 turns the limit off."""

    reminder_seconds: int | None = None
    close_seconds: int | None = None

    @field_validator("reminder_seconds", "close_seconds")
    @classmethod
    def _check_limit(cls, v: int | None) -> int | None:
        if v is not None and v != 0 and not INACTIVITY_MIN_SECONDS <= v <= INACTIVITY_MAX_SECONDS:
            raise ValueError(
                f"must be 0 (off) or {INACTIVITY_MIN_SECONDS} to {INACTIVITY_MAX_SECONDS}"
            )
        return v


# Bounds of the runaway-guard limits (0 = off, or the Claude default for the two subagent caps);
# shared by the ORCH_RUNAWAY_* settings and `spec.runaway`. `max_stop_continuations` starts at 5:
# the wrapper (0.19.0) refuses a config whose `guard.max_stop_continuations` is not above
# `pressure.l3_stop_blocks + 1` (3 + 1) while pressure is enabled, which every default-image
# session has, and the pod would never start.
RUNAWAY_BOUNDS: dict[str, tuple[int, int]] = {
    "max_turns_per_task": (10, 100000),
    "max_tokens_per_task": (1000000, 100000000000),
    "max_stop_continuations": (5, 1000),
    "max_agent_spawns": (1, 100000),
    "tool_failure_repeats": (2, 100),
    "max_concurrent_subagents": (1, 100),
    "max_subagent_spawn_depth": (1, 10),
}


def runaway_bound_error(name: str, v: int | None) -> str | None:
    """The error text when `v` is outside the bounds of runaway limit `name`, else None."""
    lo, hi = RUNAWAY_BOUNDS[name]
    if v is not None and v != 0 and not lo <= v <= hi:
        return f"must be 0 (off) or {lo} to {hi}"
    return None


class RunawayLimits(_Strict):
    """Per-preset runaway-guard limits overriding the `ORCH_RUNAWAY_*` settings: unset uses the
    setting, 0 turns the limit off (for the two subagent caps, 0 means the Claude default)."""

    max_turns_per_task: int | None = None
    max_tokens_per_task: int | None = None
    max_stop_continuations: int | None = None
    max_agent_spawns: int | None = None
    tool_failure_repeats: int | None = None
    max_concurrent_subagents: int | None = None
    max_subagent_spawn_depth: int | None = None

    @field_validator(*RUNAWAY_BOUNDS)
    @classmethod
    def _check_limit(cls, v: int | None, info: ValidationInfo) -> int | None:
        msg = runaway_bound_error(info.field_name or "", v)
        if msg:
            raise ValueError(msg)
        return v


class SessionSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Set only by `load_stored_spec`: a legacy workspace backup entry was dropped on load.
    _legacy_transcripts: bool = PrivateAttr(default=False)

    replicas: int = Field(default=1, ge=1, le=16)
    max_replicas: int | None = Field(default=None, ge=1, le=16)
    static: bool = False
    image: str | None = None
    model: str | None = None
    effort: str | None = None
    peers: bool = True
    workdir: str = Field(default="workdir", max_length=63)
    pvc_size: Quantity | None = None
    resources: Resources | None = None
    env: dict[str, EnvVar] = {}
    any_mcp_config: dict[str, Any] | None = None
    max_attempts: int = Field(default=5, ge=1, le=10)
    auto_compact_pct: int | None = Field(default=None, ge=1, le=100)
    discard_hook_url: str | None = None
    init_scripts: list[str] = []
    # Jinja template of the first message of a new session (queued at create as its own
    # message, T-63); sparse: unset is not stored or dumped in a preset.
    start_prompt: str | None = None
    # Jinja template (surface spec_start) of the prompt posted when a taskboard spec is attached
    # to a session of this preset; unset or empty uses the built-in default.
    spec_start_prompt: str | None = None
    any_mcp_sources: list[str] | None = None
    wrapper: WrapperSettings | None = None
    autoclose_after_seconds: int | None = Field(default=None, ge=1, le=2592000)
    # Read only by trigger services (agents-webhook, agents-schedule): send a new event to
    # the session still running for it. The orchestrator never acts on it, so a session a
    # user creates ignores it. Sparse: unset is not stored or dumped in a preset.
    reuse_running_agent: bool | None = Field(default=None, strict=True)
    # Overrides the handoff profile auto-detected from chat traffic (handoff_profile.detect).
    # Sparse: unset is not stored or dumped in a preset.
    handoff_profile: Literal["work", "chat"] | None = None
    # Superleader: the leader may message the leaders of all sessions, and every other
    # session's leader may message it. Sparse: unset is not stored or dumped in a preset.
    session_messaging: bool | None = Field(default=None, strict=True)
    # Where the session asks the user (S-181): "chat" asks as chat text in its bound room and
    # records each question and answer on the task afterwards (the taskboard relay refuses a
    # decision or approval ask without `answered`); "tasks" asks through task decisions.
    # Sparse: unset is not stored or dumped in a preset, and means "tasks".
    questions: Literal["tasks", "chat", "links"] | None = None
    # Full read-write Kubernetes access in every namespace for the agent pods; refused until
    # ORCH_KUBE_CLUSTER_ACCESS_ENABLED is set. Sparse: unset is not stored or dumped in a preset.
    kube_cluster_access: bool | None = Field(default=None, strict=True)
    # Allowlisted namespace -> access tiers for the agent pods; each namespace must be in
    # ORCH_KUBE_NAMESPACE_ACCESS_NAMESPACES and each tier in ORCH_KUBE_NAMESPACE_ACCESS_TIERS.
    # Lists are stored in the canonical KUBE_TIERS order. Sparse: unset is not stored or dumped.
    kube_namespace_access: dict[str, list[KubeTier]] | None = None
    # Usage ceilings that refuse a session start or scale-up (see api/usage_gate.py). Sparse:
    # unset is not stored or dumped in a preset.
    usage_quota: UsageQuota | None = None
    # Inactivity reminder and close limits overriding the ORCH_INACTIVITY_* settings. Sparse:
    # unset is not stored or dumped in a preset.
    inactivity: InactivityLimits | None = None
    #: Runaway-guard limits overriding the ORCH_RUNAWAY_* settings. Sparse like `inactivity`.
    runaway: RunawayLimits | None = None
    # Privileged Docker-in-Docker sidecar (docker build/run, kind); refused until ORCH_DOCKER_IMAGE
    # is set. The three sizes tune the sidecar and need docker: true. Sparse like
    # kube_cluster_access.
    docker: bool | None = Field(default=None, strict=True)
    docker_storage: Quantity | None = None
    docker_cpu: Quantity | None = None
    docker_memory: Quantity | None = None
    # Shared volumes mounted into the pod (S-77); presets only, a session body may not carry them.
    volumes: list[VolumeAttachment] | None = None
    # env names of a stored session's legacy pins (`legacy_context`); never input or output
    _legacy_env: frozenset[str] = PrivateAttr(default_factory=frozenset)

    @model_validator(mode="after")
    def _cap(self) -> SessionSpec:
        if self.max_replicas is None:
            # resolved without marking the field set, so presets stay sparse
            self.__dict__["max_replicas"] = self.replicas
        elif self.replicas > self.max_replicas:
            raise ValueError(f"replicas {self.replicas} exceeds max_replicas {self.max_replicas}")
        if self.static and self.max_replicas != self.replicas:
            raise ValueError("static requires max_replicas to equal replicas")
        return self

    @model_validator(mode="after")
    def _references(self, info: ValidationInfo) -> SessionSpec:
        used: set[str] = set()
        wrapper = self.wrapper
        if wrapper is not None:
            for actions in (wrapper.hooks or {}).values():
                for action in actions:
                    if isinstance(action, WebhookHook):
                        used |= _refs(action.secret) | _refs(action.headers)
            for server in (wrapper.mcp_servers or {}).values():
                used |= _refs(server.env if isinstance(server, McpStdio) else server.headers)
        # names the platform puts in the pod itself are always set, and so are a stored
        # session's legacy pins (`legacy_context`); kept on the instance, so a model that holds
        # this spec (a view) validates it again with the same names
        legacy = (info.context or {}).get(_LEGACY_ENV)
        if legacy is not None:
            self._legacy_env = frozenset(legacy)
        defined = set(self.env) | self._legacy_env
        missing = {n for n in used - defined if not _reserved_env_name(n)}
        if missing:
            raise ValueError(
                "${NAME} references with no env variable of that name: "
                + ", ".join(sorted(missing))
            )
        return self

    @property
    def plain_env(self) -> dict[str, str]:
        """The plain variables and their values."""
        return {k: v.value for k, v in self.env.items() if v.value is not None}

    @property
    def vault_refs(self) -> dict[str, Ref]:
        """The vault references by preset env key, sorted by key."""
        return {
            k: Ref(v.vault, v.env)
            for k, v in sorted(self.env.items())
            if v.vault is not None and v.env is not None
        }

    @property
    def hive(self) -> bool:
        """Every session that may run more than one agent is a hive."""
        return (self.max_replicas or self.replicas) > 1

    @property
    def alone(self) -> bool:
        return not self.hive

    @property
    def scalable(self) -> bool:
        return self.hive and not self.static

    @field_validator("workdir")
    @classmethod
    def _workdir(cls, v: str) -> str:
        if not _LABEL_RE.fullmatch(v):
            raise ValueError("workdir must be a DNS-1123 label")
        return v

    @field_validator("init_scripts")
    @classmethod
    def _init_scripts(cls, v: list[str]) -> list[str]:
        if len(v) > INIT_SCRIPTS_MAX:
            raise ValueError(f"init_scripts has {len(v)} entries, at most {INIT_SCRIPTS_MAX}")
        for i, script in enumerate(v):
            if not script.strip():
                raise ValueError(f"init_scripts[{i}] must not be empty")
            if len(script) > INIT_SCRIPT_MAX_CHARS:
                raise ValueError(
                    f"init_scripts[{i}] has {len(script)} characters, max {INIT_SCRIPT_MAX_CHARS}"
                )
        return v

    @field_validator("any_mcp_sources")
    @classmethod
    def _any_mcp_sources(cls, v: list[str] | None) -> list[str] | None:
        if v is None:
            return v
        if len(v) > ANY_MCP_SOURCES_MAX:
            raise ValueError(f"any_mcp_sources has {len(v)} entries, at most {ANY_MCP_SOURCES_MAX}")
        for i, source in enumerate(v):
            if not source.strip():
                raise ValueError(f"any_mcp_sources[{i}] must not be empty")
            if len(source) > ANY_MCP_SOURCE_MAX_CHARS:
                raise ValueError(
                    f"any_mcp_sources[{i}] has {len(source)} characters, "
                    f"max {ANY_MCP_SOURCE_MAX_CHARS}"
                )
            if (problem := remote_source_problem(source)) is not None:
                raise ValueError(f"any_mcp_sources[{i}]: {problem}")
        return v

    @field_validator("pvc_size", "docker_storage", "docker_cpu", "docker_memory")
    @classmethod
    def _pvc_size(cls, v: str | None) -> str | None:
        if v is not None:
            _quantity(v)
        return v

    @model_validator(mode="after")
    def _docker_sizes_need_docker(self) -> SessionSpec:
        if not self.docker:
            for name in ("docker_storage", "docker_cpu", "docker_memory"):
                if getattr(self, name) is not None:
                    raise ValueError(f"{name} needs docker: true")
        return self

    @field_validator("env", mode="before")
    @classmethod
    def _env_entries(cls, v: Any) -> Any:
        if isinstance(v, dict):
            bad = sorted(str(k) for k, e in v.items() if not isinstance(e, dict | BaseModel))
            if bad:
                raise ValueError(
                    "; ".join(
                        f"env.{k} must be an object {{value, expand}} or {{vault, env}}"
                        for k in bad
                    )
                )
        return v

    @field_validator("env")
    @classmethod
    def _env(cls, v: dict[str, EnvVar]) -> dict[str, EnvVar]:
        bad = []
        for key in v:
            if (
                not _ENV_KEY_RE.fullmatch(key)
                or key == "POD_NAME"
                or key.startswith(_RESERVED_ENV_PREFIXES)
                or key.endswith(_RESERVED_ENV_SUFFIXES)
            ):
                bad.append(key)
        if bad:
            raise ValueError(
                "env keys must match [A-Z_][A-Z0-9_]* and must not be POD_NAME, CCW_*, CLAUDE_*, "
                "ANTHROPIC_*, ORCH_*, *_PROXY or *_BASE_URL: " + ", ".join(sorted(bad))
            )
        refs = sum(1 for e in v.values() if e.is_ref)
        if refs > VAULT_REFS_MAX:
            raise ValueError(f"env has {refs} vault references, at most {VAULT_REFS_MAX}")
        return v

    @field_validator("discard_hook_url")
    @classmethod
    def _hook_url(cls, v: str | None) -> str | None:
        if v is not None:
            parsed = urlparse(v)
            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                raise ValueError("discard_hook_url must be an http or https URL")
        return v

    @field_validator("kube_namespace_access")
    @classmethod
    def _check_kube_namespace_access(
        cls, v: dict[str, list[str]] | None
    ) -> dict[str, list[str]] | None:
        if v is None:
            return v
        if not v:
            raise ValueError("must name at least one namespace")
        for namespace, tiers in v.items():
            if not _NAMESPACE_RE.fullmatch(namespace):
                raise ValueError(f"namespace {namespace!r} is not a valid namespace name")
            if not tiers:
                raise ValueError(f"namespace {namespace!r} needs at least one tier")
            if len(set(tiers)) != len(tiers):
                raise ValueError(f"namespace {namespace!r} lists a tier twice")
        return {ns: sorted(tiers, key=KUBE_TIERS.index) for ns, tiers in v.items()}


def fill_resource_defaults(spec: SessionSpec, settings: Settings) -> SessionSpec:
    """Fill each empty resources key from the settings defaults (`resources_filled`)."""
    filled = resources_filled(spec.resources, settings.default_resources())
    return spec.model_copy(update={"resources": filled})


def resources_filled(
    current: Resources | None, defaults: Mapping[str, Mapping[str, str]]
) -> Resources:
    """`current` with each empty key filled from `defaults`; explicit values win per key.

    A default limit is skipped when below the explicit request of the same resource, and a
    default request is skipped when above the explicit limit.
    """
    current = current or Resources()
    requests, limits = dict(current.requests), dict(current.limits)
    for key in ("cpu", "memory"):
        if key not in limits:
            default = defaults["limits"][key]
            if key not in requests or _not_above(requests[key], default):
                limits[key] = default
        if key not in requests:
            default = defaults["requests"][key]
            if key not in limits or _not_above(default, limits[key]):
                requests[key] = default
    return Resources(requests=requests, limits=limits)


def _not_above(low: str, high: str) -> bool:
    try:
        return parse_quantity(low) <= parse_quantity(high)
    except ValueError:
        return True


def _config_plugin_names(config: dict[str, Any]) -> set[str]:
    plugins = config.get("plugins")
    if not isinstance(plugins, list):
        return set()
    return {e["name"] for e in plugins if isinstance(e, dict) and isinstance(e.get("name"), str)}


def _template_problems(spec: SessionSpec) -> list[str]:  # noqa: C901
    """One message per spec text field whose Jinja template does not validate or render."""
    fields: list[tuple[str, str, rendering.Surface]] = [
        (f"init_scripts[{i}]", script, "init_script") for i, script in enumerate(spec.init_scripts)
    ]
    if spec.start_prompt is not None:
        fields.append(("start_prompt", spec.start_prompt, "web_chat_start"))
    if spec.spec_start_prompt:
        fields.append(("spec_start_prompt", spec.spec_start_prompt, "spec_start"))
    wrapper = spec.wrapper
    if wrapper is not None:
        if wrapper.auto_compact is not None and wrapper.auto_compact.instructions is not None:
            fields.append(
                (
                    "wrapper.auto_compact.instructions",
                    wrapper.auto_compact.instructions,
                    "preset_text",
                )
            )
        if wrapper.system_append is not None:
            fields.append(("wrapper.system_append", wrapper.system_append, "preset_text"))
        if wrapper.restart_continue_prompt is not None:
            fields.append(
                ("wrapper.restart_continue_prompt", wrapper.restart_continue_prompt, "preset_text")
            )
    errors: list[str] = []
    for name, template, surface in fields:
        error, rendered = rendering.problem(template, surface, spec.plain_env)
        if error is None and rendered is not None:
            if name == "wrapper.auto_compact.instructions" and (
                _INSTRUCTIONS_CONTROL.search(rendered) or len(rendered) > INSTRUCTIONS_MAX
            ):
                error = "renders to more than one line, control characters or too many characters"
            elif name == "wrapper.system_append" and len(rendered) > SYSTEM_APPEND_MAX:
                error = f"renders to more than {SYSTEM_APPEND_MAX} characters"
        if error is not None:
            errors.append(f"{name}: {error}")
    return errors


def soft_overtaken(quota: UsageQuota | None, default_pct: int) -> TypeGuard[UsageQuota]:
    """A weekly soft limit with no explicit hard limit at or above the default hard limit: it
    never fires before the hard one."""
    return (
        quota is not None
        and quota.seven_day_soft_pct is not None
        and quota.seven_day_pct is None
        and quota.seven_day_soft_pct >= default_pct
    )


def drop_overtaken_soft(raw: dict, default_pct: int) -> dict:
    """The raw spec without a `usage_quota.seven_day_soft_pct` that the default hard limit has
    overtaken (it never fires before the hard one), the rest of the quota kept; `raw` itself is
    not changed. An invalid quota is left for the validation that follows to report."""
    quota = raw.get("usage_quota")
    if not isinstance(quota, dict):
        return raw
    try:
        overtaken = soft_overtaken(UsageQuota.model_validate(quota), default_pct)
    except ValidationError:
        return raw
    if not overtaken:
        return raw
    return {**raw, "usage_quota": {k: v for k, v in quota.items() if k != "seven_day_soft_pct"}}


def validate_spec(spec: SessionSpec, settings: Settings, stored: SessionSpec | None = None) -> None:  # noqa: C901, PLR0912, PLR0915
    """Validate a spec.

    `stored` stays for the preset PUT: a model, effort or image that has since left the settings
    lists, a seven_day_soft_pct that the lowered default quota has since overtaken, and a
    kube_cluster_access, kube_namespace_access or docker whose setting has
    since been unset, is accepted only when unchanged from the stored preset spec. Scheduling a
    session passes no `stored` and validates fully.
    """
    from any_mcp.config import AnyMcpConfig

    errors: list[str] = []
    if (
        spec.image is not None
        and spec.image not in settings.image_allowlist()
        and (stored is None or spec.image != stored.image)
    ):
        errors.append(f"image {spec.image!r} is not in the allowed agent images")
    quota = spec.usage_quota
    if soft_overtaken(quota, settings.usage_quota_default) and (
        stored is None
        or stored.usage_quota is None
        or stored.usage_quota.seven_day_pct is not None
        or quota.seven_day_soft_pct != stored.usage_quota.seven_day_soft_pct
    ):
        errors.append(
            "usage_quota.seven_day_soft_pct: must be lower than the effective seven_day_pct "
            f"({settings.usage_quota_default})"
        )
    if spec.discard_hook_url is not None:
        parsed = urlparse(spec.discard_hook_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            errors.append("discard_hook_url must be an http or https URL")
    if (
        spec.model is not None
        and spec.model not in settings.models
        and (stored is None or spec.model != stored.model)
    ):
        errors.append(f"model {spec.model!r} is not one of: {', '.join(settings.models)}")
    if (
        spec.effort
        and spec.effort not in settings.efforts
        and (stored is None or spec.effort != stored.effort)
    ):
        errors.append(f"effort {spec.effort!r} is not one of: {', '.join(settings.efforts)}")
    errors.extend(_volume_problems(spec, settings.volume_max_per_preset))
    if (
        spec.kube_cluster_access
        and not settings.kube_cluster_access_available
        and (stored is None or spec.kube_cluster_access != stored.kube_cluster_access)
    ):
        errors.append(
            "Kubernetes cluster access is not configured"
            " (ORCH_KUBE_CLUSTER_ACCESS_ENABLED is unset)"
        )
    if spec.kube_namespace_access and (
        stored is None or spec.kube_namespace_access != stored.kube_namespace_access
    ):
        for namespace, tiers in spec.kube_namespace_access.items():
            if namespace not in settings.kube_namespace_access_namespaces:
                errors.append(
                    f"namespace {namespace!r} is not in the Kubernetes namespace allowlist"
                )
            errors.extend(
                f"tier {tier!r} is not enabled for Kubernetes namespace access"
                for tier in tiers
                if tier not in settings.kube_namespace_access_tiers
            )
    if (
        spec.docker
        and not settings.docker_available
        and (stored is None or spec.docker != stored.docker)
    ):
        errors.append("Docker is not configured (ORCH_DOCKER_IMAGE is unset)")
    for name in ("docker_storage", "docker_cpu", "docker_memory"):
        value = getattr(spec, name)
        cap = getattr(settings, f"max_{name}")
        if value is not None and parse_quantity(value) > parse_quantity(cap):
            errors.append(f"{name} {value} exceeds the maximum {cap}")
    if spec.resources is not None:
        for key in ("cpu", "memory"):
            request = spec.resources.requests.get(key)
            limit = spec.resources.limits.get(key)
            if request is None or limit is None:
                continue
            if parse_quantity(request) > parse_quantity(limit):
                errors.append(f"resources: {key} request {request} exceeds limit {limit}")
    if spec.replicas > settings.max_replicas:
        errors.append(f"replicas {spec.replicas} exceeds the maximum {settings.max_replicas}")
    if spec.max_replicas is not None and spec.max_replicas > settings.max_replicas:
        errors.append(
            f"max_replicas {spec.max_replicas} exceeds the maximum {settings.max_replicas}"
        )
    if spec.pvc_size is not None:
        try:
            too_big = parse_quantity(spec.pvc_size) > parse_quantity(settings.max_pvc_size)
        except ValueError as exc:
            errors.append(f"pvc_size: {exc}")
        else:
            if too_big:
                errors.append(
                    f"pvc_size {spec.pvc_size} exceeds the maximum {settings.max_pvc_size}"
                )
    if (
        spec.autoclose_after_seconds is not None
        and spec.autoclose_after_seconds < settings.autoclose_min_seconds
    ):
        errors.append(
            f"autoclose_after_seconds {spec.autoclose_after_seconds} is below the minimum "
            f"{settings.autoclose_min_seconds}"
        )
    if spec.any_mcp_config is not None:
        try:
            config = AnyMcpConfig.model_validate(spec.any_mcp_config)
        except ValidationError as exc:
            for err in exc.errors():
                loc = ".".join(str(p) for p in err["loc"])
                errors.append(f"any_mcp_config.{loc}: {err['msg']}".replace(".: ", ": "))
        else:
            for entry in config.plugins:
                if RESERVED_PLUGIN in (entry.name, entry.namespace):
                    errors.append(
                        f"any_mcp_config.plugins: {RESERVED_PLUGIN!r} is reserved for the "
                        f"rendered plugin (entry {entry.name!r})"
                    )
            for i, entry in enumerate(config.plugins):
                if entry.source is not None and (problem := remote_source_problem(entry.source)):
                    errors.append(f"any_mcp_config.plugins[{i}].source: {problem}")
    if spec.any_mcp_sources:
        taken = _config_plugin_names(
            spec.any_mcp_config
            if spec.any_mcp_config is not None
            else settings.default_any_mcp_config()
        )
        derived: dict[str, int] = {}
        for i, source in enumerate(spec.any_mcp_sources):
            name = source_plugin_name(source)
            if not _PLUGIN_NAME.match(name):
                reason = f"derived plugin name {name!r} must match {_PLUGIN_NAME.pattern}"
            elif name == RESERVED_PLUGIN:
                reason = f"derived plugin name {name!r} is reserved for the rendered plugin"
            elif name in derived:
                reason = f"derived plugin name {name!r} repeats any_mcp_sources[{derived[name]}]"
            elif name in taken:
                reason = f"derived plugin name {name!r} is already a plugin of the any-mcp config"
            else:
                derived[name] = i
                continue
            errors.append(f"any_mcp_sources[{i}]: {reason}")
    if spec.inactivity is not None:
        own = spec.inactivity
        reminder = (
            settings.inactivity_reminder_seconds
            if own.reminder_seconds is None
            else own.reminder_seconds
        )
        close = (
            settings.inactivity_close_seconds if own.close_seconds is None else own.close_seconds
        )
        if reminder > 0 and close > 0 and reminder >= close:
            errors.append(
                f"inactivity.reminder_seconds {reminder} must be below "
                f"inactivity.close_seconds {close}"
            )
    errors.extend(_template_problems(spec))
    if errors:
        raise SpecInvalid(errors)
