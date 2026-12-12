"""Request and response models for the sessions, agents and meta routes."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StrictBool,
    StringConstraints,
    field_validator,
)

from agents_orchestrator.labels import normalize_labels
from agents_orchestrator.settings import (
    SWEEP_GRACE_SECONDS_MAX,
    SWEEP_INTERVAL_SECONDS_MAX,
    SWEEP_KEEP_NEWEST_MAX,
    SWEEP_RETENTION_DAYS_MAX,
)
from agents_orchestrator.spec import (
    McpServer,
    SessionSpec,
    UsageQuota,
    UsageState,
    _quantity,
    check_mcp_names,
)


class ResourceListOverride(BaseModel):
    """An override's requests or limits: cpu and memory only; any other key (gpu,
    ephemeral-storage, ...) is 422 `override_field_not_allowed`."""

    model_config = ConfigDict(extra="forbid")

    cpu: str | None = None
    memory: str | None = None

    @field_validator("cpu", "memory")
    @classmethod
    def _positive(cls, v: str | None) -> str | None:
        return v if v is None else _quantity(v)


class ResourcesOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requests: ResourceListOverride = ResourceListOverride()
    limits: ResourceListOverride = ResourceListOverride()


MCP_SERVERS_MAX = 8


class ScheduleOverrides(BaseModel):
    """agents-schedule's `SessionOverrides`: the overrides a schedule stores and its `ScheduleIn`
    accepts (any other key is refused there), so `SessionOverrides` without `questions`."""

    model_config = ConfigDict(extra="forbid")

    replicas: int | None = Field(default=None, ge=1)
    max_replicas: int | None = Field(default=None, ge=1)
    start_prompt: str | None = Field(default=None, max_length=16384)
    start_prompt_append: str | None = Field(default=None, max_length=16384)
    model: str | None = Field(default=None, min_length=1, max_length=200)
    effort: str | None = Field(default=None, min_length=1, max_length=50)
    usage_quota: UsageQuota | None = None
    resources: ResourcesOverride | None = None
    # S-366 D3: added to the preset's wrapper.mcp_servers by name (a preset name is replaced).
    # Left out of a dump when null, so a schedule PUT without it suits an agents-schedule that
    # predates the field.
    mcp_servers: dict[str, McpServer] | None = Field(
        default=None, max_length=MCP_SERVERS_MAX, exclude_if=lambda v: v is None
    )

    @field_validator("mcp_servers")
    @classmethod
    def _mcp_names(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        return check_mcp_names(v, "mcp_servers")


class SessionOverrides(ScheduleOverrides):
    """The entrypoint-relevant fields a create may set over the preset's spec (S-128); every other
    field is the preset's fixed core (422 `override_field_not_allowed`). A field left out or null
    inherits. `start_prompt` replaces (empty: no start message), `start_prompt_append` is joined
    after the resulting prompt with a blank line. `usage_quota` replaces the preset's object whole
    (an empty one inherits; a final `seven_day_soft_pct` the default hard limit has overtaken is
    dropped). `resources` sets per key only the cpu and memory entries
    it gives and keeps the rest; a request above a limit it lowers is clamped down to that limit.
    `mcp_servers` adds entries to the preset's wrapper.mcp_servers by name (a name the preset has
    is replaced; reserved names refused, at most 8; `${NAME}` refs resolve against the preset's
    env; only a human sets it: an agent or service level is 403 `override_field_not_allowed`).
    `questions` sets where the session asks the user (S-181, a chat room binding sets "chat")."""

    questions: Literal["tasks", "chat", "links"] | None = None


class OverrideOrigin(BaseModel):
    """One overridden field of a session: the value the override set and where it came from
    (`manual` or `entrypoint:<kind>:<ref>`)."""

    value: Any
    origin: str


class EntrypointRef(BaseModel):
    """The trigger binding a service creates the session for (service port only): its kind, its
    id in that service, its stored overrides and who last wrote them (an agent's write may only
    tighten the limits)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["chat", "webhook", "cron"]
    ref: str = Field(min_length=1, max_length=200)
    overrides: SessionOverrides
    written_by: Literal["user", "agent"]


class OverridesCheck(BaseModel):
    """A binding's overrides to check against a preset before a trigger service stores them."""

    model_config = ConfigDict(extra="forbid")

    overrides: SessionOverrides
    written_by: Literal["user", "agent"]


SPEC_KEY = r"^S-[0-9]{1,12}$"


class AttachSpec(BaseModel):
    """Attach a taskboard spec to a running session (S-251)."""

    model_config = ConfigDict(extra="forbid")

    spec_key: str = Field(pattern=SPEC_KEY)
    trigger: Literal["created", "approved", "unblocked"]


class SpecAttached(BaseModel):
    spec_key: str
    message_id: int


class CreateSession(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str | None = None
    spec: SessionSpec | None = None
    preset_id: uuid.UUID | None = None
    # None: the preset's project, or the default project for a spec-only session
    project: str | None = None
    # manual overrides, preset_id only (422 overrides_need_preset with a spec)
    overrides: SessionOverrides | None = None
    # service port only (422 entrypoint_service_only elsewhere), preset_id only
    entrypoint: EntrypointRef | None = None
    # a taskboard spec to attach (S-251): the session becomes its assignee and the rendered
    # spec_start prompt (`spec_trigger`) follows the start prompt in the first message
    spec_key: str | None = Field(default=None, pattern=SPEC_KEY)
    spec_trigger: Literal["created", "approved", "unblocked"] = "created"


class PresetIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    spec: SessionSpec = SessionSpec()
    superleader_manageable: bool | None = None
    # None keeps the stored labels on PUT and means none on POST
    labels: list[str] | None = None
    # None keeps the stored project on PUT and means the default project on POST
    project: str | None = None

    @field_validator("labels")
    @classmethod
    def _labels(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else normalize_labels(value)


class VaultAttachIn(BaseModel):
    """Attach a vault entry to a preset: `envs` maps entry env to preset env (every env of the
    entry under its own name when omitted); `replace` lets it overwrite an existing preset env."""

    model_config = ConfigDict(extra="forbid")

    envs: dict[str, str] | None = Field(default=None, min_length=1)
    replace: bool = False

    @field_validator("envs")
    @classmethod
    def _distinct(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        if value is not None and len(set(value.values())) != len(value):
            raise ValueError("two entry envs map to the same preset env")
        return value


class PresetPatch(BaseModel):
    """Admin partial edit: `spec` is an RFC 7396 merge patch of the stored spec. A `project`
    other than the stored one moves the preset."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = None
    labels: list[str] | None = None
    project: str | None = None
    spec: dict[str, Any] | None = None
    # Only the user turns it on (a slice 4 proposal); false hands the preset back.
    superleader_manageable: Literal[False] | None = None

    @field_validator("labels")
    @classmethod
    def _labels(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else normalize_labels(value)


class SessionSpecPatch(BaseModel):
    """Agent edit of a live session: `spec` is an RFC 7396 merge patch of the stored spec."""

    model_config = ConfigDict(extra="forbid")

    spec: dict[str, Any]


class SessionProjectIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    project: str


class ProjectGrantIn(BaseModel):
    """A superleader's request to add an extra project to a session or preset (T-120): filed
    as a change proposal the human reviews."""

    model_config = ConfigDict(extra="forbid")

    project: str
    reason: str = Field(min_length=1, max_length=4000)
    client_key: str | None = Field(default=None, max_length=200)


class ManageableRequestIn(BaseModel):
    """A superleader's request to make a preset superleader-manageable (S-66, user answer Q2 B):
    filed as a `preset_manageable` change proposal the human reviews."""

    model_config = ConfigDict(extra="forbid")

    reason: str = Field(min_length=1, max_length=4000)
    client_key: str | None = Field(default=None, max_length=200)


class VolumeProposalIn(BaseModel):
    """A superleader's request to create a volume (S-77 Q10): filed as a `volume_create` change
    proposal; nothing is created until the user approves. `size` defaults to the deploy default."""

    model_config = ConfigDict(extra="forbid")

    name: str
    projects: list[str] = Field(min_length=1)
    size: str | None = None
    description: str = Field(default="", max_length=2000)
    labels: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    reason: str = Field(min_length=1, max_length=4000)
    client_key: str | None = Field(default=None, max_length=200)


class ExtraProjectsIn(BaseModel):
    """The human's direct set of a session's or preset's extra projects (main port, T-120)."""

    model_config = ConfigDict(extra="forbid")

    extra_projects: list[str] = Field(max_length=9)


class SessionLabelsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    labels: list[str]

    @field_validator("labels")
    @classmethod
    def _labels(cls, value: list[str]) -> list[str]:
        return normalize_labels(value)


class AgentTokenIn(BaseModel):
    """An agent token a service was handed by one of its sessions' agents, to be checked."""

    model_config = ConfigDict(extra="forbid")

    token: SecretStr = Field(min_length=1, max_length=512)


class AgentTokenVerified(BaseModel):
    session_id: uuid.UUID


class CopyPreset(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = None
    # None keeps the source's project
    project: str | None = None


class ProjectIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    slug: str
    name: str
    description: str = ""


class ProjectPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = None
    description: str | None = None
    archived: bool | None = None


class ProjectView(BaseModel):
    slug: str
    name: str
    description: str
    archived: bool
    created_at: datetime
    updated_at: datetime
    # None on the service port, which does not read counts
    presets: int | None = None
    sessions: int | None = None


class PresetView(BaseModel):
    id: uuid.UUID
    name: str
    is_default: bool
    superleader_manageable: bool
    labels: list[str]
    project: str
    # the other projects its sessions fully belong to (T-120), copied at session create
    extra_projects: list[str] = []
    # the privileged grants on (preset_policy.privileged), so a client never names the fields
    privileged: list[str]
    # env names to re-attach as vault references (set by migration 0041)
    vault_reattach: list[str]
    spec: dict[str, Any]
    created_at: datetime
    updated_at: datetime


class VaultAttachView(PresetView):
    """The preset view an admin vault attach answers. `attachment_privileged` marks a preset
    whose session can read every Secret in the namespace (`privileged` is not empty); marked,
    never blocked."""

    attachment_privileged: bool


class ProposalIn(BaseModel):
    """A change proposal (plan 3.4): an RFC 7396 merge `patch` of the target's spec, which
    may carry vault references (never a value)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["preset", "schedule", "session"]
    target: str  # preset id or name, schedule id, session slug
    patch: dict[str, Any]
    reason: str = Field(min_length=1, max_length=4000)
    client_key: str | None = Field(default=None, max_length=200)


class ScheduleIn(BaseModel):
    """agents-schedule's `ScheduleIn` (trigger-chain release): the full body of its
    `PUT /schedules/{id}`, which a schedule proposal is merged into, validated as and applied
    with. `then_schedule_ids` are the schedules chained after a handled run (fan-out, max 10)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    cron: str
    timezone: str | None = None  # None: the schedule service's default timezone
    preset_id: uuid.UUID
    prompt: str = Field(min_length=1, max_length=16384)
    enabled: bool = True
    then_schedule_ids: list[uuid.UUID] = Field(default_factory=list, max_length=10)
    session_overrides: ScheduleOverrides | None = None


class ProposalRevise(BaseModel):
    """A new revision: a full proposal against the target as it is now, not a delta."""

    model_config = ConfigDict(extra="forbid")

    patch: dict[str, Any]
    reason: str | None = Field(default=None, min_length=1, max_length=4000)


class ReviewItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    path: str
    decision: Literal["approve", "rework", "deny"]
    note: str | None = Field(default=None, max_length=4000)


class ReviewIn(BaseModel):
    """A human review of the proposal's current revision: one decision per item (plan 3.4)."""

    model_config = ConfigDict(extra="forbid")

    revision: int
    items: list[ReviewItemIn]


class ProposalItemView(BaseModel):
    path: str
    before: Any
    after: Any
    security: bool
    grant: bool
    decision: Literal["pending", "approved", "rework", "denied"]
    note: str | None


class ProposalRevisionView(BaseModel):
    revision: int
    reason: str
    created_at: datetime
    reviewed_at: datetime | None
    outcome: str | None
    items: list[ProposalItemView]


ProposalKind = Literal[
    "preset",
    "schedule",
    "session",
    "session_projects",
    "preset_projects",
    "preset_manageable",
    "volume_create",
]


class ProposalView(BaseModel):
    id: int
    # session_projects / preset_projects: a project grant (T-120), items `projects.<slug>`
    kind: ProposalKind
    target_id: str
    target_name: str
    proposer_slug: str
    proposer_superleader: bool
    proposer_project: str | None  # the proposer session's home project at filing (S-302)
    status: Literal[
        "open", "rework", "stale", "applied", "denied", "withdrawn", "expired", "target_gone"
    ]
    revision: int
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    closed_at: datetime | None
    stale: bool  # the live target differs from the current revision's base (read-only check)
    # S-302: a regular leader reading a proposal on a preset outside its projects gets no stored
    # value: every `before` is null and `after` carries only what the revision changes
    values_withheld: bool = False
    revisions: list[ProposalRevisionView]


class BootstrapFailure(BaseModel):
    """Why one agent's wrapper session failed to start: the step, a one-line message and the
    redacted log tail (cut like check logs). `step` is "create" when the create itself failed."""

    pod: str
    step: str
    message: str
    log_tail: str | None = None


class SessionSummary(BaseModel):
    state: Literal["working", "waiting", "booting", "error", "deleting"]
    # booting: no pod ready yet; ready: a pod is ready and no agent failed to start; a recorded
    # start failure of any live agent makes it bootstrap_failed until that agent has a session
    start_state: Literal["booting", "ready", "bootstrap_failed"]
    bootstrap_failures: list[BootstrapFailure]
    ready: int
    # live agents that are ready, not dead and hold a wrapper session: the agents the dispatcher
    # can hand a message to now (`ready` counts pods whose readiness probe passes)
    ready_with_session: int
    replicas: int
    context_pct_max: float | None
    auto_compact_pct: int
    queued: int
    failed: int
    oldest_queued_at: datetime | None  # created_at of the oldest queued message
    # agents waiting on a person (agent.attention set) and agents with a failed bootstrap step;
    # `state` "waiting" above still means all agents idle and is not related to these
    attention_agents: int
    bootstrap_failed_agents: int
    # agents whose wrapper reported the requested permission mode (auto) unavailable
    permission_unavailable_agents: int
    # live agents whose claude shows a re-login screen
    auth_failed_agents: int = 0


class BackupRun(BaseModel):
    """A finished transcripts save: when it finished and the archive size."""

    finished_at: datetime
    bytes: int


class SessionBackup(BaseModel):
    """What a discard would save now; each flag is true only when that save would really run.

    `workdir` is true when a read-write backup_restore volume is mounted at the workdir or below it.
    `reason` is null when the transcripts save runs, else `no_session_cache` (no backup_restore
    volume), `cache_not_configured` (no S3 cache configured) or the save's skip reason.
    """

    workdir: bool
    transcripts: bool
    reason: str | None
    last_transcripts_backup: BackupRun | None


CloseKind = Literal["self", "inactivity", "autoclose", "usage"]
# why the runaway guard parked a session (T-224)
ParkedReason = Literal["turns", "tokens", "stop_loop"]


class VaultPinView(BaseModel):
    """What a session was pinned to for one vault env variable; never a value."""

    entry: uuid.UUID | None
    entry_env: str | None
    version: int | None
    protected: bool


class SessionView(BaseModel):
    id: uuid.UUID
    slug: str
    spec: SessionSpec
    # the session's vault pins by env name (empty without vault refs)
    vault: dict[str, VaultPinView] = {}
    desired: Literal["active", "deleting"]
    status: dict[str, Any]
    generation: int
    observed_generation: int
    created_at: datetime
    preset_id: uuid.UUID | None
    preset_name: str | None
    summary: SessionSummary
    hive: bool
    max_replicas: int
    static: bool
    leader_agent_id: uuid.UUID | None
    leader_epoch: int | None
    leader_since: datetime | None
    leader_reason: str | None
    closes_at: datetime | None
    init_edited_since_run: bool
    backup: SessionBackup
    close_requested_at: datetime | None = None
    close_reason: str | None = None
    # who asked for the pending close: the agent (`self`) or the inactivity limit
    close_kind: CloseKind | None = None
    # an inactivity close is forced at this time even mid-turn
    close_deadline_at: datetime | None = None
    inactivity_reminded_at: datetime | None = None
    # the quiet clock: the last user-visible update of the session
    last_update_at: datetime | None = None
    # when the user last messaged this session (any chat path); null = never
    last_user_message_at: datetime | None = None
    # when the reminder is due; null when it is off, for a superleader or with a close pending
    reminder_at: datetime | None = None
    # when the inactivity limit requests the close; null when it is off or for a superleader
    inactivity_closes_at: datetime | None = None
    created_by_service: str | None = None
    created_by_session: uuid.UUID | None = None
    labels: list[str] = []
    # the project the session belongs to; moved by PATCH /sessions/{id}/project
    project: str
    # the other projects it fully belongs to (T-120); set by PUT /sessions/{id}/extra-projects
    # or a reviewed grant proposal
    extra_projects: list[str] = []
    # the runaway guard's park (T-224): set while the session's queue is held; null otherwise.
    # `parked_detail` is {agent_id, pod, value, limit, window_at}
    parked_at: datetime | None = None
    parked_reason: ParkedReason | None = None
    parked_detail: dict[str, Any] | None = None
    # where the session stands against the weekly usage limits (soft or hard: no starts)
    usage_state: UsageState = "ok"
    # the create-time origin of each field a create overrode over the preset; null = none. A live
    # spec edit does not change it
    overrides: dict[str, OverrideOrigin] | None = None


class InitScriptsIn(BaseModel):
    scripts: list[str]


class PermissionModeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    permission_mode: Literal["bypassPermissions", "auto"]


class PermissionModeView(BaseModel):
    session_id: uuid.UUID
    permission_mode: Literal["bypassPermissions", "auto"]
    preset_id: uuid.UUID | None = None
    preset_name: str | None = None
    preset_updated: bool = False


class InitStatus(BaseModel):
    state: Literal["skipped", "running", "succeeded", "failed"]
    scripts_hash: str
    started_at: datetime | None = None
    finished_at: datetime | None = None
    exit_code: int | None = None
    log_tail: str | None = None
    reason: str | None = None


class InitScriptsView(BaseModel):
    session_id: uuid.UUID
    scripts: list[str]
    preset_id: uuid.UUID | None
    preset_name: str | None
    status: InitStatus | None
    edited_since_run: bool
    script_path: str
    log_path: str
    preset_updated: bool


class AgentContext(BaseModel):
    used_tokens: int | None
    window_tokens: int | None
    used_percentage: float | None


class AgentAttention(BaseModel):
    """The agent's claude is waiting on a person; `state` is unchanged by it."""

    reason: str  # permission | dialog | question
    since: datetime | None


class DialogPermissionView(BaseModel):
    """A held PermissionRequest of the agent's claude (wrapper 0.11.0)."""

    request_id: str
    tool_name: str
    tool_input: str
    truncated: bool
    suggestions: list[Any] = Field(default_factory=list)
    agent_id: str | None = None
    since: str
    expires_at: str


class DialogView(BaseModel):
    """What the agent's claude waits on: the wrapper's dialog state plus the agent identity."""

    kind: Literal["permission", "dialog", "usage_wait", "none"]
    since: str | None = None
    permission: DialogPermissionView | None = None
    tail: str | None = None
    agent_id: uuid.UUID
    session_id: uuid.UUID


class DialogAnswer(BaseModel):
    """A person's answer to the open dialog; forwarded to the wrapper unchanged."""

    model_config = ConfigDict(extra="forbid")

    action: Literal["allow", "deny", "dismiss"]
    request_id: str | None = Field(None, pattern=r"^perm_[0-9a-f]{12}$")
    expect_since: str | None = None
    message: str | None = Field(None, max_length=2000)


class DialogAnswerResult(BaseModel):
    status: Literal["answered", "dismissed", "still_open"]
    request_id: str | None = None
    behavior: str | None = None
    escape_sent: bool | None = None
    agent_id: uuid.UUID


class AgentBootstrapStep(BaseModel):
    """A wrapper bootstrap step. `message` is set on failure only: redacted by the wrapper and
    truncated here."""

    step: str
    status: str  # running | succeeded | failed
    message: str | None
    started_at: datetime | None
    finished_at: datetime | None
    # redacted tail of the failing step's log; set on a start failure the orchestrator recorded
    log_tail: str | None = None


class AgentView(BaseModel):
    id: uuid.UUID
    ordinal: int
    pod_name: str
    ready: bool
    state: str
    free_since: datetime | None
    current_turn_id: str | None
    context: AgentContext | None
    context_pct: float | None
    leader: bool
    peers: int
    gone: bool
    attention: AgentAttention | None  # null unless the agent waits on a person
    bootstrap: AgentBootstrapStep | None  # the latest bootstrap step
    bootstrap_failure: AgentBootstrapStep | None  # a failed bootstrap step, else null
    # "unavailable" when the wrapper could not use the requested permission mode, else null
    permission_mode_state: Literal["unavailable"] | None = None
    permission_mode_reason: str | None = None
    # "failed" while claude shows a re-login screen (wrapper auth_failed), else null
    auth_state: Literal["failed"] | None = None
    auth_reason: str | None = None


class MetaResources(BaseModel):
    requests: dict[str, str]
    limits: dict[str, str]


class MetaDefaults(BaseModel):
    model: str
    effort: str
    workdir: str
    resources: MetaResources
    any_mcp_config: dict[str, Any]
    discard_hook: Literal["none", "command", "url"]
    replicas: int
    auto_compact_pct: int
    pvc_size: str
    storage_class: str
    max_attempts: int


class MetaCaps(BaseModel):
    max_replicas: int
    max_pvc_size: str
    max_sessions: int
    volume_storage_class: str
    volume_max_size: str
    volume_default_size: str
    volume_max_per_preset: int


class MetaCache(BaseModel):
    available: bool
    max_bytes: int


class MetaKubeClusterAccess(BaseModel):
    available: bool


class MetaKubeNamespaceAccess(BaseModel):
    available: bool
    namespaces: list[str]
    tiers: list[str]


class MetaDocker(BaseModel):
    available: bool
    storage: str
    max_storage: str
    max_cpu: str
    max_memory: str


class MetaHookEvent(BaseModel):
    name: str
    can_veto: bool
    supports_matcher: bool
    supports_when: bool
    supports_interval: bool
    interval_required: bool


class MetaPermissionMode(BaseModel):
    value: Literal["bypassPermissions", "auto"]
    label: str


class MetaUsage(BaseModel):
    configured: bool
    quota_default_pct: int


class UsageWindowView(BaseModel):
    utilization_pct: float
    resets_at: datetime
    stale: bool
    observed_at: datetime | None
    source: str | None


class UsageSessionView(BaseModel):
    """One session's effective usage limits and state (`seven_day_pct` falls back to the deploy
    default quota)."""

    id: uuid.UUID
    slug: str
    preset: str | None
    seven_day_soft_pct: int | None
    seven_day_hard_pct: int
    usage_state: UsageState


class UsageView(BaseModel):
    """The account's usage windows as the usage gate reads them (read-only)."""

    configured: bool
    available: bool
    source: str
    updated_at: datetime | None
    five_hour: UsageWindowView | None
    seven_day: UsageWindowView | None
    sessions: list[UsageSessionView] = []


class SessionTokens(BaseModel):
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int
    cache_read_input_tokens: int


class SessionAgentUsage(SessionTokens):
    pod: str
    agent_id: str | None
    agent_type: str
    model: str
    messages: int
    first_at: datetime
    last_at: datetime


class SessionAgentSummary(SessionTokens):
    pod: str
    agent_id: str | None
    agent_type: str
    models: list[str]
    turns: int
    minutes: float
    messages: int


class SessionTurnUsage(SessionTokens):
    turn_id: str | None


class SessionTotalUsage(SessionTokens):
    turns: int
    minutes: float
    messages: int


class SessionUsageView(BaseModel):
    """Token usage of one session rolled up from its usage events: per (pod, subagent, model),
    per (pod, subagent) over its models, per turn (attributed by the pod's turn time window,
    null before the first turn) and the total. `pod` is the agent pod id; `agent_id` the
    subagent id, null for the main agent. Counts only."""

    agents: list[SessionAgentUsage]
    agent_summaries: list[SessionAgentSummary]
    turns: list[SessionTurnUsage]
    total: SessionTotalUsage


class MetaCredential(BaseModel):
    expires_at: datetime | None
    phase: Literal["unknown", "ok", "warn", "refuse", "expired"]
    warn_days: int
    refuse_hours: int


class MetaInactivity(BaseModel):
    reminder_seconds: int
    close_seconds: int
    handoff_seconds: int


class Meta(BaseModel):
    defaults: MetaDefaults
    agent_image: str
    agent_images: list[str]
    models: list[str]
    efforts: list[str]
    caps: MetaCaps
    discard_hook: Literal["none", "command", "url"]
    cache: MetaCache
    kube_cluster_access: MetaKubeClusterAccess
    kube_namespace_access: MetaKubeNamespaceAccess
    docker: MetaDocker
    hook_events: list[MetaHookEvent]
    permission_modes: list[MetaPermissionMode]
    usage: MetaUsage
    inactivity: MetaInactivity
    mindmap: bool
    credential: MetaCredential


Lane = Literal["idle", "regular", "interrupt"]
MessageStatus = Literal["queued", "dispatching", "verifying", "sent", "failed", "cancelled"]
# an orchestrator-written message; null for every other message
Notice = Literal[
    "inactivity_reminder",
    "inactivity_close",
    "handover",
    "proposal",
    "project_grant",
    "handoff_notice",
    "handoff_request",
    "handoff_return",
    "autoclose",
    "runaway_parked",
    "handoff_nudge",
    "handoff_escalation",
    "usage_soft",
    "usage_hard",
    "usage_lifted",
    "session_closed",
    "hook",
]


class MessageAttachment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    mime: str
    data_b64: str


class MessageAttachmentView(BaseModel):
    name: str
    mime: str
    size: int
    path: str


class PostMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: str = Field(min_length=1)
    target_agent_id: uuid.UUID | None = None
    lane: Lane = "regular"
    attachments: list[MessageAttachment] = []
    from_user: StrictBool | None = Field(
        default=None,
        description=(
            "True when a human wrote this message. Omitted: true on the main (web) port, "
            "false on the service port."
        ),
    )


class MessageAccepted(BaseModel):
    message_id: int
    status: Literal["queued"] = "queued"


class TurnView(BaseModel):
    status: str | None
    started_at: datetime
    completed_at: datetime | None
    final_text: str | None
    usage: dict[str, Any] | None = None


class MessageView(BaseModel):
    id: int
    session_id: uuid.UUID
    text: str
    status: MessageStatus
    lane: Lane
    target_agent_id: uuid.UUID | None
    agent_id: uuid.UUID | None
    turn_id: str | None
    attempts: int
    max_attempts: int
    next_attempt_at: datetime | None
    error: str | None
    created_at: datetime
    dispatched_at: datetime | None
    turn: TurnView | None
    notice: Notice | None = None
    attachments: list[MessageAttachmentView]


class CommandAccepted(BaseModel):
    command_id: int


class SessionRestartAccepted(BaseModel):
    command_ids: list[int]


class CommandView(BaseModel):
    id: int
    agent_id: uuid.UUID
    kind: str
    status: str
    result: Any | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class PostCheck(BaseModel):
    model_config = ConfigDict(extra="forbid")

    command: str = Field(min_length=1)


class CheckAccepted(BaseModel):
    check_id: int


class CheckView(BaseModel):
    id: int
    session_id: uuid.UUID
    command: str
    status: str
    exit_code: int | None
    log_tail: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class FileEntry(BaseModel):
    name: str
    type: Literal["dir", "file", "symlink", "other"]
    size: int | None
    mtime: str
    # a symlink's followed target inside the workdir; null otherwise (and for links leaving it)
    target_type: Literal["dir", "file", "other"] | None


class FileListing(BaseModel):
    session_id: uuid.UUID
    agent_id: uuid.UUID
    root: str
    path: str
    entries: list[FileEntry]
    next_offset: int | None


class FileContent(BaseModel):
    session_id: uuid.UUID
    agent_id: uuid.UUID
    path: str
    size: int
    mtime: str
    mime: str | None
    kind: Literal["text", "binary", "too_large"]
    content: str | None


class FileStamp(BaseModel):
    """The `mtime` and `size` of a file as the content route (or the last save) reported them."""

    model_config = ConfigDict(extra="forbid")

    mtime: str
    size: int = Field(ge=0)


# The wrapper refuses content over 1 MiB of UTF-8 (`limits.file_preview_max_bytes`, 413
# `too_large`). A JSON body spends at most 6 bytes per content byte (every byte written as a
# `\u00XX` escape) plus the key framing and the `expected` stamp, so a body over this size
# cannot hold an acceptable content and the orchestrator refuses it before parsing it.
WRITE_CONTENT_MAX_BYTES = 1024 * 1024
WRITE_BODY_MAX_BYTES = 6 * WRITE_CONTENT_MAX_BYTES + 16 * 1024


class WriteFile(BaseModel):
    """Body of a file save: both keys required; `expected: null` overwrites unconditionally.

    A body over 6 MiB + 16 KiB (1 MiB of content, every byte escaped) is 413 `too_large`
    before it is read in full."""

    model_config = ConfigDict(extra="forbid")

    content: str
    expected: FileStamp | None

    @field_validator("content")
    @classmethod
    def _utf8(cls, value: str) -> str:
        value.encode("utf-8")  # a lone surrogate is not text a file can hold (the wrapper's rule)
        return value


class FileWritten(BaseModel):
    session_id: uuid.UUID
    agent_id: uuid.UUID
    path: str
    size: int
    mtime: str


class CreateTerminal(BaseModel):
    """Both sizes are optional; the wrapper validates the 1..1000 range (`invalid_size`)."""

    model_config = ConfigDict(extra="forbid")

    rows: int | None = None
    cols: int | None = None


class TerminalView(BaseModel):
    agent_id: uuid.UUID
    session_id: uuid.UUID
    pod_name: str
    terminal_id: str
    created_at: datetime
    alive: bool
    exit_code: int | None
    attached: bool
    rows: int
    cols: int


class TerminalList(BaseModel):
    terminals: list[TerminalView]
    unavailable_agents: list[uuid.UUID]


class HandoverIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    to: str | None = None
    #: The reason of a hive leader's handover.
    reason: str = Field(min_length=1, max_length=2000)
    #: The leader's epoch; required of a hive leader's handover.
    epoch: int | None = None
    #: Ids of incoming session messages the leader answered or that need no answer.
    handled: list[int] = Field(default_factory=list, max_length=50)


HANDOFF_ITEM_MAX_CHARS = 2000
HANDOFF_LIST_MAX = 50
HandoffItems = Annotated[
    list[Annotated[str, StringConstraints(max_length=HANDOFF_ITEM_MAX_CHARS)]],
    Field(max_length=HANDOFF_LIST_MAX),
]


class Abandon(BaseModel):
    """An in-flight item the agent deliberately drops, with the reason (reported to the
    successor and in the escalation log)."""

    model_config = ConfigDict(extra="forbid")

    item: str = Field(min_length=1, max_length=HANDOFF_ITEM_MAX_CHARS)
    why: str = Field(min_length=10, max_length=HANDOFF_ITEM_MAX_CHARS)


class HandoffSubmitIn(BaseModel):
    """The handoff an agent submits once its work is safe to hand over (spec 5.3)."""

    model_config = ConfigDict(extra="forbid")

    doing: str = Field(default="", max_length=4000)
    done: HandoffItems = Field(default_factory=list)
    in_flight: HandoffItems = Field(default_factory=list)
    #: In order: the first entry is what the successor does first.
    next: HandoffItems = Field(default_factory=list)
    open_requests: HandoffItems = Field(default_factory=list)
    results: HandoffItems = Field(default_factory=list)
    gotchas: HandoffItems = Field(default_factory=list)
    abandon: list[Abandon] = Field(default_factory=list, max_length=HANDOFF_LIST_MAX)
    #: Ids of incoming session messages the agent answered or that need no answer.
    handled: list[int] = Field(default_factory=list, max_length=50)
    #: Hive: the preferred successor (pod name).
    to: str | None = None
    #: Hive leader: the leader epoch (required).
    epoch: int | None = None


class HandoffAccepted(BaseModel):
    handoff_id: int
    phase: Literal["submitted"] = "submitted"
    applies: str = (
        "once you are idle: leadership moves, or when no peer can take over your context is "
        "cleared and the handoff comes back to you"
    )
    handled: list[int] = []


class MakeLeaderIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent_id: uuid.UUID


class ScaleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    replicas: int


class WriteAck(BaseModel):
    """The short answer an agent-port write gets instead of the full view (decision 926): the
    target's id (a session by slug, a project by slug, a preset and a proposal by id), its new
    version when it has one (proposal revision, session generation, relayed version) and its
    status when it has one. The id keeps its JSON type (a proposal or relayed numeric id is a
    number). The web routes keep the full views."""

    id: str | int
    version: int | None = None
    status: str | None = None


class ScaleResult(BaseModel):
    session_id: uuid.UUID
    replicas: int
    previous_replicas: int
    max_replicas: int


class LeadershipRequested(BaseModel):
    request_id: int
    status: Literal["pending"] = "pending"
    applies: str = "when your turn has ended and your background agents have reported"
    handled: list[int] = []


class WithdrawIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: int | None = None


class Withdrawn(BaseModel):
    withdrawn: list[int]


class BackupCurrentView(BaseModel):
    id: uuid.UUID
    size: int
    saved_at: datetime
    session_slug: str | None
    origin: str


class BackupNameView(BaseModel):
    name: str
    current: BackupCurrentView | None
    version_count: int
    referenced_by: list[str]
    protected: bool


class BackupNamePage(BaseModel):
    items: list[BackupNameView]
    next_cursor: str | None


class BackupVersionView(BaseModel):
    id: uuid.UUID
    name: str
    size: int
    digest: str
    saved_at: datetime
    origin: str
    state: str
    current: bool
    session_slug: str | None
    created_by: str
    referenced_by: list[str]
    protected: bool


class BackupVersionPage(BaseModel):
    items: list[BackupVersionView]
    next_cursor: str | None


class BackupManifestView(BaseModel):
    name: str
    version: uuid.UUID
    #: Path, sha256, size and mode per file; None when the tree was too large to list.
    files: list[dict[str, Any]] | None


class BackupCopyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    source_version: uuid.UUID | None = None
    target: str


class CleanupItem(BaseModel):
    key: str
    size: int
    reason: str
    name: str | None = None
    version: uuid.UUID | None = None


class CleanupPreview(BaseModel):
    would_delete: list[CleanupItem]
    count: int
    total_bytes: int
    retention_days: int
    keep_newest: int
    grace_seconds: int
    sweep_enabled: bool
    sweep_dry_run: bool
    last_sweep: dict[str, Any] | None


class SweepPolicyIn(BaseModel):
    """The whole sweep policy; every field is required (a PUT replaces the saved policy)."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool
    dry_run: bool
    retention_days: int = Field(ge=1, le=SWEEP_RETENTION_DAYS_MAX)
    keep_newest: int = Field(ge=1, le=SWEEP_KEEP_NEWEST_MAX)
    interval_seconds: int = Field(ge=60, le=SWEEP_INTERVAL_SECONDS_MAX)
    grace_seconds: int = Field(ge=0, le=SWEEP_GRACE_SECONDS_MAX)


class SweepPolicyView(BaseModel):
    enabled: bool
    dry_run: bool
    retention_days: int
    keep_newest: int
    interval_seconds: int
    grace_seconds: int


class CleanupSettingsView(BaseModel):
    policy: SweepPolicyView
    defaults: SweepPolicyView
    source: Literal["database", "environment"]
    updated_at: datetime | None
    run_requested_at: datetime | None
    run_pending: bool
    last_sweep: dict[str, Any] | None


class VolumeCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    projects: list[str] = Field(min_length=1)
    size: str | None = None
    description: str = ""
    labels: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)


class VolumePatchIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    size: str | None = None
    description: str | None = None
    labels: list[str] | None = None
    projects: list[str] | None = Field(default=None, min_length=1)
    exclude: list[str] | None = None


class VolumeRestoreIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: uuid.UUID


class VolumeView(BaseModel):
    id: uuid.UUID
    name: str
    projects: list[str]
    description: str
    labels: list[str]
    exclude: list[str]
    size: str
    storage_class: str
    state: str
    state_reason: str | None
    attachments: int
    mounted: int
    current_version: uuid.UUID | None
    content_version: uuid.UUID | None
    last_save_at: datetime | None
    last_save_result: Literal["ok", "failed"] | None
    last_save_reason: str | None
    created_at: datetime


class VolumeAttachmentView(BaseModel):
    preset_id: uuid.UUID
    preset_name: str
    mode: str
    mount_path: str
    backup_restore: bool


class VolumeClaimView(BaseModel):
    session_slug: str | None
    mode: str


class VolumeVersionView(BaseModel):
    id: uuid.UUID
    created_at: datetime
    origin: str
    live: bool


class VolumeDetail(VolumeView):
    presets: list[VolumeAttachmentView]
    claims: list[VolumeClaimView]
    versions: list[VolumeVersionView]


class AdminVolumeView(BaseModel):
    """What a superleader sees of a volume: names, ids, sizes, states
    and counts, never description, labels, exclusions or backup manifests."""

    id: uuid.UUID
    name: str
    projects: list[str]
    size: str
    storage_class: str
    state: str
    attachments: int
    mounted: int
    current_version: uuid.UUID | None
    content_version: uuid.UUID | None
    last_save_at: datetime | None


class AdminVolumeDetail(AdminVolumeView):
    presets: list[VolumeAttachmentView]


class VolumeAttachIn(BaseModel):
    """A superleader's attach of a volume to a manageable preset (the preset's volume entry)."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["ro", "rw"]
    mount_path: str | None = Field(default=None, max_length=200)
    backup_restore: bool = False


class VolumeAttachResult(BaseModel):
    """`preset` when the attach was applied (200); `proposal` when it is a security attach that
    the user must approve (202), the preset unchanged."""

    preset: PresetView | None = None
    proposal: ProposalView | None = None


class AgentVolumeView(BaseModel):
    """One volume the calling session mounts, joined with the volume's state."""

    name: str
    id: uuid.UUID
    mount_path: str
    mode: str
    backup_restore: bool
    state: str
    current_version: uuid.UUID | None
    last_save_at: datetime | None


class VolumeEventView(BaseModel):
    id: int
    at: datetime
    actor_kind: str
    actor: str
    kind: str
    detail: dict[str, Any]


class VolumeEventPage(BaseModel):
    items: list[VolumeEventView]
    next_cursor: str | None
