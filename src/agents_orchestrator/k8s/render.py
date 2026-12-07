"""Render a session spec into the Kubernetes objects of design D6 (pure, stable order)."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import re
from collections.abc import Sequence
from typing import Any

import yaml

from agents_orchestrator import handoff_texts, rendering, runaway
from agents_orchestrator.db.sessions import Session
from agents_orchestrator.db.volumes import Volume
from agents_orchestrator.k8s.labels import (
    VOLUME_FINALIZER,
    VOLUME_PROJECTS_ANNOTATION,
    cluster_binding_name,
    kube_labels,
    kube_service_account,
    namespace_binding_name,
    object_names,
    prefix,
    selector,
    session_labels,
    volume_labels,
    volume_pod_label,
    workspace_pvc,
)
from agents_orchestrator.k8s.on_start import (
    READ_ONLY_TOOLS,
    READ_OPS,
    orchestrator_allow,
    render_on_start,
)
from agents_orchestrator.pressure_levels import compact_pct
from agents_orchestrator.settings import LEADER_IDLE_COMPACT_MAX, Settings
from agents_orchestrator.spec import (
    KUBE_TIERS,
    WORKDIR_ROOT,
    SessionSpec,
    VolumeAttachment,
    WrapperSettings,
    effective_mount_path,
    parse_quantity,
)
from agents_orchestrator.tokens import SessionTokens

HASH_ANNOTATION = "agents.szymonrichert.pl/config-hash"
SESSIONS_ROOT = "/sessions"
# The shared Claude dir of a session (PVC subPath `claude`), the same in every pod and Job. It is
# distinct from, and neither contains nor lies inside, the sessions root where each session config
# dir lives: the wrapper links <config>/skills and rules to it and has no guard against equal paths.
CLAUDE_ROOT = "/claude"
CLAUDE_SUBPATH = "claude"
WORKSPACE_VOLUME = "workspace"
# the agent user of every agent pod and volume Job (the image's uid and group)
AGENT_UID = 1000
AGENT_GID = 1000
PROBE_PERIOD = 5
STARTUP_SLACK = 12

# Always passed to the any-mcp stdio child; ORCH_AGENT_URL is listed even when unset (the wrapper
# passes through only variables that exist).
KUBE_PASSTHROUGH_ENV = ("KUBERNETES_SERVICE_HOST", "KUBERNETES_SERVICE_PORT")
DOCKER_PASSTHROUGH_ENV = ("DOCKER_HOST",)
DOCKER_CONFIG_DIR = "/docker-config"
# The wrapper commands the orchestrator itself sends (`sessions.commands.client`): `compact`
# (api and dispatcher), `clear`, the ex-leader reset after a voluntary handover
# (claude-code-wrapper >= 0.10.0; an older wrapper refuses it with 403 command_denied), and
# `reload-skills` (granted to the client; no live delivery sends it any more).
CLIENT_COMMANDS = ("compact", "clear", "reload-skills")
AGENT_PASSTHROUGH_ENV = ("ORCH_AGENT_TOKEN", "ORCH_AGENT_URL", "ORCH_SESSION_ID", "POD_NAME")

AGENT_USAGE_TOKEN_ENV = "CCW_USAGE_TOKEN"
AGENT_USAGE_SECRET_KEY = "token"

ASK_IN_WRITING_PROMPT = (
    "The AskUserQuestion tool is disabled and nobody answers interactive questions. "
    "When you need a decision or information from the user, ask in writing in your reply: "
    "write a numbered list of questions, and after each question give your recommended answer, "
    'worded so that replying "yes" accepts it. Then stop and wait for the reply. '
    "Never wait on an interactive question tool."
)

ASK_VIA_DECISIONS_PROMPT = (
    "The AskUserQuestion tool is disabled and nobody answers interactive questions. "
    "Every question for the user goes through orchestrator_decision_ask, one decision per "
    "question, with options and "
    "exactly one marked recommended, so the user can accept it with one answer. "
    "Never ask a question only in your reply, chat or a session message: a question that is "
    "not a decision is lost; the question itself exists only as a decision. "
    "Web-UI links go only to the owner's DM; in any other room write plain text. "
    "Then stop and wait for the answer. "
    "When a tool, permission or sandbox block (a blocker) stopped the action a decision "
    "unblocks, the "
    "same decision also asks the user for the fix of that block, so one answer unblocks it. "
    "Withdraw a decision only with a reason and either superseded_by (the id of the decision "
    "that replaces it) or answered_elsewhere (where it was answered). "
    "A yes/no permission to act (merge, deploy, apply, delete) goes through "
    "orchestrator_approval_ask on your task instead, one approval per action; the user answers "
    "Go or No-go and the verdict arrives as a chat message. Never list approvals, numbered or "
    "not, in chat or a session message, and never relay the user's answer to an approval to "
    "another session: every session asks its own. "
    "Never wait on an interactive question tool."
)

# A `questions: chat` session (S-181): it asks in its bound chat room and records afterwards;
# the taskboard relay refuses its asks without `answered` (409 ask_in_chat).
ASK_IN_CHAT_PROMPT = (
    "The AskUserQuestion tool is disabled and nobody answers interactive questions. "
    "You ask the user in your bound chat room: when you need a decision, information or a "
    "yes/no permission to act (merge, deploy, apply, delete), write a numbered list of "
    "questions as chat text in a <chat-send>, and after each question give your recommended "
    'answer, worded so that replying "yes" accepts it. Then stop and wait for the reply. '
    "Never write a web UI link in chat: the user answers here, not on the web. "
    "After the user answers, record every question on your task with its answer: each question "
    "with orchestrator_decision_ask and answered (answer, answer_ref = the id of the user's chat "
    "message, like m12), each permission with orchestrator_approval_ask and answered (verdict "
    "go or no_go, answer_ref). Spec gate questions go the same way through "
    "orchestrator_plan_questions_ask with answered; once the gate is approvable, approve your "
    "own spec with orchestrator_spec_update. An ask without answered is refused with "
    "ask_in_chat. Withdraw a decision only with a reason and either superseded_by or "
    "answered_elsewhere. "
    "Never wait on an interactive question tool."
)
# Added for a `questions: chat` superleader (session_messaging).
ASK_IN_CHAT_SUPERLEADER_PROMPT = (
    "Other sessions' questions: keep relaying the open questions of sessions that ask through "
    "task decisions to the user, in plain text. Do not relay the "
    "questions of other chat-bound sessions: they ask the user in their own room. "
    'A chat-bound superleader never relays approvals: its updates say only "N approvals open" '
    "(the count)."
)
# Added for a superleader (session_messaging) that asks through task decisions (S-187).
RELAY_OPEN_ONLY_PROMPT = (
    "Before relaying a question, re-read its task with orchestrator_task_get view "
    "open_decisions; relay only open ones."
)
# Added for a `questions: links` session, the owner DM (S-252); the chat guard refuses anything
# else there with links_only.
LINKS_ONLY_PROMPT = (
    "Your bound room is the owner's DM and takes only lab links: every message there is lab "
    "web-UI links to spec, task, approval or proposal pages, one per line with an optional key "
    "prefix (S-250 <url>, T-1181 <url>, approval <url>), plus at most one short neutral sentence. "
    "No counts, no summaries, no questions, no next-step prose; the user reads and answers "
    "decisions and approvals on the linked pages. A work update is a bare list of links to the "
    "delivered tasks and specs. When you relay other sessions' questions or approvals, relay "
    "bare links to their task or approval pages."
)


def workdir_path(spec: SessionSpec) -> str:
    return f"{WORKDIR_ROOT}/{spec.workdir}"


def workdir_mount(spec: SessionSpec) -> dict[str, str]:
    """The shared workspace root mount; sessions and check Jobs work in workdir_path(spec)."""
    return {"name": WORKSPACE_VOLUME, "mountPath": WORKDIR_ROOT, "subPath": "workdir"}


def agent_identity(settings: Settings) -> dict[str, Any]:
    """Every agent pod and Job runs as a named ServiceAccount with no token mounted (D4)."""
    return {
        "serviceAccountName": settings.agent_service_account,
        "automountServiceAccountToken": False,
    }


RBAC_API_GROUP = "rbac.authorization.k8s.io"
CLUSTER_ADMIN_ROLE = "cluster-admin"


def kube_cluster_granted(spec: SessionSpec, settings: Settings) -> bool:
    """Cluster access is granted only while the setting is on: a spec that outlived the
    setting renders closed."""
    return bool(spec.kube_cluster_access and settings.kube_cluster_access_enabled)


def kube_namespace_grants(spec: SessionSpec, settings: Settings) -> dict[str, list[str]]:
    """The namespace tiers granted, sorted by namespace with tiers in canonical order.
    Cluster access wins (empty while it is granted); the spec map is filtered to the allowlisted
    namespaces and enabled tiers, so a grant the allowlist dropped renders closed."""
    if kube_cluster_granted(spec, settings) or not spec.kube_namespace_access:
        return {}
    namespaces = set(settings.kube_namespace_access_namespaces)
    enabled = set(settings.kube_namespace_access_tiers)
    grants = {
        ns: [t for t in KUBE_TIERS if t in tiers and t in enabled]
        for ns, tiers in sorted(spec.kube_namespace_access.items())
        if ns in namespaces
    }
    return {ns: tiers for ns, tiers in grants.items() if tiers}


def kube_granted(spec: SessionSpec, settings: Settings) -> bool:
    """Whether any Kubernetes access is granted, so the pods run as the session ServiceAccount."""
    return kube_cluster_granted(spec, settings) or bool(kube_namespace_grants(spec, settings))


def kube_access_objects(session: Session, settings: Settings) -> list[dict[str, Any]]:
    """The per-session ServiceAccount and its bindings, empty when nothing is granted."""
    spec, slug, sid = session.spec, session.slug, session.id
    if not kube_granted(spec, settings):
        return []
    account = kube_service_account(slug, sid)
    labels = kube_labels(slug, sid)
    subject = {"kind": "ServiceAccount", "name": account, "namespace": settings.namespace}
    objs: list[dict[str, Any]] = [
        {
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": {"name": account, "namespace": settings.namespace, "labels": labels},
            "automountServiceAccountToken": False,
        }
    ]
    if kube_cluster_granted(spec, settings):
        objs.append(
            {
                "apiVersion": f"{RBAC_API_GROUP}/v1",
                "kind": "ClusterRoleBinding",
                "metadata": {"name": cluster_binding_name(slug, sid), "labels": dict(labels)},
                "roleRef": {
                    "apiGroup": RBAC_API_GROUP,
                    "kind": "ClusterRole",
                    "name": CLUSTER_ADMIN_ROLE,
                },
                "subjects": [subject],
            }
        )
    for namespace, tiers in kube_namespace_grants(spec, settings).items():
        objs.extend(
            {
                "apiVersion": f"{RBAC_API_GROUP}/v1",
                "kind": "RoleBinding",
                "metadata": {
                    "name": namespace_binding_name(slug, sid, tier),
                    "namespace": namespace,
                    "labels": dict(labels),
                },
                "roleRef": {
                    "apiGroup": RBAC_API_GROUP,
                    "kind": "ClusterRole",
                    "name": settings.kube_tier_role(tier),
                },
                "subjects": [dict(subject)],
            }
            for tier in tiers
        )
    return objs


DOCKER_SOCKET_DIR = "/var/run/docker"
DOCKER_HOST_URL = f"unix://{DOCKER_SOCKET_DIR}/docker.sock"
DOCKER_CLI_DIR = "/cli"
DOCKER_GID = 1000
DOCKER_STARTUP_SECONDS = 120


def docker_enabled(spec: SessionSpec, settings: Settings) -> bool:
    """An enabled docker flag is honoured or loud: no image means no pod, never a muted flag."""
    if not spec.docker:
        return False
    if not settings.docker_available:
        raise ValueError("docker is enabled but ORCH_DOCKER_IMAGE is unset")
    return True


def _docker_limit_request(request: str, limit: str) -> str:
    return request if parse_quantity(request) <= parse_quantity(limit) else limit


def _docker_init_containers(spec: SessionSpec, settings: Settings) -> list[dict[str, Any]]:
    """The CLI copy, then the privileged dind native sidecar (socket only, no TCP, no TLS)."""
    image = settings.docker_image
    cpu = spec.docker_cpu or settings.docker_cpu_limit
    memory = spec.docker_memory or settings.docker_memory_limit
    command = [
        "dockerd-entrypoint.sh",
        "dockerd",
        f"--host={DOCKER_HOST_URL}",
        f"--group={DOCKER_GID}",
    ]
    mounts = [
        {"name": "docker-sock", "mountPath": DOCKER_SOCKET_DIR},
        {"name": "docker-data", "mountPath": "/var/lib/docker"},
        {"name": "lib-modules", "mountPath": "/lib/modules", "readOnly": True},
    ]
    if settings.image_pull_secret:
        mounts.append({"name": "docker-auth", "mountPath": "/root/.docker", "readOnly": True})
    cli_dir = "/usr/local/libexec/docker/cli-plugins"
    return [
        {
            "name": "docker-cli",
            "image": image,
            "command": [
                "sh",
                "-ec",
                f"cp /usr/local/bin/docker {DOCKER_CLI_DIR}/docker"
                f" && mkdir -p {DOCKER_CLI_DIR}/cli-plugins"
                f" && cp {cli_dir}/* {DOCKER_CLI_DIR}/cli-plugins/",
            ],
            "volumeMounts": [{"name": "docker-cli", "mountPath": DOCKER_CLI_DIR}],
        },
        {
            "name": "dind",
            "image": image,
            "restartPolicy": "Always",
            "command": command,
            "env": [{"name": "DOCKER_TLS_CERTDIR", "value": ""}],
            "securityContext": {"privileged": True, "runAsUser": 0},
            "startupProbe": {
                "exec": {"command": ["docker", "-H", DOCKER_HOST_URL, "info"]},
                "periodSeconds": 2,
                "failureThreshold": DOCKER_STARTUP_SECONDS // 2,
            },
            "resources": {
                "requests": {
                    "cpu": _docker_limit_request(settings.docker_cpu_request, cpu),
                    "memory": _docker_limit_request(settings.docker_memory_request, memory),
                    "ephemeral-storage": settings.docker_ephemeral_request,
                },
                "limits": {"cpu": cpu, "memory": memory},
            },
            "volumeMounts": mounts,
        },
    ]


def _docker_volumes(spec: SessionSpec, settings: Settings) -> list[dict[str, Any]]:
    volumes: list[dict[str, Any]] = [
        {"name": "docker-sock", "emptyDir": {}},
        # never the session PVC: overlay2 needs a local ext4/xfs filesystem
        {
            "name": "docker-data",
            "emptyDir": {"sizeLimit": spec.docker_storage or settings.docker_storage},
        },
        {"name": "docker-cli", "emptyDir": {}},
        {"name": "lib-modules", "hostPath": {"path": "/lib/modules"}},
    ]
    if settings.image_pull_secret:
        # Harbor login: the pull secret's config.json, for the CLI (agent) and the daemon (dind).
        volumes += [
            {"name": "docker-config", "emptyDir": {}},
            {
                "name": "docker-auth",
                "secret": {
                    "secretName": settings.image_pull_secret,
                    "items": [{"key": ".dockerconfigjson", "path": "config.json"}],
                },
            },
        ]
    return volumes


def pod_identity(session: Session, settings: Settings) -> dict[str, Any]:
    """The agent StatefulSet pod identity: the session ServiceAccount with its token when any
    Kubernetes access is granted, else the tokenless agent account (D4)."""
    if kube_granted(session.spec, settings):
        return {
            "serviceAccountName": kube_service_account(session.slug, session.id),
            "automountServiceAccountToken": True,
        }
    return agent_identity(settings)


def forwards_usage(spec: SessionSpec, settings: Settings) -> bool:
    """Whether the agent pods forward their usage to agents-usage.

    Only the default image: the wrapper config is strict, so an older wrapper image would refuse
    the `usage` section. A pod on another image forwards nothing; usage is account-wide, so the
    other agents still report it.
    """
    return settings.agent_usage_enabled and runs_default_image(spec, settings)


def runs_default_image(spec: SessionSpec, settings: Settings) -> bool:
    """Whether the pods run the default agent image: only it is known to accept the newest
    wrapper config sections (`usage`, `shutdown`, `guard`, `pressure`) and keys (`notes.frame_line`,
    `sessions.trailing_marker_pattern`, `pressure.head`, `pressure.max_text_chars`, which need
    claude-code-wrapper >= 0.22.0);
    the config is strict, so an older image would refuse them."""
    return not spec.image or spec.image == settings.agent_image


def pod_url(slug: str, pod: str, settings: Settings) -> str:
    """The per-pod DNS base URL of one wrapper: <pod>.agent-<slug>.<namespace>.svc.<domain>."""
    return (
        f"http://{pod}.{prefix(slug)}.{settings.namespace}.svc.{settings.cluster_domain}"
        f":{settings.wrapper_port}"
    )


def _lock_check_hook() -> dict[str, Any]:
    """Advisory file-lock warning; the wrapper interpolates ${VAR} from the pod env."""
    return {
        "type": "webhook",
        "url": "${ORCH_AGENT_URL}/agent/v1/locks/check",
        "headers": {
            "Authorization": "Bearer ${ORCH_AGENT_TOKEN}",
            "X-Orch-Session": "${ORCH_SESSION_ID}",
        },
        "matcher": "^(Write|Edit|MultiEdit|NotebookEdit)$",
        "blocking": True,
        "on_error": "allow",
        "timeout_seconds": 2,
        "retries": 0,
    }


def _envelope_stop_hook() -> dict[str, Any]:
    """Blocks a Stop once when envelopes of the turn were malformed or refused (S-70)."""
    return {
        "type": "webhook",
        "url": "${ORCH_AGENT_URL}/agent/v1/envelope/stop",
        "headers": {
            "Authorization": "Bearer ${ORCH_AGENT_TOKEN}",
            "X-Orch-Session": "${ORCH_SESSION_ID}",
        },
        "blocking": True,
        "on_error": "allow",
        "timeout_seconds": 5,
        "retries": 0,
    }


def _escape(value: Any) -> Any:
    """Double each `$` in every string of a user subtree (keys excluded).

    The wrapper interpolates `${VAR}` in config values; `$$` makes it yield the literal text, so a
    user value can never read the pod environment. A hook shell still sees `$VAR` at run time.
    """
    if isinstance(value, str):
        return value.replace("$", "$$")
    if isinstance(value, dict):
        return {k: _escape(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_escape(v) for v in value]
    return value


_REF = re.compile(r"\$\$|\$\{(?P<name>[A-Za-z_][A-Za-z0-9_]*)(?::-[^}]*)?\}|\$")


def _escape_keeping_refs(value: str, names: frozenset[str]) -> str:
    """Escape `$` as `_escape` does, but keep `${NAME}` (and `${NAME:-default}`) for a `NAME` in
    `names` and each `$$` pair, so the wrapper expands the reference from the pod env.

    Only a session's own env variable names are kept: any other reference, such as the
    orchestrator's own tokens, stays escaped and cannot read the pod environment.
    """

    def swap(m: re.Match[str]) -> str:
        whole = m.group(0)
        if whole == "$$":
            return whole
        if whole == "$":
            return "$$"
        return whole if m.group("name") in names else whole.replace("$", "$$")

    return _REF.sub(swap, value)


def _keep_refs(action_or_server: dict[str, Any], raw: dict[str, Any], names: frozenset[str]):
    """Re-render the secret-bearing fields of one hook or MCP server with refs kept."""
    for field in ("secret", "headers", "env"):
        value = raw.get(field)
        if isinstance(value, str):
            action_or_server[field] = _escape_keeping_refs(value, names)
        elif isinstance(value, dict):
            action_or_server[field] = {
                k: _escape_keeping_refs(v, names) if isinstance(v, str) else _escape(v)
                for k, v in value.items()
            }


def _render_texts(user: dict[str, Any], session: Session) -> None:
    """Render the Jinja text fields of the dumped `spec.wrapper` in place (before `_escape`)."""
    context = rendering.session_context("preset_text", session)
    compact = user.get("auto_compact", {})
    for holder, key in (
        (compact, "instructions"),
        (user, "system_append"),
        (user, "restart_continue_prompt"),
    ):
        if key in holder:
            holder[key] = rendering.render_text(holder[key], context)


def _apply_wrapper(cfg: dict[str, Any], wrapper: WrapperSettings, session: Session) -> None:  # noqa: C901, PLR0912
    """Merge `spec.wrapper` into the config after the reserved entries, which stay first."""
    user = wrapper.model_dump(mode="json", exclude_none=True)
    _render_texts(user, session)
    raw = copy.deepcopy(user)
    user = _escape(user)
    names = frozenset(session.spec.env) | frozenset(_legacy_pins(session))
    for event, actions in raw.get("hooks", {}).items():
        for action, escaped in zip(actions, user["hooks"][event], strict=True):
            if action.get("type") == "webhook":
                _keep_refs(escaped, {k: action.get(k) for k in ("secret", "headers")}, names)
    for name, server in raw.get("mcp_servers", {}).items():
        field = "env" if server.get("type") == "stdio" else "headers"
        _keep_refs(user["mcp_servers"][name], {field: server.get(field)}, names)
    hooks = cfg["hooks"]
    for event, actions in user.get("hooks", {}).items():
        hooks.setdefault(event, []).extend(actions)
    perms = user.get("permissions", {})
    deny = cfg["claude"]["permissions"]["deny"]
    deny.extend(d for d in perms.get("deny", []) if d not in deny)
    if "allow" in perms:
        cfg["claude"]["permissions"]["allow"] = perms["allow"]
    cfg["claude"]["mcp_servers"].update(user.get("mcp_servers", {}))
    if "system_append" in user:
        cfg["prompts"]["system_append"] += "\n\n" + user["system_append"]
    sessions = cfg["sessions"]
    for key in (
        "auto_compact",
        "tool_hygiene",
        "turn_stall_seconds",
        "max_restarts",
        "restart_continue_prompt",
    ):
        if key in user:
            sessions[key] = user[key]
    if "agent_commands" in user:
        sessions["commands"]["agent"] = user["agent_commands"]
    if "turn_max_seconds" in user:
        cfg["limits"]["turn_max_seconds"] = user["turn_max_seconds"]
    if "plugins" in user:
        cfg["plugins"] = user["plugins"]
    if "permission_mode" in user:
        cfg["claude"]["permission_mode"] = user["permission_mode"]


PROJECT_ROOM_PROMPT = (
    "Coordinate with the other hives of your project in the project room (post with "
    "<project-post>, read with orchestrator_project_chat_read): split work, announce what you "
    "take and what you finished, ask the hive that owns something. Post only what other hives "
    "need, never an acknowledgement. Ask a superleader only for decisions outside the project "
    "or ones the user must make. Only the hive leader posts to and reads the project room; "
    "members ask their leader."
)
SUPERLEADER_ROOM_PROMPT = (
    "Hives coordinate in project rooms without you; read them with "
    "orchestrator_project_chat_read (project required) when you need the state of a project, "
    'and post there with <project-post project="..."> only to step in. '
    "A brief to another session names only projects and tasks in that session's own projects "
    "(orchestrator_sessions_list shows them); file or comment on a task in any other project "
    "yourself."
)

HIVE_ENVELOPE_PROMPT = (
    "You message other sessions and project rooms only with envelopes at the start of a line, "
    "outside code fences, in your own text, the body being raw text: "
    '<session-send to="slug" handled="1,2">text</session-send> (leader only) sends to the '
    "leader of another session, handled marking the ids of <message-in> frames you have "
    'dealt with; <project-post to="a,b" reply_to="p12" handled="...">text</project-post> '
    '(leader only; a superleader adds project="...") posts to the project room. Messages '
    'reach you as <message-in channel="..."> frames; refusals and failures of your envelopes '
    'arrive as <message-in channel="notice" ...>.'
)
HIVE_AGENT_SEND_PROMPT = (
    "You message the other agents of your hive the same way: "
    '<agent-send to="pod|leader" notify="idle">text</agent-send> sends to one member by its pod '
    'name, or to whoever leads the hive at delivery with to="leader"; notify="idle" sends you '
    "an idle notice when the turn that handled it ends. Pod names are in orchestrator_me and "
    "the <hive-state> note."
)
#: Claude Code's own agent-to-agent tools: the wrapper denies them only while its peers are on,
#: and hives run without peers (in-hive messages go through the orchestrator, S-71).
HIVE_DENY = ("SendMessage", "ListAgents")

CHAT_ENVELOPE_PROMPT = (
    'You reach a chat room only with envelopes in your own text: <chat-send reply_to="m12">text'
    '</chat-send> sends a message (room="!id:server" is a room id from orchestrator_chat_rooms, '
    'omit it to post to your bound room; files="a.png,b.pdf" attaches files), '
    '<chat-react to="m12" key="..."/> reacts. Any text block of yours counts, '
    "mid-turn included, never a subagent's; the tag must start a line, outside code fences. "
    "files= paths are relative to the session workdir, not the shell cwd, and the room must "
    "allow agent files. Everything else, including your final answer, is shown only in the web "
    "UI. A failed envelope comes back as a notice frame; without one it was delivered. Before a "
    "status update, read your last own post in the room and send only what changed. To stay "
    "silent, write no envelope."
)

VOLUME_SAVE_PROMPT = (
    "A volume mounted with backup_restore is saved when the last session releases it; to share "
    "files you changed in it sooner, call orchestrator_volume_save with the volume name "
    "(orchestrator_volumes lists your volumes)."
)


def _ask_prompt(spec: SessionSpec, settings: Settings) -> str:
    """Questions go through taskboard decisions when the agent relay and taskboard are reachable,
    or for a `questions: chat` session into its chat room, recorded on the task afterwards.
    `taskboard_relay` stands for the taskboard where the reconciler holds no URL (S-248). A
    `questions: links` session (the owner DM) always asks through decisions and sends bare links
    (S-252), never the ask-in-writing prompt."""
    if spec.questions == "links":
        relay = f"\n\n{RELAY_OPEN_ONLY_PROMPT}" if spec.session_messaging else ""
        return f"{ASK_VIA_DECISIONS_PROMPT}{relay}\n\n{LINKS_ONLY_PROMPT}"
    if not (settings.agent_api_url and (settings.taskboard_available or settings.taskboard_relay)):
        return ASK_IN_WRITING_PROMPT
    if spec.questions != "chat":
        if spec.session_messaging:
            return f"{ASK_VIA_DECISIONS_PROMPT}\n\n{RELAY_OPEN_ONLY_PROMPT}"
        return ASK_VIA_DECISIONS_PROMPT
    if spec.session_messaging:
        return f"{ASK_IN_CHAT_PROMPT}\n\n{ASK_IN_CHAT_SUPERLEADER_PROMPT}"
    return ASK_IN_CHAT_PROMPT


def _system_append(spec: SessionSpec, settings: Settings) -> str:
    """The ask prompt, plus the project room guidance and, with backup_restore volumes, the save
    guidance, when the agent relay is reachable."""
    ask = _ask_prompt(spec, settings)
    if not settings.agent_api_url:
        return ask
    room = SUPERLEADER_ROOM_PROMPT if spec.session_messaging else PROJECT_ROOM_PROMPT
    parts = [ask, room, HIVE_ENVELOPE_PROMPT]
    if spec.hive:
        parts.append(HIVE_AGENT_SEND_PROMPT)
    if settings.chat_available:
        parts.append(CHAT_ENVELOPE_PROMPT)
    if any(a.backup_restore for a in spec.volumes or []):
        parts.append(VOLUME_SAVE_PROMPT)
    return "\n\n".join(parts)


ORCHESTRATOR_TOOL_PREFIX = "mcp__any-mcp__orchestrator_"
ORCHESTRATOR_TOOL_GLOB = ORCHESTRATOR_TOOL_PREFIX + "*"


def subagent_allowed_tools(spec: SessionSpec, settings: Settings) -> list[str]:
    """The read-only orchestrator tools a subagent may call (user decision m1223), as the
    wrapper's exact tool names: `READ_ONLY_TOOLS` within the session's member-plus-leader list
    (T-721: a member-start hive pod gets the leader reads too, the routes keep their role checks),
    never a write. Empty without the orchestrator plugin (no agent API url) or on an image other
    than the default: the wrapper config is strict and only the default image is known to take the
    key (wrapper 0.20.0)."""
    if not settings.agent_api_url or not runs_default_image(spec, settings):
        return []
    allowed = set(orchestrator_allow(spec, mindmap=settings.mindmap_available))
    return [ORCHESTRATOR_TOOL_PREFIX + t for t in sorted(READ_ONLY_TOOLS & allowed)]


def subagent_allowed_tool_args(spec: SessionSpec, settings: Settings) -> dict[str, Any]:
    """The read ops of merged tools a subagent may call, as the wrapper's exact tool names: only
    tools in the pod's orchestrator allow list (schedule is superleader-only). Empty when the pods
    run another image or without the orchestrator plugin."""
    if not subagent_allowed_tools(spec, settings):
        return {}
    allowed = set(orchestrator_allow(spec, mindmap=settings.mindmap_available))
    return {ORCHESTRATOR_TOOL_PREFIX + t: args for t, args in READ_OPS.items() if t in allowed}


def _ccw_config(session: Session, settings: Settings) -> dict[str, Any]:  # noqa: C901
    spec = session.spec
    kube_env = KUBE_PASSTHROUGH_ENV if kube_granted(spec, settings) else ()
    docker_env = ()
    if docker_enabled(spec, settings):
        docker_env = DOCKER_PASSTHROUGH_ENV + (
            ("DOCKER_CONFIG",) if settings.image_pull_secret else ()
        )
    claude: dict[str, Any] = {
        "passthrough_env": sorted(
            {*spec.env, *session.secret_versions, *AGENT_PASSTHROUGH_ENV, *kube_env, *docker_env}
        ),
        "secret_env": secret_env_names(session),
        "env": {
            "claude_code_oauth_token": "${CLAUDE_CODE_OAUTH_TOKEN}",
            "disable_autoupdater": True,
            "claude_autocompact_pct_override": compact_pct(spec.auto_compact_pct, settings),
        },
    }
    model = spec.model or settings.default_model
    effort = spec.effort or settings.default_effort
    if model:
        claude["model"] = model
    if effort:
        claude["effort"] = effort
    claude["main_agent_only_tools"] = [ORCHESTRATOR_TOOL_GLOB]
    if subagent_tools := subagent_allowed_tools(spec, settings):
        claude["subagent_allowed_tools"] = subagent_tools
    if tool_args := subagent_allowed_tool_args(spec, settings):
        claude["subagent_allowed_tool_args"] = tool_args
    claude["permissions"] = {"deny": ["EnterPlanMode", "ExitPlanMode", "AskUserQuestion"]}
    if spec.hive:
        claude["permissions"]["deny"].extend(HIVE_DENY)
        claude["env"]["extra"] = {"CLAUDE_CODE_HARBOR_KITE": "0"}
    claude["mcp_servers"] = {
        "any-mcp": {
            "type": "stdio",
            "command": "/opt/any-mcp/bin/any-mcp",
            "args": ["--config", "/opt/any-mcp/etc/any-mcp.yaml"],
        }
    }
    cfg: dict[str, Any] = {
        "server": {"auth_token": "${CCW_AUTH_TOKEN}"},
        "paths": {
            "workdir_root": WORKDIR_ROOT,
            "sessions_root": SESSIONS_ROOT,
            "shared_claude_dir": CLAUDE_ROOT,
        },
        "claude": claude,
        "hooks": {
            "onStart": [
                {
                    "type": "command",
                    "run": "sh /etc/ccw/on-start.sh",
                    "blocking": True,
                    "on_error": "allow",
                    "timeout_seconds": settings.on_start_timeout_seconds,
                }
            ]
        },
        "sessions": {
            "max_sessions": 1,
            "resume_on_start": True,
            "idle_timeout_seconds": 0,
            "ask_user_question": "deny",
            "restart_continue_prompt": _escape(settings.default_restart_continue_prompt),
            # used by the wrapper's interrupt
            "interrupt_settle_seconds": settings.wrapper_interrupt_settle_seconds,
            "commands": {
                "client": list(CLIENT_COMMANDS),
                "permission_hold_seconds": settings.wrapper_permission_hold_seconds,
                "dialog_auto_dismiss_seconds": settings.wrapper_dialog_auto_dismiss_seconds,
            },
        },
        "prompts": {"system_append": _system_append(spec, settings)},
        "limits": {"shutdown_timeout_seconds": settings.agent_shutdown_stop_seconds},
    }
    cfg["notes"] = {"enabled": True}
    if spec.hive and settings.agent_api_url:
        cfg["hooks"]["onAgentToolCall"] = [_lock_check_hook()]
    if settings.agent_api_url:
        cfg["hooks"]["onStop"] = [_envelope_stop_hook()]
    lim = runaway.effective(spec, settings)
    if lim.max_concurrent_subagents:
        claude["env"]["claude_code_max_concurrent_subagents"] = lim.max_concurrent_subagents
    if lim.max_subagent_spawn_depth:
        claude["env"]["claude_code_max_subagent_spawn_depth"] = lim.max_subagent_spawn_depth
    if runs_default_image(spec, settings):
        cfg["guard"] = {
            "max_stop_continuations": lim.max_stop_continuations,
            "max_agent_spawns": lim.max_agent_spawns,
            "tool_failure_repeats": lim.tool_failure_repeats,
        }
        cfg["shutdown"] = {
            "handoff": {
                "enabled": True,
                "notice_seconds": settings.agent_shutdown_notice_seconds,
                "handoff_seconds": settings.agent_shutdown_handoff_seconds,
                "idle_proceed_seconds": settings.agent_shutdown_idle_proceed_seconds,
                "notice_prompt": handoff_texts.SHUTDOWN_NOTICE,
                "handoff_prompt": handoff_texts.SHUTDOWN_REQUEST,
            }
        }
        cfg["pressure"] = {
            "enabled": True,
            "head": handoff_texts.PRESSURE_HEAD,
            "max_text_chars": handoff_texts.STEERING_MAX_CHARS,
        }
        cfg["notes"]["frame_line"] = handoff_texts.NOTES_FRAME_LINE
        cfg["sessions"]["trailing_marker_pattern"] = handoff_texts.RUN_MARKER_PATTERN
    if forwards_usage(spec, settings):
        cfg["usage"] = {
            "endpoint": settings.agent_usage_url + "/usage/v1/samples",
            "token": "${" + AGENT_USAGE_TOKEN_ENV + "}",
            "agent": "${POD_NAME}",
        }
    _apply_settings_and_wrapper(cfg, session, settings)
    return cfg


def _apply_settings_and_wrapper(cfg: dict[str, Any], session: Session, settings: Settings) -> None:
    """Orchestrator-wide knobs, then the preset's `spec.wrapper`, then the leader idle alignment."""
    _apply_cache_and_hygiene(cfg, session.spec, settings)
    if session.spec.wrapper:
        _apply_wrapper(cfg, session.spec.wrapper, session)
    if session.spec.hive or session.spec.session_messaging:
        _align_leader_idle_compact(cfg, settings)


def _apply_cache_and_hygiene(cfg: dict[str, Any], spec: Any, settings: Settings) -> None:
    """Leader cache TTL, tool search and the tool_hygiene block (a non-default only)."""
    env = cfg["claude"]["env"]
    if settings.prompt_cache_ttl_leader and (spec.hive or spec.session_messaging):
        env["claude_code_prompt_cache_ttl"] = settings.prompt_cache_ttl_leader
    if settings.enable_tool_search is not None:
        env["enable_tool_search"] = "true" if settings.enable_tool_search else "false"
    hygiene = {
        "deny_wait": settings.tool_hygiene_deny_wait,
        "read_max_bytes": settings.tool_hygiene_read_max_bytes,
    }
    if hygiene != {"deny_wait": True, "read_max_bytes": 8000} and runs_default_image(
        spec, settings
    ):
        cfg["sessions"]["tool_hygiene"] = hygiene


def _align_leader_idle_compact(cfg: dict[str, Any], settings: Settings) -> None:
    """Idle compaction fires inside the 1h cache window: default when unset, clamped to the cap."""
    compact = cfg["sessions"].setdefault("auto_compact", {})
    idle = compact.get("idle_seconds")
    if idle is None:
        idle = settings.leader_idle_compact_seconds
    compact["idle_seconds"] = min(idle, LEADER_IDLE_COMPACT_MAX)


VolumeAttachments = Sequence[tuple[VolumeAttachment, Volume]]
"""A session's resolved volume attachments: (preset attachment, volume row), in spec order."""


def render_volume_pvc(volume: Volume, settings: Settings) -> dict[str, Any]:
    """The RWX PVC of one volume. No session label; the finalizer keeps a stray delete Terminating
    until the volume delete path removes it."""
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": volume.pvc_name,
            "namespace": settings.namespace,
            "labels": volume_labels(volume.id),
            "annotations": {VOLUME_PROJECTS_ANNOTATION: ",".join(volume.projects)},
            "finalizers": [VOLUME_FINALIZER],
        },
        "spec": {
            "accessModes": ["ReadWriteMany"],
            "storageClassName": volume.storage_class,
            "resources": {"requests": {"storage": volume.size}},
        },
    }


def volume_pod_parts(
    attachments: VolumeAttachments,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str]]:
    """(pod volumes, container volumeMounts, pod labels) of the attachments: whole volume, no
    subPath, readOnly on both the pod volume and the mount for `ro`."""
    volumes: list[dict[str, Any]] = []
    mounts: list[dict[str, Any]] = []
    pod_labels: dict[str, str] = {}
    for n, (att, vol) in enumerate(attachments):
        name, read_only = f"vol-{n}", att.mode == "ro"
        volumes.append(
            {
                "name": name,
                "persistentVolumeClaim": {"claimName": vol.pvc_name, "readOnly": read_only},
            }
        )
        mounts.append(
            {
                "name": name,
                "mountPath": effective_mount_path(att, vol.name),
                "readOnly": read_only,
            }
        )
        pod_labels[volume_pod_label(vol.id)] = att.mode
    return volumes, mounts, pod_labels


def _meta(slug: str, kind_name: str, settings: Settings) -> dict[str, Any]:
    return {
        "name": kind_name,
        "namespace": settings.namespace,
        "labels": session_labels(slug),
    }


_PIN_SECRET_RE = re.compile(r"^vault-[0-9a-f-]{36}-v\d+$")
_PIN_KEY_RE = re.compile(r"^[A-Z_][A-Z0-9_]{0,127}$")
# A legacy pin: the ps-* Secret of a protected variable, snapshotted at a create before migration
# 0041; its value sits under the key `value`.
_LEGACY_SECRET_RE = re.compile(r"^ps-[0-9a-f]{8}-[0-9a-f]{6}-v\d+$")
_LEGACY_KEY = "value"


def _pins(session: Session) -> dict[str, dict[str, Any]]:
    """The pins the spec references: only a vault ref in `spec.env` renders its pin.

    A Secret pin's name and key are checked against the vault grammar before they reach a pod
    spec; a mismatch raises with the env name only.
    """
    out: dict[str, dict[str, Any]] = {}
    for name, pin in session.secret_versions.items():
        var = session.spec.env.get(name)
        if not isinstance(pin, dict) or var is None or not var.is_ref:
            continue
        if "secret" in pin and not (
            isinstance(pin["secret"], str)
            and isinstance(pin.get("key"), str)
            and _PIN_SECRET_RE.fullmatch(pin["secret"])
            and _PIN_KEY_RE.fullmatch(pin["key"])
        ):
            raise ValueError(f"vault variable {name} has an invalid pin")
        out[name] = pin
    return out


def _legacy_pins(session: Session) -> dict[str, str]:
    """The legacy pins that render: a session created before migration 0041 keeps the ps-*
    Secret its protected variable was snapshotted to (0041 removed the variable from the spec
    and left the pin as it was), so its pods render unchanged. 0041 dropped the pins whose entry
    was no longer protected. An env of the same name in the spec, set since, wins; if that env is
    removed again the pin renders again (pins are never pruned on a spec write). The Secret
    name is checked against the ps-* grammar before it reaches a pod spec; a mismatch raises
    with the env name only.
    """
    out: dict[str, str] = {}
    for name, pin in session.secret_versions.items():
        if not isinstance(pin, str) or name in session.spec.env:
            continue
        if not _LEGACY_SECRET_RE.fullmatch(pin):
            raise ValueError(f"variable {name} has an invalid legacy pin")
        out[name] = pin
    return out


def secret_env_names(session: Session) -> list[str]:
    """Env names the wrapper redacts by value: Secret pins and legacy pins."""
    names = {name for name, pin in _pins(session).items() if "secret" in pin}
    names.update(_legacy_pins(session))
    return sorted(names)


def _secret_ref(name: str, key: str) -> dict[str, Any]:
    return {"valueFrom": {"secretKeyRef": {"name": name, "key": key}}}


def env_entries(session: Session) -> list[dict[str, Any]]:
    """The session's own env variables as container env, sorted by name.

    Vault pins in `secret_versions` render by shape: `{secret, key}` is a `secretKeyRef`,
    `{value}` is a readable value with `$` doubled (a readable value never expands). A legacy
    pin (`_legacy_pins`) is a `secretKeyRef` to its ps-* Secret. A plain variable with `expand`
    false has its `$` doubled (the kubelet reads `$$` as a literal `$`, so `$(VAR)` stays text);
    with `expand` true it is emitted as is. A vault ref in the spec without a pin is refused; a
    pin renders only for a vault ref in the spec.
    """
    out: dict[str, dict[str, Any]] = {
        name: _secret_ref(secret, _LEGACY_KEY) for name, secret in _legacy_pins(session).items()
    }
    for name, var in session.spec.env.items():
        if var.is_ref:
            if not isinstance(session.secret_versions.get(name), dict):
                raise ValueError(f"vault variable {name} has no pin")
        else:
            value = var.value or ""
            out[name] = {"value": value if var.expand else value.replace("$", "$$")}
    for name, pin in _pins(session).items():
        if "secret" in pin:
            out[name] = _secret_ref(pin["secret"], pin["key"])
        else:
            out[name] = {"value": pin["value"].replace("$", "$$")}
    return [{"name": name, **out[name]} for name in sorted(out)]


def _container(
    session: Session,
    settings: Settings,
    names: dict[str, str],
    volume_mounts: list[dict[str, Any]],
) -> dict[str, Any]:
    spec = session.spec
    port = settings.wrapper_port
    env: list[dict[str, Any]] = [
        {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}},
        {"name": "CCW_AUTH_TOKEN", **_secret_ref(names["secret"], "CCW_AUTH_TOKEN")},
        {
            "name": "CLAUDE_CODE_OAUTH_TOKEN",
            **_secret_ref(settings.claude_secret_name, "CLAUDE_CODE_OAUTH_TOKEN"),
        },
        *(
            [
                {
                    "name": AGENT_USAGE_TOKEN_ENV,
                    **_secret_ref(settings.agent_usage_secret, AGENT_USAGE_SECRET_KEY),
                }
            ]
            if forwards_usage(spec, settings)
            else []
        ),
        {"name": "ORCH_AGENT_TOKEN", **_secret_ref(names["secret"], "ORCH_AGENT_TOKEN")},
        {"name": "ORCH_SESSION_ID", "value": str(session.id)},
        *(
            [{"name": "ORCH_AGENT_URL", "value": settings.agent_api_url}]
            if settings.agent_api_url
            else []
        ),
        *env_entries(session),
    ]
    startup_failures = math.ceil(settings.on_start_timeout_seconds / PROBE_PERIOD) + STARTUP_SLACK
    container: dict[str, Any] = {
        "name": "ccw",
        "image": spec.image or settings.agent_image,
        "ports": [{"name": "http", "containerPort": port}],
        "env": env,
        "startupProbe": {
            "httpGet": {"path": "/healthz", "port": port},
            "periodSeconds": PROBE_PERIOD,
            "failureThreshold": startup_failures,
        },
        "livenessProbe": {"httpGet": {"path": "/healthz", "port": port}, "periodSeconds": 10},
        "readinessProbe": {"httpGet": {"path": "/readyz", "port": port}, "periodSeconds": 10},
        "volumeMounts": [
            workdir_mount(spec),
            {
                "name": WORKSPACE_VOLUME,
                "mountPath": SESSIONS_ROOT,
                "subPathExpr": "sessions/$(POD_NAME)",
            },
            {"name": WORKSPACE_VOLUME, "mountPath": CLAUDE_ROOT, "subPath": CLAUDE_SUBPATH},
            {"name": "mise", "mountPath": "/opt/mise"},
            {"name": "any-mcp", "mountPath": "/opt/any-mcp"},
            {"name": "config", "mountPath": "/etc/ccw"},
            *volume_mounts,
        ],
    }
    if docker_enabled(spec, settings):
        container["env"].append({"name": "DOCKER_HOST", "value": DOCKER_HOST_URL})
        container["volumeMounts"] += [
            {"name": "docker-sock", "mountPath": DOCKER_SOCKET_DIR},
            {
                "name": "docker-cli",
                "mountPath": "/usr/local/bin/docker",
                "subPath": "docker",
                "readOnly": True,
            },
            {
                "name": "docker-cli",
                "mountPath": "/usr/local/lib/docker/cli-plugins",
                "subPath": "cli-plugins",
                "readOnly": True,
            },
        ]
        if settings.image_pull_secret:
            container["env"].append({"name": "DOCKER_CONFIG", "value": DOCKER_CONFIG_DIR})
            container["volumeMounts"] += [
                {"name": "docker-config", "mountPath": DOCKER_CONFIG_DIR},
                {
                    "name": "docker-auth",
                    "mountPath": f"{DOCKER_CONFIG_DIR}/config.json",
                    "subPath": "config.json",
                    "readOnly": True,
                },
            ]
    if spec.resources is not None:
        resources = {k: v for k, v in spec.resources.model_dump().items() if v}
        if resources:
            container["resources"] = resources
    return container


def render_session(
    session: Session,
    settings: Settings,
    tokens: SessionTokens,
    volumes: VolumeAttachments = (),
) -> list[dict[str, Any]]:
    spec, slug = session.spec, session.slug
    names = {**object_names(slug), "pvc": workspace_pvc(slug, session.status)}
    labels = session_labels(slug)

    config_data = {
        "config.yaml": yaml.safe_dump(_ccw_config(session, settings), sort_keys=False),
        "on-start.sh": render_on_start(spec, settings, slug),
    }
    config_hash = hashlib.sha256(json.dumps(config_data, sort_keys=True).encode()).hexdigest()

    pvc = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": _meta(slug, names["pvc"], settings),
        "spec": {
            "accessModes": ["ReadWriteMany"],
            "storageClassName": settings.pvc_storage_class,
            "resources": {"requests": {"storage": spec.pvc_size or settings.pvc_size}},
        },
    }
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": _meta(slug, names["secret"], settings),
        "type": "Opaque",
        "stringData": {
            "CCW_AUTH_TOKEN": tokens.auth,
            "ORCH_AGENT_TOKEN": tokens.agent,
        },
    }
    configmap = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": _meta(slug, names["configmap"], settings),
        "data": config_data,
    }
    service = {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": _meta(slug, names["service"], settings),
        "spec": {
            "clusterIP": "None",
            "publishNotReadyAddresses": True,
            "selector": dict(labels),
            "ports": [
                {
                    "name": "http",
                    "port": settings.wrapper_port,
                    "targetPort": settings.wrapper_port,
                }
            ],
        },
    }
    att_volumes, att_mounts, att_labels = volume_pod_parts(volumes)
    pod_spec: dict[str, Any] = {
        **pod_identity(session, settings),
        "securityContext": {
            "runAsUser": AGENT_UID,
            "fsGroup": AGENT_GID,
            "fsGroupChangePolicy": "OnRootMismatch",
        },
        "terminationGracePeriodSeconds": settings.agent_termination_grace_seconds,
        "containers": [_container(session, settings, names, att_mounts)],
        "volumes": [
            {"name": WORKSPACE_VOLUME, "persistentVolumeClaim": {"claimName": names["pvc"]}},
            {"name": "config", "configMap": {"name": names["configmap"]}},
            {"name": "mise", "emptyDir": {}},
            {"name": "any-mcp", "emptyDir": {}},
            *att_volumes,
        ],
    }
    if docker_enabled(spec, settings):
        pod_spec["initContainers"] = _docker_init_containers(spec, settings)
        pod_spec["volumes"] += _docker_volumes(spec, settings)
    if settings.image_pull_secret:
        pod_spec = {"imagePullSecrets": [{"name": settings.image_pull_secret}], **pod_spec}
    statefulset = {
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": _meta(slug, names["statefulset"], settings),
        "spec": {
            "replicas": spec.replicas,
            "podManagementPolicy": "Parallel",
            # The controller never replaces a pod; the reconciler's replacer rolls idle ones
            # (reconciler/rollout.py). In this object, so it reaches Kubernetes in the same
            # server-side apply as any template change of the release that switches to it.
            "updateStrategy": {"type": "OnDelete"},
            "serviceName": names["service"],
            "selector": selector(slug),
            "template": {
                "metadata": {
                    "labels": {**labels, **att_labels},
                    "annotations": {HASH_ANNOTATION: config_hash},
                },
                "spec": pod_spec,
            },
        },
    }
    return [
        pvc,
        secret,
        configmap,
        *kube_access_objects(session, settings),
        service,
        statefulset,
    ]
