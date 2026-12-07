"""Renderer: golden objects, config validation against the wrapper, the onStart script."""

from __future__ import annotations

import copy
import json
import os
import stat
import subprocess
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml
from claude_code_wrapper.config import load_config
from claude_code_wrapper.pressure import PressurePolicy

from agents_orchestrator import handoff_texts, pressure_levels, pressure_policy
from agents_orchestrator.api.schemas import HANDOFF_ITEM_MAX_CHARS
from agents_orchestrator.db.handoffs import Handoff
from agents_orchestrator.db.sessions import Session
from agents_orchestrator.k8s import labels, on_start, render
from agents_orchestrator.settings import Settings
from agents_orchestrator.spec import SessionSpec
from agents_orchestrator.tokens import SessionTokens

GOLDEN = Path(__file__).parent / "golden"
TOKENS = SessionTokens(auth="a" * 32, agent="g" * 32)
AGENT_ENV = ["ORCH_AGENT_TOKEN", "ORCH_AGENT_URL", "ORCH_SESSION_ID", "POD_NAME"]
AGENT_URL = "http://orchestrator-agents.agents.svc:8081"
IMAGE = "harbor.example/containers/claude-code-wrapper:ca2ddf3"


def make_settings(**over) -> Settings:
    base = {
        "database_url": "postgresql://u:p@db/orch",
        "master_key": "m" * 32,
        "agent_image": IMAGE,
        "default_model": "sonnet",
        "models": ["sonnet", "claude-opus-5-5"],
    }
    base.update(over)
    return Settings(**base)


def make_session(slug="alpha", **spec) -> Session:
    return Session(
        id=uuid.UUID("11111111-1111-1111-1111-111111111111"),
        slug=slug,
        spec=SessionSpec.model_validate(spec),
        generation=1,
        observed_generation=0,
        desired="running",
        status={},
        created_at=datetime(2026, 10, 23, tzinfo=UTC),
    )


def by_kind(objs):
    return {o["kind"]: o for o in objs}


def config_of(objs) -> dict:
    return yaml.safe_load(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])


def sts_of(objs) -> dict:
    return by_kind(objs)["StatefulSet"]


def container_of(objs) -> dict:
    return sts_of(objs)["spec"]["template"]["spec"]["containers"][0]


def golden(name: str, objs: list[dict]) -> None:
    path = GOLDEN / name
    if os.environ.get("UPDATE_GOLDEN"):
        path.write_text(yaml.safe_dump(objs, sort_keys=False))
    assert yaml.safe_load(path.read_text()) == objs


def test_golden_two_replicas_with_peers():
    session = make_session(
        replicas=2,
        env={"GITHUB_TOKEN": {"value": "x"}, "AAA": {"value": "1"}},
        resources={"requests": {"cpu": "500m"}, "limits": {"memory": "2Gi"}},
        any_mcp_config={"servers": {}},
        pvc_size="5Gi",
        model="opus",
        effort="high",
    )
    golden("session_two_peers.yaml", render.render_session(session, make_settings(), TOKENS))


def test_golden_single_without_peers():
    session = make_session(slug="solo", replicas=1, peers=False)
    objs = render.render_session(session, make_settings(), TOKENS)
    assert "peers" not in config_of(objs)
    golden("session_single.yaml", objs)


def test_rendered_ccw_config_validates(tmp_path, monkeypatch):
    for replicas in (3, 1):
        objs = render.render_session(
            make_session(replicas=replicas, env={"FOO": {"value": "bar"}}),
            make_settings(),
            TOKENS,
        )
        monkeypatch.setenv("CCW_AUTH_TOKEN", TOKENS.auth)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "oauth")
        monkeypatch.setenv("POD_NAME", "agent-alpha-0")
        path = tmp_path / "config.yaml"
        path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
        cfg = load_config(path)
        assert cfg.hooks.onStart
        assert cfg.peers.enabled is False
        assert cfg.claude.env.claude_autocompact_pct_override == 95


def test_all_objects_labelled():
    objs = render.render_session(make_session(), make_settings(), TOKENS)
    assert [o["kind"] for o in objs] == [
        "PersistentVolumeClaim",
        "Secret",
        "ConfigMap",
        "Service",
        "StatefulSet",
    ]
    for o in objs:
        assert o["metadata"]["labels"]["agents.szymonrichert.pl/session"] == "alpha"
        assert o["metadata"]["labels"]["app.kubernetes.io/managed-by"] == "agents-orchestrator"


def test_sessions_subpathexpr_per_pod():
    mounts = {
        m["mountPath"]: m
        for m in container_of(
            render.render_session(make_session(workdir="proj"), make_settings(), TOKENS)
        )["volumeMounts"]
    }
    assert mounts["/sessions"]["subPathExpr"] == "sessions/$(POD_NAME)"
    assert mounts["/workdir"]["subPath"] == "workdir"
    assert "subPathExpr" not in mounts["/workdir"]
    assert mounts["/workdir"]["name"] == mounts["/sessions"]["name"]


@pytest.mark.parametrize(("replicas", "hive"), [(3, True), (1, False)])
def test_peers_off_and_native_agent_messaging_denied_in_hives(replicas, hive):
    objs = render.render_session(make_session(replicas=replicas), make_settings(), TOKENS)
    cfg = config_of(objs)
    assert "peers" not in cfg
    env = {e["name"] for e in container_of(objs)["env"]}
    assert not env & {"CCW_PEER_URL", "CCW_PEER_TOKEN"}
    assert "CCW_PEER_TOKEN" not in by_kind(objs)["Secret"]["stringData"]
    deny = cfg["claude"]["permissions"]["deny"]
    assert ({"SendMessage", "ListAgents"} <= set(deny)) is hive
    extra = cfg["claude"]["env"].get("extra", {})
    assert (extra.get("CLAUDE_CODE_HARBOR_KITE") == "0") is hive


def test_pull_secret_and_oauth_secret_ref():
    pod = sts_of(render.render_session(make_session(), make_settings(), TOKENS))["spec"][
        "template"
    ]["spec"]
    assert pod["imagePullSecrets"] == [{"name": "regcred"}]
    env = {e["name"]: e for e in pod["containers"][0]["env"]}
    assert env["CLAUDE_CODE_OAUTH_TOKEN"]["valueFrom"]["secretKeyRef"] == {
        "name": "agents-orchestrator-claude",
        "key": "CLAUDE_CODE_OAUTH_TOKEN",
    }
    assert env["CCW_AUTH_TOKEN"]["valueFrom"]["secretKeyRef"] == {
        "name": "agent-alpha-ccw",
        "key": "CCW_AUTH_TOKEN",
    }
    assert env["POD_NAME"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.name"
    empty = sts_of(
        render.render_session(make_session(), make_settings(image_pull_secret=""), TOKENS)
    )
    assert "imagePullSecrets" not in empty["spec"]["template"]["spec"]
    custom = sts_of(
        render.render_session(make_session(), make_settings(claude_secret_name="mine"), TOKENS)
    )
    env = {e["name"]: e for e in custom["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["CLAUDE_CODE_OAUTH_TOKEN"]["valueFrom"]["secretKeyRef"]["name"] == "mine"


def test_any_mcp_server_entry():
    objs = render.render_session(make_session(), make_settings(), TOKENS)
    assert config_of(objs)["claude"]["mcp_servers"]["any-mcp"] == {
        "type": "stdio",
        "command": "/opt/any-mcp/bin/any-mcp",
        "args": ["--config", "/opt/any-mcp/etc/any-mcp.yaml"],
    }
    pod = sts_of(objs)["spec"]["template"]["spec"]
    vols = {v["name"]: v for v in pod["volumes"]}
    mount = next(
        m for m in pod["containers"][0]["volumeMounts"] if m["mountPath"] == "/opt/any-mcp"
    )
    assert vols[mount["name"]]["emptyDir"] == {}
    mise = next(m for m in pod["containers"][0]["volumeMounts"] if m["mountPath"] == "/opt/mise")
    assert vols[mise["name"]]["emptyDir"] == {}


def test_config_hash_rolls_pods():
    def hash_of(session, **kw):
        objs = render.render_session(session, make_settings(**kw), TOKENS)
        return sts_of(objs)["spec"]["template"]["metadata"]["annotations"][
            "agents.szymonrichert.pl/config-hash"
        ]

    base = hash_of(make_session())
    assert hash_of(make_session()) == base
    assert hash_of(make_session(any_mcp_config={"a": 1})) != base
    assert hash_of(make_session(model="opus")) != base
    assert hash_of(make_session(), any_mcp_ref="v9.9.9") != base


def test_config_hash_follows_plugin_sources():
    def hash_of(session, **kw):
        settings = make_settings(agent_api_url=AGENT_URL, **kw)
        objs = render.render_session(session, settings, TOKENS)
        return sts_of(objs)["spec"]["template"]["metadata"]["annotations"][render.HASH_ANNOTATION]

    base = hash_of(make_session())
    assert hash_of(make_session()) == base
    assert hash_of(make_session(), any_mcp_plugins_ref="v9.9.9") != base
    assert hash_of(make_session(), any_mcp_plugins_repo="https://git.example/a/b") != base
    tools = hash_of(make_session(any_mcp_sources=["github.com/acme/tools"]))
    assert tools != base
    assert hash_of(make_session(any_mcp_sources=["github.com/acme/tools?ref=v2"])) != tools


def test_all_objects_in_namespace():
    objs = render.render_session(
        make_session(replicas=2), make_settings(namespace="ns1", cluster_domain="k.local"), TOKENS
    )
    for o in objs:
        assert o["metadata"]["namespace"] == "ns1"
    assert sts_of(objs)["spec"]["serviceName"] == "agent-alpha"


def test_passthrough_env_lists_spec_env_names(tmp_path, monkeypatch):
    objs = render.render_session(
        make_session(env={"ZED": {"value": "1"}, "ALPHA": {"value": "2"}}), make_settings(), TOKENS
    )
    cfg = config_of(objs)
    assert cfg["claude"]["passthrough_env"] == sorted(["ALPHA", "ZED", *AGENT_ENV])
    env = {e["name"]: e.get("value") for e in container_of(objs)["env"]}
    assert env["ZED"] == "1" and env["ALPHA"] == "2"
    for k, v in {
        "CCW_AUTH_TOKEN": "t" * 20,
        "CLAUDE_CODE_OAUTH_TOKEN": "o",
        "POD_NAME": "p",
        "ORCH_AGENT_TOKEN": "g" * 20,
        "ORCH_AGENT_URL": "http://o:1",
        "ORCH_SESSION_ID": "c",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "c.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    assert load_config(path).claude.passthrough_env == sorted(["ALPHA", "ZED", *AGENT_ENV])


def test_workdir_path_matches_mount_and_session_workdir():
    spec = SessionSpec(workdir="proj")
    assert render.workdir_path(spec) == "/workdir/proj"
    mount = render.workdir_mount(spec)
    assert render.workdir_path(spec).startswith(mount["mountPath"] + "/")
    assert render.workdir_path(spec).removeprefix(mount["mountPath"] + "/") == spec.workdir
    objs = render.render_session(make_session(workdir="proj"), make_settings(), TOKENS)
    assert mount in container_of(objs)["volumeMounts"]
    assert mount["subPath"] == "workdir"


def test_every_object_name_uses_reserved_prefix():
    objs = render.render_session(make_session(slug="beta"), make_settings(), TOKENS)
    assert all(o["metadata"]["name"].startswith("agent-beta") for o in objs)
    names = labels.object_names("beta")
    assert set(names.values()) == {o["metadata"]["name"] for o in objs}
    assert labels.session_labels("beta") == {
        "agents.szymonrichert.pl/session": "beta",
        "app.kubernetes.io/managed-by": "agents-orchestrator",
    }
    assert labels.selector("beta") == {"matchLabels": labels.session_labels("beta")}


def test_on_start_hook_and_startup_probe():
    objs = render.render_session(
        make_session(), make_settings(on_start_timeout_seconds=600), TOKENS
    )
    assert config_of(objs)["hooks"]["onStart"] == [
        {
            "type": "command",
            "run": "sh /etc/ccw/on-start.sh",
            "blocking": True,
            "on_error": "allow",
            "timeout_seconds": 600,
        }
    ]
    assert "on-start.sh" in by_kind(objs)["ConfigMap"]["data"]
    c = container_of(objs)
    assert c["startupProbe"]["httpGet"]["path"] == "/healthz"
    assert c["startupProbe"]["periodSeconds"] == 5
    assert c["startupProbe"]["failureThreshold"] == 600 // 5 + 12
    assert c["livenessProbe"]["httpGet"]["path"] == "/healthz"
    assert c["readinessProbe"]["httpGet"]["path"] == "/readyz"
    odd = container_of(
        render.render_session(make_session(), make_settings(on_start_timeout_seconds=601), TOKENS)
    )
    assert odd["startupProbe"]["failureThreshold"] == 121 + 12


def _stub_bin(tmp_path: Path) -> tuple[Path, Path]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    root = tmp_path / "any-mcp"
    # the fake any-mcp logs its argv; `plugins install --config F` also logs F's content
    (tmp_path / "any-mcp.stub").write_text(
        f"""#!/bin/sh
echo "any-mcp $*" >> {log}
if [ "$1 $2 $3" = "plugins install --config" ]; then
  cat "$4" >> {log}
  echo >> {log}
fi
"""
    )
    python3 = bin_dir / "python3"
    python3.write_text(
        f"""#!/bin/sh
echo "python3 $*" >> {log}
if [ "$1 $2" = "-m venv" ]; then
  mkdir -p "$3/bin"
  printf '#!/bin/sh\\necho "pip $*" >> {log}\\n' > "$3/bin/pip"
  cp {tmp_path / "any-mcp.stub"} "$3/bin/any-mcp"
  chmod +x "$3/bin/pip" "$3/bin/any-mcp"
fi
"""
    )
    python3.chmod(python3.stat().st_mode | stat.S_IEXEC)
    return log, root


def _run(script: str, root: Path, tmp_path: Path) -> None:
    path = tmp_path / "on-start.sh"
    path.write_text(script.replace("/opt/any-mcp", str(root)))
    env = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin"}
    subprocess.run(["sh", str(path)], check=True, env=env, capture_output=True)


def test_on_start_script_installs_once_and_writes_json_config(tmp_path):
    settings = make_settings(any_mcp_ref="v0.1.0", any_mcp_repo="https://example.com/any-mcp")
    spec = SessionSpec(any_mcp_config={"name": "it's $HOME `x`", "n": [1, 2]})
    script = on_start.render_on_start(spec, settings)
    assert script.startswith("#!/bin/sh\n")
    assert "set -eu" in script
    log, root = _stub_bin(tmp_path)
    _run(script, root, tmp_path)
    calls = log.read_text()
    assert "pip install --no-cache-dir any-mcp @ git+https://example.com/any-mcp@v0.1.0" in calls
    assert calls.count("pip install") == 1
    assert "any-mcp --help" in calls
    assert (root / ".ref").read_text().strip() == "v0.1.0"
    assert json.loads((root / "etc" / "any-mcp.yaml").read_text()) == spec.any_mcp_config

    log.write_text("")
    spec2 = SessionSpec(any_mcp_config={"changed": True})
    _run(on_start.render_on_start(spec2, settings), root, tmp_path)
    calls = log.read_text()
    assert "pip install" not in calls and "-m venv" not in calls
    assert "any-mcp --help" in calls
    assert json.loads((root / "etc" / "any-mcp.yaml").read_text()) == {"changed": True}

    log.write_text("")
    _run(on_start.render_on_start(spec2, make_settings(any_mcp_ref="v0.2.0")), root, tmp_path)
    assert log.read_text().count("pip install") == 1
    assert (root / ".ref").read_text().strip() == "v0.2.0"


def test_on_start_installs_plugin_sources(tmp_path):
    """D7: after writing the config and before --help, on every run, not only on a new ref."""
    settings = make_settings(agent_api_url=AGENT_URL)
    spec = SessionSpec(replicas=2, any_mcp_sources=["github.com/acme/tools"])
    script = on_start.render_on_start(spec, settings, "alpha")
    install = "/opt/any-mcp/bin/any-mcp plugins install --config /opt/any-mcp/etc/any-mcp.yaml\n"
    assert script.count(install) == 1
    heredoc_end = script.index("\nANY_MCP_CONFIG_EOF\n")
    assert heredoc_end < script.index(install) < script.index("/opt/any-mcp/bin/any-mcp --help")

    log, root = _stub_bin(tmp_path)
    config = root / "etc" / "any-mcp.yaml"
    for run in range(2):
        log.write_text("")
        _run(script, root, tmp_path)
        lines = log.read_text().splitlines()
        assert ("pip install" in log.read_text()) is (run == 0)
        at = lines.index(f"any-mcp plugins install --config {config}")
        installed = json.loads("\n".join(lines[at + 1 : lines.index("any-mcp --help")]))
        assert installed == json.loads(config.read_text())
        assert {"name": "tools", "source": "github.com/acme/tools"} in installed["plugins"]
        assert lines[-1] == "any-mcp --help"


def test_on_start_config_sources(tmp_path):
    f = tmp_path / "mcp.yaml"
    f.write_text("a: 1\n")
    settings = make_settings(any_mcp_config_file=str(f))
    assert '"a": 1' in on_start.render_on_start(SessionSpec(), settings)
    spec = SessionSpec(any_mcp_config={"b": 2})
    assert '"b": 2' in on_start.render_on_start(spec, settings)
    assert "\n{}\n" in on_start.render_on_start(SessionSpec(), make_settings())


def test_on_start_refuses_delimiter_in_config(monkeypatch):
    monkeypatch.setattr(on_start, "DELIMITER", "}")
    with pytest.raises(ValueError, match="delimiter"):
        on_start.render_on_start(SessionSpec(any_mcp_config={"a": 1}), make_settings())


def test_ask_user_question_disabled():
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert cfg["sessions"]["ask_user_question"] == "deny"
    assert cfg["claude"]["permissions"]["deny"] == [
        "EnterPlanMode",
        "ExitPlanMode",
        "AskUserQuestion",
    ]
    assert cfg["sessions"]["max_sessions"] == 1
    assert cfg["sessions"]["resume_on_start"] is True
    assert cfg["sessions"]["idle_timeout_seconds"] == 0


def test_system_append_asks_in_writing_without_taskboard():
    # Rewritten for T-102: the ask-in-writing rule now holds only without a reachable taskboard.
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    text = cfg["prompts"]["system_append"]
    assert text == render.ASK_IN_WRITING_PROMPT
    low = text.lower()
    assert "numbered list" in low
    assert "recommended answer" in low
    assert '"yes"' in text
    assert "askuserquestion" in low


@pytest.mark.parametrize(
    "over",
    [
        {"taskboard_url": "http://tb", "taskboard_token": "t"},
        {"agent_api_url": "http://orch/agent"},
    ],
)
def test_system_append_asks_in_writing_with_only_half_the_gate(over):
    cfg = config_of(render.render_session(make_session(), make_settings(**over), TOKENS))
    room = "agent_api_url" in over
    rooms = f"\n\n{render.PROJECT_ROOM_PROMPT}\n\n{render.HIVE_ENVELOPE_PROMPT}"
    expected = render.ASK_IN_WRITING_PROMPT + (rooms if room else "")
    assert cfg["prompts"]["system_append"] == expected


def test_system_append_asks_via_decisions_with_taskboard():
    settings = make_settings(
        agent_api_url="http://orch/agent", taskboard_url="http://tb", taskboard_token="t"
    )
    cfg = config_of(render.render_session(make_session(), settings, TOKENS))
    text = cfg["prompts"]["system_append"]
    assert text == (
        f"{render.ASK_VIA_DECISIONS_PROMPT}\n\n{render.PROJECT_ROOM_PROMPT}"
        f"\n\n{render.HIVE_ENVELOPE_PROMPT}"
    )
    assert "orchestrator_decision_ask" in text
    assert "recommended" in text
    assert "askuserquestion" in text.lower()
    assert "reply, chat" in text
    assert "blocker" in text
    assert "same decision also asks the user for the fix" in text
    assert "withdraw that blocker" not in text
    assert "one decision per question" in text
    assert "reason" in text
    assert "superseded_by" in text
    assert "answered_elsewhere" in text
    assert "numbered list" not in text


DECIDING = {
    "agent_api_url": "http://orch/agent",
    "taskboard_url": "http://tb",
    "taskboard_token": "t",
}


@pytest.mark.parametrize("superleader", [False, True])
def test_system_append_of_a_chat_session_asks_in_chat(superleader):
    session = make_session(questions="chat", session_messaging=superleader or None)
    cfg = config_of(render.render_session(session, make_settings(**DECIDING), TOKENS))
    text = cfg["prompts"]["system_append"]
    assert text.startswith(render.ASK_IN_CHAT_PROMPT)
    assert render.ASK_VIA_DECISIONS_PROMPT not in text
    assert (render.ASK_IN_CHAT_SUPERLEADER_PROMPT in text) is superleader
    if superleader:
        assert "never relays approvals" in text
        assert "N approvals open" in text


@pytest.mark.parametrize("questions", [None, "links"])
def test_system_append_asks_via_decisions_with_the_relay_flag_and_no_taskboard_url(questions):
    settings = make_settings(agent_api_url="http://orch/agent", taskboard_relay=True)
    session = make_session(questions=questions)
    cfg = config_of(render.render_session(session, settings, TOKENS))
    assert cfg["prompts"]["system_append"].startswith(render.ASK_VIA_DECISIONS_PROMPT)


@pytest.mark.parametrize("superleader", [False, True])
def test_system_append_of_a_tasks_session_asks_via_decisions(superleader):
    session = make_session(questions="tasks", session_messaging=superleader or None)
    cfg = config_of(render.render_session(session, make_settings(**DECIDING), TOKENS))
    text = cfg["prompts"]["system_append"]
    assert text.startswith(render.ASK_VIA_DECISIONS_PROMPT)
    assert ("view open_decisions; relay only open ones" in text) is superleader


@pytest.mark.parametrize("over", [{}, DECIDING])
@pytest.mark.parametrize("superleader", [False, True])
def test_system_append_of_a_links_session_sends_bare_links(over, superleader):
    session = make_session(questions="links", session_messaging=superleader or None)
    text = config_of(render.render_session(session, make_settings(**over), TOKENS))["prompts"][
        "system_append"
    ]
    assert render.ASK_IN_WRITING_PROMPT not in text
    assert text.startswith(render.ASK_VIA_DECISIONS_PROMPT)
    assert render.LINKS_ONLY_PROMPT in text
    assert "No counts, no summaries" in text and "bare list of links" in text
    assert (render.RELAY_OPEN_ONLY_PROMPT in text) is superleader


@pytest.mark.parametrize(
    ("prompt", "sentence"),
    [
        ("ASK_VIA_DECISIONS_PROMPT", "Web-UI links go only to the owner's DM"),
        ("ASK_IN_CHAT_PROMPT", "Never write a web UI link in chat"),
    ],
)
def test_ask_prompts_keep_web_ui_links_out_of_shared_rooms(prompt, sentence):
    text = getattr(render, prompt)
    assert sentence in text and "may link to the task" not in text
    assert "web UI links to their tasks" not in render.ASK_IN_CHAT_SUPERLEADER_PROMPT


def test_shutdown_below_grace_and_resources():
    objs = render.render_session(
        make_session(resources={"limits": {"cpu": "1"}}),
        make_settings(agent_termination_grace_seconds=480),
        TOKENS,
    )
    pod = sts_of(objs)["spec"]["template"]["spec"]
    assert pod["terminationGracePeriodSeconds"] == 480
    assert config_of(objs)["limits"]["shutdown_timeout_seconds"] < 480
    assert pod["containers"][0]["resources"] == {"limits": {"cpu": "1"}}
    assert pod["securityContext"] == {
        "runAsUser": 1000,
        "fsGroup": 1000,
        "fsGroupChangePolicy": "OnRootMismatch",
    }


def test_render_is_pure():
    session = make_session(replicas=2)
    a = render.render_session(session, make_settings(), TOKENS)
    assert render.render_session(session, make_settings(), TOKENS) == copy.deepcopy(a)


def test_render_keeps_spec_resources_unchanged():
    c = container_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert "resources" not in c
    spec = {"resources": {"requests": {"cpu": "2"}, "limits": {"memory": "2Gi"}}}
    c = container_of(render.render_session(make_session(**spec), make_settings(), TOKENS))
    assert c["resources"] == {"requests": {"cpu": "2"}, "limits": {"memory": "2Gi"}}


def test_agent_credential_env():
    session = make_session()
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    assert by_kind(objs)["Secret"]["stringData"]["ORCH_AGENT_TOKEN"] == TOKENS.agent
    env = {e["name"]: e for e in container_of(objs)["env"]}
    assert env["ORCH_AGENT_TOKEN"]["valueFrom"]["secretKeyRef"] == {
        "name": "agent-alpha-ccw",
        "key": "ORCH_AGENT_TOKEN",
    }
    assert env["ORCH_SESSION_ID"]["value"] == str(session.id)
    assert env["ORCH_AGENT_URL"]["value"] == AGENT_URL


def test_agent_env_session_id():
    """Agent pods get ORCH_SESSION_ID, pass it to any-mcp, and send it as X-Orch-Session."""
    session = make_session(replicas=2)
    objs = _render(session)
    env = {e["name"]: e for e in container_of(objs)["env"]}
    assert {k for k in env if k.startswith("ORCH_")} == {
        "ORCH_AGENT_TOKEN",
        "ORCH_AGENT_URL",
        "ORCH_SESSION_ID",
    }
    assert env["ORCH_SESSION_ID"] == {"name": "ORCH_SESSION_ID", "value": str(session.id)}
    cfg = config_of(objs)
    assert cfg["claude"]["passthrough_env"] == AGENT_ENV
    assert cfg["hooks"]["onAgentToolCall"][0]["headers"] == {
        "Authorization": "Bearer ${ORCH_AGENT_TOKEN}",
        "X-Orch-Session": "${ORCH_SESSION_ID}",
    }


def test_passthrough_includes_agent_env():
    objs = render.render_session(
        make_session(env={"ZED": {"value": "1"}}), make_settings(agent_api_url=AGENT_URL), TOKENS
    )
    assert config_of(objs)["claude"]["passthrough_env"] == sorted(["ZED", *AGENT_ENV])
    solo = render.render_session(
        make_session(replicas=1), make_settings(agent_api_url=AGENT_URL), TOKENS
    )
    assert "ORCH_AGENT_TOKEN" in config_of(solo)["claude"]["passthrough_env"]


def test_no_agent_url_omits_env():
    objs = render.render_session(make_session(), make_settings(), TOKENS)
    names = [e["name"] for e in container_of(objs)["env"]]
    assert "ORCH_AGENT_URL" not in names
    assert "ORCH_AGENT_TOKEN" in names and "ORCH_SESSION_ID" in names
    assert "ORCH_AGENT_URL" in config_of(objs)["claude"]["passthrough_env"]


def test_agent_token_is_pod_env_and_passed_through():
    """The token is plain pod env, readable by every process in the pod (Bash included)."""
    objs = render.render_session(make_session(), make_settings(agent_api_url=AGENT_URL), TOKENS)
    env = {e["name"]: e for e in container_of(objs)["env"]}
    assert "ORCH_AGENT_TOKEN" in env
    assert "ORCH_AGENT_TOKEN" in config_of(objs)["claude"]["passthrough_env"]


def _render(session, **settings):
    return render.render_session(
        session, make_settings(agent_api_url=AGENT_URL, **settings), TOKENS
    )


def test_alone_session_no_hive_config():
    cfg = config_of(_render(make_session(replicas=1, static=True)))
    assert not cfg.get("peers", {}).get("enabled")
    assert "onAgentToolCall" not in cfg["hooks"]
    cfg = config_of(_render(make_session(replicas=3, max_replicas=3, peers=False)))
    assert not cfg.get("peers", {}).get("enabled")
    assert cfg["notes"]["enabled"] is True


def test_notes_enabled_for_solo_session():
    cfg = config_of(_render(make_session(replicas=1, static=True)))
    assert cfg["notes"] == {"enabled": True, "frame_line": handoff_texts.NOTES_FRAME_LINE}


def test_notes_frame_line_only_for_default_image():
    other = make_session(image="harbor.example/containers/ccw:0.14.0")
    settings = make_settings(agent_images=["harbor.example/containers/ccw:0.14.0"])
    cfg = config_of(render.render_session(other, settings, TOKENS))
    assert cfg["notes"] == {"enabled": True}


def test_run_marker_pattern_only_for_default_image():
    assert _guard_cfg()["sessions"]["trailing_marker_pattern"] == handoff_texts.RUN_MARKER_PATTERN
    other = make_session(image="harbor.example/containers/ccw:0.14.0")
    settings = make_settings(agent_images=["harbor.example/containers/ccw:0.14.0"])
    cfg = config_of(render.render_session(other, settings, TOKENS))
    assert "trailing_marker_pattern" not in cfg["sessions"]


def test_run_marker_pattern_matches_agents_common_marker():
    import re

    pattern = re.compile(handoff_texts.RUN_MARKER_PATTERN)
    assert pattern.fullmatch("<!-- agents-webhook:42 -->")
    assert pattern.fullmatch("<!-- agents-schedule:abc-1 -->")
    assert not pattern.fullmatch("<!-- other:42 -->")


def test_hive_session_config():
    cfg = config_of(_render(make_session(replicas=2)))
    assert cfg["notes"]["enabled"] is True
    assert cfg["hooks"]["onAgentToolCall"] == [
        {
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
    ]
    no_url = render.render_session(make_session(replicas=2), make_settings(), TOKENS)
    assert "onAgentToolCall" not in config_of(no_url)["hooks"]


def test_main_agent_only_tools_rendered():
    for session in (make_session(replicas=1, static=True), make_session(replicas=3)):
        cfg = config_of(_render(session))
        assert cfg["claude"]["main_agent_only_tools"] == ["mcp__any-mcp__orchestrator_*"]


@pytest.mark.parametrize(
    "low,high",
    [
        ({"replicas": 1}, {"replicas": 3}),
        ({"replicas": 2}, {"replicas": 4}),
        ({"replicas": 2, "init_scripts": ["echo a"]}, {"replicas": 2, "init_scripts": ["b", "c"]}),
    ],
)
def test_runtime_fields_change_only_statefulset_replicas(low, high):
    a = _render(make_session(max_replicas=4, **low))
    b = _render(make_session(max_replicas=4, **high))
    assert sts_of(a)["spec"]["replicas"] == low["replicas"]
    assert sts_of(b)["spec"]["replicas"] == high["replicas"]
    for objs in (a, b):
        sts_of(objs)["spec"]["replicas"] = 0
    assert a == b


def test_init_scripts_never_rendered():
    a = _render(make_session(init_scripts=["echo a"]))
    b = _render(make_session(init_scripts=["echo b", "echo c"]))
    c = _render(make_session())
    assert a == b == c


def _on_start_plugins(session) -> list[str]:
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    script = by_kind(objs)["ConfigMap"]["data"]["on-start.sh"]
    body = script.split("<<'ANY_MCP_CONFIG_EOF'\n")[1].split("\nANY_MCP_CONFIG_EOF")[0]
    return [p["name"] for p in json.loads(body).get("plugins", [])]


def test_on_start_orchestrator_entry_for_every_session():
    """D11: the session tools are rendered for every session, alone sessions included."""
    assert _on_start_plugins(make_session(replicas=2)) == ["orchestrator"]
    assert _on_start_plugins(make_session(replicas=1)) == ["orchestrator"]
    assert _on_start_plugins(make_session(replicas=1, static=True)) == ["orchestrator"]


def _on_start_body(session) -> tuple[str, dict]:
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    script = by_kind(objs)["ConfigMap"]["data"]["on-start.sh"]
    body = script.split("<<'ANY_MCP_CONFIG_EOF'\n")[1].split("\nANY_MCP_CONFIG_EOF")[0]
    return script, json.loads(body)


def _allow(session) -> list[str]:
    plugins = _on_start_body(session)[1].get("plugins", [])
    return plugins[0]["allow"] if plugins else []


@pytest.mark.parametrize(
    "spec,scalable",
    [
        ({"replicas": 1}, False),
        ({"replicas": 1, "static": True}, False),
        ({"replicas": 3, "static": True}, False),
        ({"replicas": 1, "max_replicas": 4}, True),
        ({"replicas": 4, "max_replicas": 4}, True),
    ],
)
def test_scale_tool_allowed_only_when_scalable(spec, scalable):
    assert ("scale" in _allow(make_session(**spec))) is scalable


def test_scale_allow_independent_of_replicas():
    low = _on_start_body(make_session(replicas=1, max_replicas=4))
    high = _on_start_body(make_session(replicas=4, max_replicas=4))
    assert low == high
    assert "scale" in low[1]["plugins"][0]["allow"]


FULL_WRAPPER = {
    "hooks": {
        "onStart": [{"type": "command", "run": "echo user-start"}],
        "onAgentToolCall": [{"type": "command", "run": "echo user-tool", "matcher": "^Bash$"}],
        "onStop": [{"type": "command", "run": "echo stop $HOME", "env": {"FOO": "x"}}],
        "onTick": [{"type": "webhook", "url": "https://h.example/t", "interval_seconds": 30}],
    },
    "auto_compact": {"idle_seconds": 120, "instructions": "keep notes", "min_context_tokens": 1000},
    "system_append": "Be terse.",
    "permissions": {"allow": ["Bash(ls:*)"], "deny": ["ExitPlanMode", "WebFetch"]},
    "mcp_servers": {
        "docs": {"type": "http", "url": "https://mcp.example/x", "headers": {"X-A": "b"}},
        "loc": {"type": "stdio", "command": "/bin/true", "args": ["-x"], "env": {"A": "b"}},
    },
    "plugins": {
        "marketplaces": [{"name": "mine", "source": "github:me/market"}],
        "install": [{"plugin": "tool@mine", "scope": "user", "required": False}],
    },
    "turn_stall_seconds": 90,
    "max_restarts": 3,
    "restart_continue_prompt": "continue please",
    "turn_max_seconds": 600,
    "agent_commands": ["compact", "context"],
}


def wrapper_cfg(wrapper, **spec) -> dict:
    session = make_session(wrapper=wrapper, max_replicas=2, replicas=2, **spec)
    return config_of(render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS))


def test_wrapper_system_append_follows_decisions_prompt():
    session = make_session(wrapper={"system_append": "Be terse."})
    settings = make_settings(
        agent_api_url=AGENT_URL, taskboard_url="http://tb", taskboard_token="t"
    )
    cfg = config_of(render.render_session(session, settings, TOKENS))
    assert cfg["prompts"]["system_append"] == (
        f"{render.ASK_VIA_DECISIONS_PROMPT}\n\n{render.PROJECT_ROOM_PROMPT}"
        f"\n\n{render.HIVE_ENVELOPE_PROMPT}\n\nBe terse."
    )


def test_wrapper_settings_keep_reserved_entries():
    cfg = wrapper_cfg(FULL_WRAPPER)
    start = cfg["hooks"]["onStart"]
    assert start[0]["run"] == "sh /etc/ccw/on-start.sh"
    assert [h["run"] for h in start[1:]] == ["echo user-start"]
    tool = cfg["hooks"]["onAgentToolCall"]
    assert tool[0]["url"].endswith("/agent/v1/locks/check")
    assert tool[1]["run"] == "echo user-tool"
    assert cfg["claude"]["permissions"]["deny"] == [
        "EnterPlanMode",
        "ExitPlanMode",
        "AskUserQuestion",
        *render.HIVE_DENY,
        "WebFetch",
    ]
    assert list(cfg["claude"]["mcp_servers"]) == ["any-mcp", "docs", "loc"]
    assert cfg["prompts"]["system_append"] == (
        f"{render.ASK_IN_WRITING_PROMPT}\n\n{render.PROJECT_ROOM_PROMPT}"
        f"\n\n{render.HIVE_ENVELOPE_PROMPT}\n\n{render.HIVE_AGENT_SEND_PROMPT}\n\nBe terse."
    )


def test_user_strings_escaped_against_interpolation():
    from claude_code_wrapper.interpolation import interpolate

    lit = "${CLAUDE_CODE_OAUTH_TOKEN}"
    wrapper = {
        "hooks": {
            "onStop": [
                {"type": "webhook", "url": f"https://h.example/{lit}", "headers": {"X": lit}},
                {"type": "command", "run": f"echo {lit} $HOME"},
            ]
        },
        "auto_compact": {"idle_seconds": 10, "instructions": lit},
        "system_append": lit,
    }
    cfg = wrapper_cfg(wrapper)
    hooks = cfg["hooks"]["onStop"][1:]  # the rendered envelope hook comes first
    assert hooks[0]["url"] == "https://h.example/$${CLAUDE_CODE_OAUTH_TOKEN}"
    assert hooks[0]["headers"]["X"] == "$${CLAUDE_CODE_OAUTH_TOKEN}"
    assert hooks[1]["run"] == "echo $${CLAUDE_CODE_OAUTH_TOKEN} $$HOME"
    assert cfg["sessions"]["auto_compact"]["instructions"] == "$${CLAUDE_CODE_OAUTH_TOKEN}"
    env = {"CLAUDE_CODE_OAUTH_TOKEN": "secret"}
    out = interpolate(cfg["hooks"]["onStop"][1:], env)
    assert out[0]["url"] == f"https://h.example/{lit}"
    assert out[0]["headers"]["X"] == lit
    assert out[1]["run"] == f"echo {lit} $HOME"
    assert interpolate(cfg["sessions"]["auto_compact"], env)["instructions"] == lit
    assert interpolate(cfg["prompts"]["system_append"], env).endswith("\n\n" + lit)
    # rendered orchestrator values stay interpolable
    assert cfg["server"]["auth_token"] == "${CCW_AUTH_TOKEN}"
    assert cfg["hooks"]["onAgentToolCall"][0]["headers"]["Authorization"] == (
        "Bearer ${ORCH_AGENT_TOKEN}"
    )


def test_wrapper_settings_mapped():
    cfg = wrapper_cfg(FULL_WRAPPER)
    s = cfg["sessions"]
    assert s["auto_compact"] == FULL_WRAPPER["auto_compact"]
    assert s["turn_stall_seconds"] == 90
    assert s["max_restarts"] == 3
    assert s["restart_continue_prompt"] == "continue please"
    assert s["commands"] == {
        "client": ["compact", "clear", "reload-skills"],
        "agent": ["compact", "context"],
        "permission_hold_seconds": 1800,
        "dialog_auto_dismiss_seconds": 300,
    }
    assert (s["max_sessions"], s["resume_on_start"], s["idle_timeout_seconds"]) == (1, True, 0)
    assert s["ask_user_question"] == "deny"
    assert cfg["limits"]["turn_max_seconds"] == 600
    assert cfg["plugins"]["install"][0]["plugin"] == "tool@mine"
    assert cfg["plugins"]["marketplaces"][0]["name"] == "mine"
    assert cfg["claude"]["permissions"]["allow"] == ["Bash(ls:*)"]
    assert cfg["hooks"]["onStop"][1]["run"] == "echo stop $$HOME"
    assert cfg["hooks"]["onTick"][0]["interval_seconds"] == 30
    assert "docs" in cfg["claude"]["mcp_servers"]


def test_rendered_wrapper_settings_validate(tmp_path, monkeypatch):
    session = make_session(wrapper=FULL_WRAPPER, max_replicas=2, replicas=2)
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    for k, v in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
        "ORCH_AGENT_TOKEN": "t",
        "ORCH_AGENT_URL": AGENT_URL,
        "ORCH_SESSION_ID": "c",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    cfg = load_config(path)
    assert cfg.sessions.auto_compact.idle_seconds == 120
    assert cfg.hooks.onStart[1].run == "echo user-start"


def test_no_wrapper_block_renders_unchanged():
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert cfg["hooks"] == {"onStart": [cfg["hooks"]["onStart"][0]]}
    assert cfg["sessions"].pop("trailing_marker_pattern") == handoff_texts.RUN_MARKER_PATTERN
    assert cfg["sessions"] == {
        "max_sessions": 1,
        "resume_on_start": True,
        "idle_timeout_seconds": 0,
        "ask_user_question": "deny",
        "restart_continue_prompt": "Claude was restarted. Continue the task where you left off.",
        "interrupt_settle_seconds": 20,
        "commands": {
            "client": ["compact", "clear", "reload-skills"],
            "permission_hold_seconds": 1800,
            "dialog_auto_dismiss_seconds": 300,
        },
    }
    assert cfg["claude"]["permissions"] == {
        "deny": ["EnterPlanMode", "ExitPlanMode", "AskUserQuestion"]
    }
    assert list(cfg["claude"]["mcp_servers"]) == ["any-mcp"]
    assert cfg["prompts"] == {"system_append": render.ASK_IN_WRITING_PROMPT}
    assert set(cfg["limits"]) == {"shutdown_timeout_seconds"}
    assert "plugins" not in cfg


def test_default_restart_continue_prompt_rendered(tmp_path, monkeypatch):
    default = "Claude was restarted. Continue the task where you left off."
    assert make_settings().default_restart_continue_prompt == default
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert cfg["sessions"]["restart_continue_prompt"] == default
    custom = make_settings(default_restart_continue_prompt="Resume ${HOME} now.")
    objs = render.render_session(make_session(), custom, TOKENS)
    assert config_of(objs)["sessions"]["restart_continue_prompt"] == "Resume $${HOME} now."
    for k, v in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
        "HOME": "/root",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    assert load_config(path).sessions.restart_continue_prompt == "Resume ${HOME} now."


def test_spec_restart_continue_prompt_overrides_default():
    settings = make_settings(default_restart_continue_prompt="operator default")
    for prompt in ("continue please", ""):
        session = make_session(wrapper={"restart_continue_prompt": prompt})
        cfg = config_of(render.render_session(session, settings, TOKENS))
        assert cfg["sessions"]["restart_continue_prompt"] == prompt


def test_hive_with_agent_commands_validates(tmp_path, monkeypatch):
    wrapper = {
        "agent_commands": ["compact"],
        "mcp_servers": {"docs": FULL_WRAPPER["mcp_servers"]["docs"]},
    }
    session = make_session(wrapper=wrapper, max_replicas=2, replicas=2)
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    for k, v in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
        "ORCH_AGENT_TOKEN": "t",
        "ORCH_AGENT_URL": AGENT_URL,
        "ORCH_SESSION_ID": "c",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    commands = load_config(path).sessions.commands
    assert commands.agent == ["compact"]
    assert commands.client == ["compact", "clear", "reload-skills"]


def test_client_commands_rendered_without_agent_commands():
    # the orchestrator's own `compact` and `clear` commands need the client allowlist
    cfg = wrapper_cfg({})
    assert cfg["sessions"]["commands"] == {
        "client": ["compact", "clear", "reload-skills"],
        "permission_hold_seconds": 1800,
        "dialog_auto_dismiss_seconds": 300,
    }


def test_interrupt_settle_comes_from_the_orchestrator_setting():
    # The interrupt send timeout is derived from this value, so the wrapper must run with it.
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert cfg["sessions"]["interrupt_settle_seconds"] == 20
    settings = make_settings(wrapper_interrupt_settle_seconds=7)
    cfg = config_of(render.render_session(make_session(), settings, TOKENS))
    assert cfg["sessions"]["interrupt_settle_seconds"] == 7


def _hash_of(session) -> str:
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    return sts_of(objs)["spec"]["template"]["metadata"]["annotations"][render.HASH_ANNOTATION]


def test_permission_mode_none_renders_no_key():
    assert "permission_mode" not in wrapper_cfg({"turn_max_seconds": 5})["claude"]
    assert (
        "permission_mode"
        not in config_of(render.render_session(make_session(), make_settings(), TOKENS))["claude"]
    )


@pytest.mark.parametrize("mode", ["auto", "bypassPermissions"])
def test_permission_mode_rendered(mode, tmp_path, monkeypatch):
    cfg = wrapper_cfg({"permission_mode": mode})
    assert cfg["claude"]["permission_mode"] == mode
    session = make_session(wrapper={"permission_mode": mode})
    objs = render.render_session(session, make_settings(), TOKENS)
    for k, v in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    assert load_config(path).claude.permission_mode == mode


def test_permission_mode_changes_config_hash():
    none = _hash_of(make_session())
    auto = _hash_of(make_session(wrapper={"permission_mode": "auto"}))
    bypass = _hash_of(make_session(wrapper={"permission_mode": "bypassPermissions"}))
    assert len({none, auto, bypass}) == 3
    assert auto == _hash_of(make_session(wrapper={"permission_mode": "auto"}))


def test_permission_mode_shared_by_hive_members():
    session = make_session(wrapper={"permission_mode": "auto"}, max_replicas=3, replicas=3)
    objs = render.render_session(session, make_settings(agent_api_url=AGENT_URL), TOKENS)
    assert sts_of(objs)["spec"]["replicas"] == 3
    assert [o["kind"] for o in objs].count("ConfigMap") == 1
    assert config_of(objs)["claude"]["permission_mode"] == "auto"


def test_dialog_settings_rendered():
    settings = make_settings(
        wrapper_permission_hold_seconds=60, wrapper_dialog_auto_dismiss_seconds=5
    )
    cfg = config_of(render.render_session(make_session(), settings, TOKENS))
    assert cfg["sessions"]["commands"]["permission_hold_seconds"] == 60
    assert cfg["sessions"]["commands"]["dialog_auto_dismiss_seconds"] == 5


def test_system_append_has_room_prompt():
    settings = make_settings(agent_api_url=AGENT_URL)
    regular = config_of(render.render_session(make_session(), settings, TOKENS))
    assert render.PROJECT_ROOM_PROMPT in regular["prompts"]["system_append"]
    assert render.SUPERLEADER_ROOM_PROMPT not in regular["prompts"]["system_append"]
    leader = make_session(session_messaging=True)
    sl = config_of(render.render_session(leader, settings, TOKENS))
    assert render.SUPERLEADER_ROOM_PROMPT in sl["prompts"]["system_append"]
    assert render.PROJECT_ROOM_PROMPT not in sl["prompts"]["system_append"]
    brief_rule = "A brief to another session names only projects and tasks in that session's own"
    assert brief_rule in sl["prompts"]["system_append"]
    assert brief_rule not in regular["prompts"]["system_append"]


def test_system_append_tells_to_save_a_volume_only_with_backup_on():
    settings = make_settings(agent_api_url=AGENT_URL)
    vid = "11111111-1111-4111-8111-111111111111"

    def prompt(backup_restore):
        spec = {"volumes": [{"volume": vid, "mode": "rw", "backup_restore": backup_restore}]}
        cfg = config_of(render.render_session(make_session(**spec), settings, TOKENS))
        return cfg["prompts"]["system_append"]

    assert render.VOLUME_SAVE_PROMPT in prompt(True)
    assert render.VOLUME_SAVE_PROMPT not in prompt(False)


def test_room_prompt_absent_without_agent_api():
    cfg = config_of(render.render_session(make_session(), make_settings(agent_api_url=""), TOKENS))
    text = cfg["prompts"]["system_append"]
    assert render.PROJECT_ROOM_PROMPT not in text
    assert render.SUPERLEADER_ROOM_PROMPT not in text


def test_pod_grace_420():
    objs = render.render_session(make_session(), make_settings(), TOKENS)
    assert sts_of(objs)["spec"]["template"]["spec"]["terminationGracePeriodSeconds"] == 420


def test_shutdown_timeout_is_stop_seconds():
    objs = render.render_session(
        make_session(), make_settings(agent_shutdown_stop_seconds=90), TOKENS
    )
    assert config_of(objs)["limits"]["shutdown_timeout_seconds"] == 90
    objs = render.render_session(
        make_session(), make_settings(agent_shutdown_stop_seconds=60), TOKENS
    )
    assert config_of(objs)["limits"]["shutdown_timeout_seconds"] == 60


def test_shutdown_handoff_block_rendered_and_valid(tmp_path, monkeypatch):
    for spec in ({}, {"replicas": 3, "peers": True}):
        objs = render.render_session(make_session(**spec), make_settings(), TOKENS)
        block = config_of(objs)["shutdown"]["handoff"]
        assert block == {
            "enabled": True,
            "notice_seconds": 120,
            "handoff_seconds": 180,
            "idle_proceed_seconds": 60,
            "notice_prompt": handoff_texts.SHUTDOWN_NOTICE,
            "handoff_prompt": handoff_texts.SHUTDOWN_REQUEST,
        }
        path = tmp_path / "config.yaml"
        path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
        monkeypatch.setenv("CCW_AUTH_TOKEN", TOKENS.auth)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "oauth")
        monkeypatch.setenv("POD_NAME", "agent-alpha-0")
        cfg = load_config(path)
        assert cfg.shutdown.handoff.enabled is True


def test_shutdown_idle_proceed_rendered_from_new_setting():
    objs = render.render_session(
        make_session(), make_settings(agent_shutdown_idle_proceed_seconds=7), TOKENS
    )
    assert config_of(objs)["shutdown"]["handoff"]["idle_proceed_seconds"] == 7
    assert "handover_idle_proceed_seconds" not in type(make_settings()).model_fields


def test_shutdown_handoff_omitted_for_custom_image():
    objs = render.render_session(make_session(image="other/wrapper:0.8.0"), make_settings(), TOKENS)
    assert "shutdown" not in config_of(objs)


def test_shutdown_notice_text_names_no_time():
    text = handoff_texts.SHUTDOWN_NOTICE
    assert "minute" not in text
    assert "You will be asked for a handoff next." in text


def _guard_cfg(**spec) -> dict:
    return config_of(render.render_session(make_session(**spec), make_settings(), TOKENS))


def test_guard_section_rendered_on_default_image():
    assert _guard_cfg()["guard"] == {
        "max_stop_continuations": 25,
        "max_agent_spawns": 300,
        "tool_failure_repeats": 3,
    }


def test_guard_section_from_preset():
    cfg = _guard_cfg(runaway={"max_stop_continuations": 5, "max_agent_spawns": 0})
    assert cfg["guard"] == {
        "max_stop_continuations": 5,
        "max_agent_spawns": 0,
        "tool_failure_repeats": 3,
    }


def test_no_guard_section_on_custom_image():
    cfg = _guard_cfg(image="harbor.szymonrichert.pl/containers/claude-code-wrapper:0.14.0")
    assert "guard" not in cfg


def test_subagent_env_only_when_set():
    env = _guard_cfg()["claude"]["env"]
    assert "claude_code_max_concurrent_subagents" not in env
    assert "claude_code_max_subagent_spawn_depth" not in env
    env = _guard_cfg(runaway={"max_concurrent_subagents": 8, "max_subagent_spawn_depth": 1})[
        "claude"
    ]["env"]
    assert env["claude_code_max_concurrent_subagents"] == 8
    assert env["claude_code_max_subagent_spawn_depth"] == 1
    env = _guard_cfg(runaway={"max_concurrent_subagents": 0})["claude"]["env"]
    assert "claude_code_max_concurrent_subagents" not in env


def test_rendered_guard_config_loads_in_wrapper(tmp_path, monkeypatch):
    objs = render.render_session(
        make_session(runaway={"max_concurrent_subagents": 8, "max_subagent_spawn_depth": 1}),
        make_settings(),
        TOKENS,
    )
    for k, v in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
    }.items():
        monkeypatch.setenv(k, v)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    cfg = load_config(path)
    assert cfg.guard.max_stop_continuations == 25
    assert cfg.claude.env.claude_code_max_subagent_spawn_depth == 1


def test_ask_prompt_routes_permissions_to_approvals():
    text = render.ASK_VIA_DECISIONS_PROMPT
    assert "orchestrator_approval_ask" in text
    assert "Never list approvals" in text and "never relay the user's answer" in text


def test_render_pressure_only_for_default_image():
    pressure = {
        "enabled": True,
        "head": handoff_texts.PRESSURE_HEAD,
        "max_text_chars": handoff_texts.STEERING_MAX_CHARS,
    }
    assert _guard_cfg()["pressure"] == pressure
    assert _guard_cfg(image=IMAGE)["pressure"] == pressure
    assert "pressure" not in _guard_cfg(image="harbor.example/containers/ccw:0.14.0")


def test_rendered_pressure_limit_admits_the_longest_policy_the_orchestrator_builds():
    """The wrapper refuses a policy with any text over its `pressure.max_text_chars`: the limit
    rendered into the pod must admit a policy built from a row at the caps."""
    now = datetime.now(UTC)
    row = Handoff(
        id=1, session_id=uuid.uuid4(), agent_id=uuid.uuid4(), trigger="limit", phase="submitted",
        level=3, profile="chat", handoff=None, handoff_text="h" * 20_000, rejects=0,
        reject_reasons=[], gate_blocks=0, submitted_at=None, escalated_at=None,
        nudged_level=0, l2_tokens_at=None, submit_tokens=None, progress_at=now,
        inflight={"background_tasks": [{"id": "b", "description": "d" * 20_000}]},
        stuck_reported_at=None, leadership_request_id=None,
        successor_agent_id=None, delivered_at=None, discuss_since=None, clear_command_id=None,
        clear_attempts=0, cleared_at=None, return_message_id=None, created_at=now, closed_at=None,
        close_reason=None,
    )  # fmt: skip
    extras = pressure_policy.PolicyExtras(
        compact_instructions=handoff_texts.compact_instructions(
            row, ["T-1"], "chat", todo=["x" * 20_000]
        ),
        reinject_text=handoff_texts.reinject_text(row, ["T-1"], ["x" * 20_000], "chat"),
    )
    lv = pressure_levels.levels({}, 20_000, make_settings())
    body = pressure_policy.build(lv, None, True, "chat", row, hive=True, version=1, extras=extras)
    longest = PressurePolicy.model_validate(body).max_text_len()
    assert longest > 4000  # the wrapper default would refuse it
    assert longest == handoff_texts.STEERING_MAX_CHARS  # the maximal row hits the cap
    assert longest <= _guard_cfg()["pressure"]["max_text_chars"]


def test_rendered_pressure_limit_admits_returning_resume_and_suffixed_level_texts():
    """The resume text of a returning row at the item cap and every level text with the
    window_unknown, waiting_on and resubmit suffixes also fit the rendered limit."""
    now = datetime.now(UTC)
    row = Handoff(
        id=1, session_id=uuid.uuid4(), agent_id=uuid.uuid4(), trigger="limit", phase="returning",
        level=3, profile="chat", handoff={"next": ["n" * HANDOFF_ITEM_MAX_CHARS]},
        handoff_text="h", rejects=0, reject_reasons=[], gate_blocks=0, submitted_at=None,
        escalated_at=None, nudged_level=0, l2_tokens_at=None, submit_tokens=None,
        progress_at=now, inflight=None,
        stuck_reported_at=None, leadership_request_id=None, successor_agent_id=None,
        delivered_at=None, discuss_since=None, clear_command_id=None, clear_attempts=0,
        cleared_at=None, return_message_id=None, created_at=now, closed_at=None,
        close_reason=None,
    )  # fmt: skip
    limit = _guard_cfg()["pressure"]["max_text_chars"]
    resume = handoff_texts.resume_text(
        ["T-" + "1" * 50] * 20,
        row.handoff["next"][0],
        scratch_paths=["/p" * 100] * 20,
    )
    waiting = {"waiting_on": ["w" * 200] * 20}
    cases = (  # (phase, inflight, extras): returning resume, blocked suffix, resubmit suffix
        ("returning", waiting, pressure_policy.PolicyExtras(True, resume)),
        ("submitted", waiting, pressure_policy.PolicyExtras()),
        ("submitted", {}, pressure_policy.PolicyExtras(resubmit=True)),
    )
    for phase, inflight, extras in cases:
        for window in (None, 20_000):
            r = replace(row, phase=phase, inflight=inflight)
            lv = pressure_levels.levels({}, window, make_settings())
            body = pressure_policy.build(
                lv, window, True, "chat", r, hive=True, version=1, extras=extras
            )
            assert PressurePolicy.model_validate(body).max_text_len() <= limit
            assert len(body["resume_text"]) <= handoff_texts.STEERING_MAX_CHARS


# The union of the member and leader lists of the session: a member-start hive pod gets the leader
# reads too (T-721), the routes keep their role checks.
SUBAGENT_CASES = {
    "solo": ({"replicas": 1}, {"session_get", "chat_rooms", "preset_get", "usage"}, {"backups"}),
    "hive": (
        {"replicas": 2},
        {"history_search", "handoffs", "session_get", "chat_rooms", "preset_get"},
        set(),
    ),
    "superleader": ({"replicas": 1, "session_messaging": True}, {"backups", "session_get"}, set()),
    "superleader-hive": (
        {"replicas": 2, "session_messaging": True},
        {"history_get", "backups", "session_get"},
        set(),
    ),
}


@pytest.mark.parametrize("name", SUBAGENT_CASES)
def test_subagent_list_is_read_only_intersect_role(name, tmp_path, monkeypatch):
    """User decision m1223, S-83 5.1: `claude.subagent_allowed_tools` is READ_ONLY_TOOLS within
    the session's member-plus-leader list, never a write tool; the wrapper loads it."""
    prefix = "mcp__any-mcp__orchestrator_"
    fields, present, absent = SUBAGENT_CASES[name]
    session = make_session(**fields)
    settings = make_settings(agent_api_url=AGENT_URL)
    objs = render.render_session(session, settings, TOKENS)
    cfg = config_of(objs)
    tools = {t.removeprefix(prefix) for t in cfg["claude"]["subagent_allowed_tools"]}
    assert tools <= on_start.READ_ONLY_TOOLS
    assert present <= tools and not absent & tools, sorted(tools)
    assert "task_list" in tools and "task_create" not in tools
    assert cfg["claude"]["main_agent_only_tools"] == [prefix + "*"]
    for key, value in {
        "CCW_AUTH_TOKEN": TOKENS.auth,
        "CLAUDE_CODE_OAUTH_TOKEN": "oauth",
        "POD_NAME": "agent-alpha-0",
        "ORCH_AGENT_URL": AGENT_URL,
        "ORCH_AGENT_TOKEN": "agent-token",
        "ORCH_SESSION_ID": "session-id",
    }.items():
        monkeypatch.setenv(key, value)
    path = tmp_path / "config.yaml"
    path.write_text(by_kind(objs)["ConfigMap"]["data"]["config.yaml"])
    assert sorted(load_config(path).claude.subagent_allowed_tools) == sorted(
        prefix + t for t in tools
    )


def test_subagent_tool_args_render_read_ops_of_allowed_tools_only():
    """T-721: the read ops of merged tools reach the wrapper as `claude.subagent_allowed_tool_args`,
    only for tools in the pod's allow list: schedule is superleader-only."""
    prefix = "mcp__any-mcp__orchestrator_"
    settings = make_settings(agent_api_url=AGENT_URL)
    plain = config_of(render.render_session(make_session(), settings, TOKENS))
    assert plain["claude"]["subagent_allowed_tool_args"] == {prefix + "chat_notes": {"op": ["get"]}}
    leader = config_of(
        render.render_session(make_session(session_messaging=True), settings, TOKENS)
    )
    assert leader["claude"]["subagent_allowed_tool_args"] == {
        prefix + "chat_notes": {"op": ["get"]},
        prefix + "schedule": {"action": ["list", "get", "runs", "runs_all", "run_get"]},
    }
    other = config_of(
        render.render_session(make_session(image="other.example/agent:1.0.0"), settings, TOKENS)
    )
    assert "subagent_allowed_tool_args" not in other["claude"]


def test_subagent_tool_args_render_mindmap_reads_only_with_mindmap():
    """S-169: mindmap_node/map/direction read ops are rendered only when mindmap is available."""
    prefix = "mcp__any-mcp__orchestrator_"
    reads = {
        prefix + "mindmap_node": {"op": ["get", "history"]},
        prefix + "mindmap_map": {"op": ["list", "get"]},
        prefix + "mindmap_direction": {"op": ["list"]},
    }
    on = make_settings(agent_api_url=AGENT_URL, mindmap_url="http://mm:8082", mindmap_token="t")
    off = make_settings(agent_api_url=AGENT_URL)
    args_on = config_of(render.render_session(make_session(), on, TOKENS))["claude"][
        "subagent_allowed_tool_args"
    ]
    args_off = config_of(render.render_session(make_session(), off, TOKENS))["claude"][
        "subagent_allowed_tool_args"
    ]
    assert reads.items() <= args_on.items()
    assert not set(reads) & set(args_off)


def test_chat_prompt_room_is_an_id_and_status_updates_send_the_delta():
    prompt = render.CHAT_ENVELOPE_PROMPT
    assert 'room="..." names a room' not in prompt
    assert "omit it to post to your bound room" in prompt
    assert "your last own post" in prompt and "only what changed" in prompt


def test_subagent_allowed_absent_without_plugin_or_on_another_image():
    no_url = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert "subagent_allowed_tools" not in no_url["claude"]
    other = config_of(_render(make_session(image="other.example/agent:1.0.0")))
    assert "subagent_allowed_tools" not in other["claude"]


def test_render_claude_mount_and_wrapper_option():
    objs = render.render_session(make_session(), make_settings(), TOKENS)
    mounts = container_of(objs)["volumeMounts"]
    assert {
        "name": render.WORKSPACE_VOLUME,
        "mountPath": "/claude",
        "subPath": "claude",
    } in mounts  # read-write: the agent edits skills in place
    cfg = config_of(objs)
    assert cfg["paths"]["shared_claude_dir"] == "/claude"
    # the wrapper validates the option (it links <config>/skills and rules to it)
    assert render.CLAUDE_ROOT == "/claude"


def test_shared_claude_dir_is_distinct_from_the_session_config_dirs():
    """The wrapper has no guard: a shared dir equal to, or containing or inside, the sessions
    root (where each session config dir lives) would wipe or loop the skills links."""
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    shared = Path(cfg["paths"]["shared_claude_dir"])
    for other in (cfg["paths"]["sessions_root"], cfg["paths"]["workdir_root"]):
        other_path = Path(other)
        assert shared != other_path
        assert other_path not in shared.parents and shared not in other_path.parents
    # and no volume mount of the agent container nests with the claude mount
    mounts = [
        Path(m["mountPath"])
        for m in container_of(render.render_session(make_session(), make_settings(), TOKENS))[
            "volumeMounts"
        ]
        if m["mountPath"] != "/claude"
    ]
    for path in mounts:
        assert shared not in path.parents and path not in shared.parents and path != shared


def test_client_commands_include_reload_skills():
    assert render.CLIENT_COMMANDS == ("compact", "clear", "reload-skills")
    cfg = config_of(render.render_session(make_session(), make_settings(), TOKENS))
    assert "reload-skills" in cfg["sessions"]["commands"]["client"]


CHAT = {"chat_url": "http://chat", "chat_token": "t"}


def test_envelope_stop_hook_and_prompt_render_with_chat_and_agent_api():
    cfg = config_of(_render(make_session(replicas=1), **CHAT))
    assert cfg["hooks"]["onStop"] == [
        {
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
    ]
    assert render.CHAT_ENVELOPE_PROMPT in cfg["prompts"]["system_append"]


@pytest.mark.parametrize(
    "rule",
    [
        "only with envelopes in your own text",
        "never a subagent's",
        "the tag must start a line, outside code fences",
        "files= paths are relative to the session workdir, not the shell cwd",
        "A failed envelope comes back as a notice frame",
    ],
)
def test_chat_envelope_prompt_states_each_delivery_rule(rule):
    # S-160 step 7: each rule an agent needs so its envelope is not dropped silently
    cfg = config_of(_render(make_session(replicas=1), **CHAT))
    assert rule in cfg["prompts"]["system_append"]


def test_envelope_stop_hook_and_hive_prompt_render_without_chat():
    no_chat = config_of(_render(make_session(replicas=1)))
    assert no_chat["hooks"]["onStop"][0]["url"] == "${ORCH_AGENT_URL}/agent/v1/envelope/stop"
    assert render.HIVE_ENVELOPE_PROMPT in no_chat["prompts"]["system_append"]
    assert render.CHAT_ENVELOPE_PROMPT not in no_chat["prompts"]["system_append"]
    for text in (render.PROJECT_ROOM_PROMPT, render.SUPERLEADER_ROOM_PROMPT):
        assert "<project-post" in text and "orchestrator_project_chat_send" not in text


def test_envelope_stop_hook_and_prompts_need_agent_api():
    no_api = config_of(
        render.render_session(make_session(replicas=1), make_settings(**CHAT), TOKENS)
    )
    assert "onStop" not in no_api["hooks"]
    assert render.HIVE_ENVELOPE_PROMPT not in no_api["prompts"]["system_append"]
    assert render.CHAT_ENVELOPE_PROMPT not in no_api["prompts"]["system_append"]


def test_envelope_stop_hook_comes_before_preset_stop_hooks():
    session = make_session(
        replicas=1, wrapper={"hooks": {"onStop": [{"type": "command", "run": "echo mine"}]}}
    )
    cfg = config_of(_render(session, **CHAT))
    stop = cfg["hooks"]["onStop"]
    assert stop[0]["url"].endswith("/agent/v1/envelope/stop")
    assert stop[1]["run"] == "echo mine"


@pytest.mark.parametrize(
    ("spec", "ttl"),
    [({"replicas": 2}, "1h"), ({"session_messaging": True}, "1h"), ({}, None)],
    ids=["hive", "session_messaging", "plain"],
)
def test_cache_ttl_env_only_on_leaders(spec, ttl):
    objs = render.render_session(make_session(**spec), make_settings(), TOKENS)
    assert config_of(objs)["claude"]["env"].get("claude_code_prompt_cache_ttl") == ttl


@pytest.mark.parametrize(
    ("spec", "idle"),
    [
        ({"replicas": 2}, 3000),
        ({"replicas": 2, "wrapper": {"auto_compact": {"idle_seconds": 9000}}}, 3300),
        ({"replicas": 2, "wrapper": {"auto_compact": {"idle_seconds": 1800}}}, 1800),
        ({"replicas": 2, "wrapper": {"auto_compact": {"idle_seconds": 0}}}, 0),
        ({}, None),
    ],
    ids=["default", "clamped", "kept", "off", "plain"],
)
def test_auto_compact_idle_below_leader_ttl(spec, idle):
    objs = render.render_session(make_session(**spec), make_settings(), TOKENS)
    compact = config_of(objs)["sessions"].get("auto_compact", {})
    assert compact.get("idle_seconds") == idle


def test_preset_overrides_tool_hygiene():
    settings = make_settings(tool_hygiene_deny_wait=False)
    plain = config_of(render.render_session(make_session(), settings, TOKENS))
    assert plain["sessions"]["tool_hygiene"] == {"deny_wait": False, "read_max_bytes": 8000}
    preset = make_session(wrapper={"tool_hygiene": {"read_max_bytes": 500}})
    cfg = config_of(render.render_session(preset, settings, TOKENS))
    assert cfg["sessions"]["tool_hygiene"] == {"read_max_bytes": 500}
