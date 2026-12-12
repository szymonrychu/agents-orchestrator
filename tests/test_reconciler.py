"""Reconcile loop against a real Postgres and FakeKube (the production Role, simulated)."""

from __future__ import annotations

import asyncio
import copy
import json
import time
import uuid
from datetime import UTC, datetime

import httpx2
import pytest
import pytest_asyncio
import yaml
from factories import (
    insert_agent,
    insert_check,
    insert_command,
    insert_event,
    insert_message,
    insert_turn,
    set_agent_status,
)
from fakes.fake_kube import FakeKube
from lightkube import AsyncClient, KubeConfig
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from agents_orchestrator.db import agents as agents_repo
from agents_orchestrator.db import queue, sessions
from agents_orchestrator.db.pool import listen
from agents_orchestrator.k8s.kube import (
    FIELD_MANAGER,
    Forbidden,
    KubeError,
    LightkubeApi,
    drift,
)
from agents_orchestrator.k8s.labels import MANAGED_BY_LABEL, SESSION_LABEL, session_labels
from agents_orchestrator.k8s.render import HASH_ANNOTATION, render_session
from agents_orchestrator.reconciler import Reconciler
from agents_orchestrator.reconciler.loop import grow_only_pvc
from agents_orchestrator.settings import Settings, SettingsError
from agents_orchestrator.spec import SessionSpec
from agents_orchestrator.tokens import tokens_for
from agents_orchestrator.wrapper.models import WrapperError

pytestmark = pytest.mark.critical

KEY = "k" * 32
IMAGE = "harbor.example/containers/claude-code-wrapper:ca2ddf3"
GUARDED = ("PersistentVolumeClaim", "ConfigMap", "Service", "StatefulSet")
FIVE = ("PersistentVolumeClaim", "Secret", "ConfigMap", "Service", "StatefulSet")


def make_settings(dsn: str, **kw) -> Settings:
    return Settings(database_url=dsn, master_key=KEY, agent_image=IMAGE, **kw)


class Env:
    def __init__(self, pool, dsn: str) -> None:
        self.pool, self.dsn = pool, dsn
        self.kube = FakeKube(namespace="agents")
        self.settings = make_settings(dsn)
        self.rec = Reconciler(pool, self.kube, self.settings, wrapper_factory=None)

    async def session(self, slug: str = "alpha", **spec) -> sessions.Session:
        async with self.pool.connection() as conn:
            return await sessions.create(conn, slug, SessionSpec(**spec))

    async def get(self, session_id) -> sessions.Session | None:
        async with self.pool.connection() as conn:
            return await sessions.get(conn, session_id)

    async def update(self, session_id, **spec) -> None:
        """Change a stored spec the way an out-of-band write would: new spec, generation + 1."""
        async with self.pool.connection() as conn:
            await conn.execute(
                "UPDATE sessions SET spec = %s, generation = generation + 1 WHERE id = %s",
                (Jsonb(SessionSpec(**spec).model_dump(mode="json", exclude_none=True)), session_id),
            )

    async def delete(self, session_id) -> sessions.Session:
        async with self.pool.connection() as conn:
            return (await sessions.request_delete(conn, session_id))[0]

    async def agents(self, session_id) -> list[agents_repo.Agent]:
        async with self.pool.connection() as conn:
            return await agents_repo.list_agents(conn, session_id)

    async def rows(self, query: str, params: tuple = ()) -> list[dict]:
        async with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, params)
            return await cur.fetchall()


@pytest_asyncio.fixture
async def env(pool, dsn) -> Env:
    return Env(pool, dsn)


def labelled(kind: str, name: str, slug: str, *, api: str = "v1") -> dict:
    return {
        "apiVersion": api,
        "kind": kind,
        "metadata": {"name": name, "labels": session_labels(slug)},
        "data": {"stale": "yes"},
    }


# ---------------------------------------------------------------- create, apply, guard


async def test_no_agent_url_warns_once_per_session(env, caplog):
    await env.session("alpha")
    with caplog.at_level("WARNING", logger="agents_orchestrator.reconciler.loop"):
        await env.rec.reconcile_once()
        await env.rec.reconcile_once()
        warned = [r for r in caplog.records if "ORCH_AGENT_URL" in r.getMessage()]
        assert len(warned) == 1 and "alpha" in warned[0].getMessage()
        await env.session("beta")
        await env.rec.reconcile_once()
    warned = [r for r in caplog.records if "ORCH_AGENT_URL" in r.getMessage()]
    assert len(warned) == 2 and "beta" in warned[1].getMessage()


async def test_create_applies_five_objects(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()

    applied = env.kube.applied()
    assert sorted(a.kind for a in applied) == sorted(FIVE)
    assert {a.name for a in applied} == {
        "agent-alpha-workspace",
        "agent-alpha-ccw",
        "agent-alpha-config",
        "agent-alpha",
    }
    for a in applied:
        assert (a.field_manager, a.force) == (FIELD_MANAGER, True) == ("agents-orchestrator", True)
        assert a.obj["metadata"]["namespace"] == "agents"
        assert a.obj["metadata"]["labels"] == session_labels("alpha")
    pvc = env.kube.applied("PersistentVolumeClaim")[0].obj
    assert pvc["spec"]["accessModes"] == ["ReadWriteMany"]
    assert pvc["spec"]["storageClassName"] == "rook-ceph-rwx"
    for kind in FIVE:
        assert env.kube.names(kind), kind

    got = await env.get(c.id)
    assert got.observed_generation == got.generation == 1
    assert got.status["phase"] == "pending"
    assert (got.status["ready"], got.status["replicas"]) == (0, 2)

    # idempotent: a second pass applies nothing and deletes nothing (mx-99 #1039)
    env.kube.reset_records()
    await env.rec.reconcile_once()
    assert env.kube.applied() == []
    assert env.kube.deletes == []


def live_pvc(slug: str, request: str, capacity: str | None = None) -> dict:
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {"name": f"agent-{slug}-workspace", "labels": session_labels(slug)},
        "spec": {
            "accessModes": ["ReadWriteMany"],
            "storageClassName": "rook-ceph-rwx",
            "resources": {"requests": {"storage": request}},
        },
        "status": {"capacity": {"storage": capacity or request}},
    }


async def test_pvc_grown_by_hand_is_never_shrunk(env):
    env.kube.seed(live_pvc("alpha", "50Gi"))
    c = await env.session("alpha", replicas=2)
    for _ in range(2):
        await env.rec.reconcile_once()

    pvc = env.kube.get("PersistentVolumeClaim", "agent-alpha-workspace")
    assert pvc["spec"]["resources"]["requests"]["storage"] == "50Gi"
    assert env.kube.has("StatefulSet", "agent-alpha")
    assert (await env.get(c.id)).status["phase"] != "error"
    # the PVC already holds the live size: it is not applied again
    assert len(env.kube.applied("PersistentVolumeClaim")) <= 1


async def test_larger_pvc_size_still_grows_the_pvc(env):
    env.kube.seed(live_pvc("alpha", "50Gi"))
    await env.session("alpha", pvc_size="60Gi")
    await env.rec.reconcile_once()

    pvc = env.kube.get("PersistentVolumeClaim", "agent-alpha-workspace")
    assert pvc["spec"]["resources"]["requests"]["storage"] == "60Gi"


async def test_pvc_request_follows_the_larger_capacity(env):
    env.kube.seed(live_pvc("alpha", "20Gi", capacity="51200Mi"))
    await env.session("alpha")
    await env.rec.reconcile_once()

    pvc = env.kube.get("PersistentVolumeClaim", "agent-alpha-workspace")
    assert pvc["spec"]["resources"]["requests"]["storage"] == "50Gi"  # the fake canonicalises
    assert env.kube.has("StatefulSet", "agent-alpha")


@pytest.mark.parametrize(
    ("desired", "request_", "capacity", "want"),
    [
        ("20Gi", "51200Mi", None, "51200Mi"),
        ("20Gi", "50G", None, "50G"),
        ("1Ti", "50Gi", "100Gi", "1Ti"),
        ("50Gi", "50Gi", None, "50Gi"),
        ("20Gi", "10Gi", "30Gi", "30Gi"),
        ("20Gi", "10Gi", None, "20Gi"),
    ],
)
def test_grow_only_pvc_compares_units(desired, request_, capacity, want):
    obj = {"spec": {"resources": {"requests": {"storage": desired}}}}
    got = grow_only_pvc(obj, live_pvc("alpha", request_, capacity))
    assert got["spec"]["resources"]["requests"]["storage"] == want


def test_drift_ignores_a_larger_live_pvc_size():
    desired = {"spec": {"resources": {"requests": {"storage": "20Gi"}}}}
    live = {"spec": {"resources": {"requests": {"storage": "50Gi"}}}}
    assert drift(desired, live) is None
    assert drift(live, desired) == ".spec.resources.requests.storage"


async def test_unlabelled_foreign_object_not_applied_over(env):
    foreign = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "agent-alpha-config", "labels": {"team": "someone-else"}},
        "data": {"theirs": "keep"},
    }
    env.kube.seed(foreign)
    # an object with only one of the two labels is just as foreign
    env.kube.seed(
        {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "agent-alpha", "labels": {SESSION_LABEL: "alpha"}},
        }
    )
    c = await env.session("alpha")
    await env.rec.reconcile_once()

    assert env.kube.applied("ConfigMap") == [] and env.kube.applied("Service") == []
    assert env.kube.applied() == []  # nothing of the session is applied next to a foreign one
    assert env.kube.get("ConfigMap", "agent-alpha-config")["data"] == {"theirs": "keep"}
    assert env.kube.deletes == []
    got = await env.get(c.id)
    assert got.status["phase"] == "error"
    assert "foreign_object ConfigMap/agent-alpha-config" in got.status["message"]
    assert "foreign_object Service/agent-alpha" in got.status["message"]
    assert got.observed_generation == 0


async def test_error_in_one_session_does_not_block_others(env):
    a = await env.session("alpha")
    b = await env.session("bravo", replicas=2)
    env.kube.fail("StatefulSet", "agent-alpha", KubeError("admission webhook denied"))
    await env.rec.reconcile_once()

    got_a, got_b = await env.get(a.id), await env.get(b.id)
    assert got_a.status["phase"] == "error"
    assert "admission webhook denied" in got_a.status["message"]
    assert got_a.observed_generation == 0
    assert sorted(x.kind for x in env.kube.applied() if x.name.startswith("agent-bravo")) == sorted(
        FIVE
    )
    assert got_b.status["phase"] == "pending" and got_b.observed_generation == 1
    assert len(await env.agents(b.id)) == 2

    env.kube.heal("StatefulSet", "agent-alpha")
    await env.rec.reconcile_once()
    assert (await env.get(a.id)).status["phase"] == "pending"


# ---------------------------------------------------------------- pods and agents


async def test_observe_pods_upserts_agents(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-0", ready=True, phase="Running")
    env.kube.set_pod("agent-alpha-1", ready=False, phase="Pending")
    # a check Job pod carries the session labels too, but is not an agent
    env.kube.seed(
        {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "agent-alpha-check-7-abcde", "labels": session_labels("alpha")},
            "status": {"phase": "Running"},
        }
    )
    await env.rec.reconcile_once()

    agents = await env.agents(c.id)
    assert [(a.ordinal, a.pod_name, a.ready, a.pod_phase) for a in agents] == [
        (0, "agent-alpha-0", True, "Running"),
        (1, "agent-alpha-1", False, "Pending"),
    ]
    assert agents[0].url == "http://agent-alpha-0.agent-alpha.agents.svc.cluster.local:8080"
    assert agents[1].url == "http://agent-alpha-1.agent-alpha.agents.svc.cluster.local:8080"
    assert all(a.gone_at is None and a.wrapper_session_id is None for a in agents)
    states = await env.rows(
        "SELECT state FROM agent_status WHERE agent_id = ANY(%s)", ([a.id for a in agents],)
    )
    assert [r["state"] for r in states] == ["unknown", "unknown"]

    got = await env.get(c.id)
    assert (got.status["phase"], got.status["ready"], got.status["replicas"]) == ("degraded", 1, 2)
    env.kube.set_pod("agent-alpha-1", ready=True, phase="Running")
    await env.rec.reconcile_once()
    assert (await env.get(c.id)).status["phase"] == "ready"


async def test_observe_stores_pod_ip(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-0", pod_ip="10.1.2.3")
    del env.kube.objects[("Pod", "agents", "agent-alpha-1")]["status"]["podIP"]  # no IP yet
    env.kube.controller_paused = True
    await env.rec.reconcile_once()
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    assert agents[0].pod_ip == "10.1.2.3"
    assert agents[1].pod_ip is None


async def test_observe_updates_pod_ip(env):
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-0", pod_ip="10.1.2.3")
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[0].pod_ip == "10.1.2.3"
    env.kube.set_pod("agent-alpha-0", pod_ip="10.9.9.9")  # restarted pod, new IP
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[0].pod_ip == "10.9.9.9"


def _crashloop(env, name: str, restarts: int, exit_code: int = 1) -> None:
    pod = env.kube.objects[("Pod", env.kube.namespace, name)]
    pod["status"]["containerStatuses"] = [
        {
            "name": "ccw",
            "ready": False,
            "restartCount": restarts,
            "lastState": {"terminated": {"exitCode": exit_code}},
            "state": {"waiting": {"reason": "CrashLoopBackOff"}},
        }
    ]


async def _crashing_agent(env, restarts: int, exit_code: int = 1):
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-0", ready=False, phase="Running")
    env.kube.controller_paused = True
    _crashloop(env, "agent-alpha-0", restarts, exit_code)
    await env.rec.reconcile_once()
    return c


async def test_observe_marks_any_mcp_failure_after_two_restarts(env):
    c = await _crashing_agent(env, 1)
    assert (await env.agents(c.id))[0].start_failure is None  # below the threshold
    _crashloop(env, "agent-alpha-0", 2)
    await env.rec.reconcile_once()
    failure = (await env.agents(c.id))[0].start_failure
    assert failure["step"] == "any-mcp" and failure["log_tail"] is None
    assert "after 2 restarts" in failure["message"]
    assert "kubectl logs --previous agent-alpha-0 -c ccw" in failure["message"]


async def test_observe_marks_any_mcp_failure_once(env):
    c = await _crashing_agent(env, 2)
    _crashloop(env, "agent-alpha-0", 3)
    await env.rec.reconcile_once()
    failure = (await env.agents(c.id))[0].start_failure
    assert "after 2 restarts" in failure["message"]  # not rewritten


async def test_observe_ignores_past_exits_while_ccw_running(env):
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-0", ready=False, phase="Running")
    env.kube.controller_paused = True
    _crashloop(env, "agent-alpha-0", 2)
    pod = env.kube.objects[("Pod", env.kube.namespace, "agent-alpha-0")]
    pod["status"]["containerStatuses"][0]["state"] = {
        "running": {"startedAt": "2026-12-01T00:00:00Z"}
    }
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[0].start_failure is None


async def test_observe_ignores_other_exit_codes(env):
    c = await _crashing_agent(env, 5, exit_code=137)
    assert (await env.agents(c.id))[0].start_failure is None


async def test_observe_keeps_other_step_failure(env):
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    agent = (await env.agents(c.id))[0]
    async with env.pool.connection() as conn:
        await agents_repo.set_start_failure(
            conn, agent.id, {"step": "create", "message": "boom", "log_tail": None}
        )
    env.kube.set_pod("agent-alpha-0", ready=False, phase="Running")
    env.kube.controller_paused = True
    _crashloop(env, "agent-alpha-0", 2)
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[0].start_failure["step"] == "create"


async def test_observe_clears_any_mcp_failure_when_ready(env):
    c = await _crashing_agent(env, 2)
    assert (await env.agents(c.id))[0].start_failure["step"] == "any-mcp"
    env.kube.set_pod("agent-alpha-0", ready=True, phase="Running")
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[0].start_failure is None


async def test_gone_agent_clears_pod_ip(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()
    env.kube.set_pod("agent-alpha-1", pod_ip="10.1.2.4")
    await env.rec.reconcile_once()
    assert (await env.agents(c.id))[1].pod_ip == "10.1.2.4"
    await env.update(c.id, replicas=1)
    await env.rec.reconcile_once()
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    assert agents[1].gone_at is not None and agents[1].pod_ip is None
    assert agents[0].pod_ip is not None


async def test_scale_down_marks_gone(env):
    c = await env.session("alpha", replicas=3)
    await env.rec.reconcile_once()
    before = {a.ordinal: a.id for a in await env.agents(c.id)}
    assert sorted(before) == [0, 1, 2]

    await env.update(c.id, replicas=1)
    await env.rec.reconcile_once()
    assert env.kube.get("StatefulSet", "agent-alpha")["spec"]["replicas"] == 1
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    assert agents[0].gone_at is None
    assert agents[1].gone_at is not None and agents[2].gone_at is not None
    assert not agents[1].ready and not agents[2].ready
    got = await env.get(c.id)
    assert got.observed_generation == 2 and got.status["replicas"] == 1

    # scaling back up reuses the agent rows of those ordinals and clears gone
    await env.update(c.id, replicas=2)
    await env.rec.reconcile_once()
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    assert agents[1].id == before[1] and agents[1].gone_at is None
    assert agents[2].gone_at is not None


# ---------------------------------------------------------------- scale-down drain


def sts_replicas(env) -> int:
    return env.kube.get("StatefulSet", "agent-alpha")["spec"]["replicas"]


async def scaled_down(env, *, start: int = 3, target: int = 1, busy=(), messages=()):
    """A session of `start` agents scaled to `target`; `busy` ordinals report state busy and
    `messages` maps ordinals to the status of a message dispatched to them."""
    c = await env.session("alpha", replicas=start, max_replicas=start)
    await env.rec.reconcile_once()
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    for ordinal in busy:
        await set_agent_status(env.pool, agents[ordinal].id, state="busy")
    for ordinal, status in dict(messages).items():
        await insert_message(env.pool, c.id, status=status, agent_id=agents[ordinal].id)
    await env.update(c.id, replicas=target, max_replicas=start)
    return c, agents


async def test_scale_down_keeps_busy_agent_until_idle(env):
    env.kube.pods_ready = True
    c, agents = await scaled_down(env, busy=(2,))
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3
    assert env.kube.has("Pod", "agent-alpha-2")
    now = {a.ordinal: a for a in await env.agents(c.id)}
    assert [now[i].gone_at for i in (1, 2)] == [None, None]
    assert not now[1].ready and not now[2].ready  # draining agents are never picked
    got = await env.get(c.id)
    assert (got.status["replicas"], got.status["ready"], got.status["phase"]) == (1, 1, "ready")

    await env.rec.reconcile_once()  # still busy: the pod stays
    assert sts_replicas(env) == 3

    await set_agent_status(env.pool, agents[2].id, state="idle")
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 1
    now = {a.ordinal: a for a in await env.agents(c.id)}
    assert now[1].gone_at is not None and now[2].gone_at is not None
    assert now[0].gone_at is None


async def test_scale_down_removes_idle_agents_at_once(env):
    # ordinal 1 is busy through a message mid-dispatch; 2 and 3 are idle above it
    c, _ = await scaled_down(env, start=4, messages={1: "dispatching"})
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 2
    now = {a.ordinal: a for a in await env.agents(c.id)}
    assert now[2].gone_at is not None and now[3].gone_at is not None
    assert now[1].gone_at is None and now[0].gone_at is None

    # a message being verified keeps the agent just the same
    c2 = await env.session("bravo", replicas=3, max_replicas=3)
    await env.rec.reconcile_once()
    bravo = {a.ordinal: a for a in await env.agents(c2.id)}
    await insert_message(env.pool, c2.id, status="verifying", agent_id=bravo[2].id)
    await insert_message(env.pool, c2.id, status="sent", agent_id=bravo[1].id)  # done: idle
    await env.update(c2.id, replicas=1, max_replicas=3)
    await env.rec.reconcile_once()
    assert env.kube.get("StatefulSet", "agent-bravo")["spec"]["replicas"] == 3

    # nothing busy: every draining agent goes in the first tick
    c3 = await env.session("charlie", replicas=3, max_replicas=3)
    await env.rec.reconcile_once()
    await env.update(c3.id, replicas=1, max_replicas=3)
    await env.rec.reconcile_once()
    assert env.kube.get("StatefulSet", "agent-charlie")["spec"]["replicas"] == 1
    assert "drain" not in (await env.get(c3.id)).status


async def test_scale_down_drain_deadline(env):
    c, agents = await scaled_down(env, busy=(2,))
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3
    # the deadline counts from status.drain.since, so it survives a reconciler failover
    async with env.pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET status = jsonb_set(status, '{drain,since}',"
            " to_jsonb((now() - make_interval(secs => %s))::text)) WHERE id = %s",
            (env.settings.scale_drain_seconds + 1, c.id),
        )
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 1
    now = {a.ordinal: a for a in await env.agents(c.id)}
    assert now[2].gone_at is not None and now[1].gone_at is not None
    assert "drain" not in (await env.get(c.id)).status


async def test_drain_waits_for_background(env):
    # a draining agent whose background subagent still runs is held like a busy one
    c, agents = await scaled_down(env, start=3, target=1)
    started = datetime.now(UTC).isoformat()
    await set_agent_status(
        env.pool, agents[2].id, state="idle", background_subagents={"s1": started}
    )
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3
    assert (await env.get(c.id)).status["drain"]["waiting"] == [2]

    await set_agent_status(env.pool, agents[2].id, state="idle")  # the subagent reported
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 1
    assert "drain" not in (await env.get(c.id)).status


async def _lead(env, session_id, agent_id) -> None:
    """Write the leader row the way the dispatcher does (the reconciler only reads it)."""
    async with env.pool.connection() as conn:
        await conn.execute(
            "INSERT INTO session_leaders (session_id, agent_id, epoch, since, reason)"
            " VALUES (%s, %s, 1, now(), 'initial')"
            " ON CONFLICT (session_id) DO UPDATE SET agent_id = EXCLUDED.agent_id,"
            " epoch = session_leaders.epoch + 1, since = now(), reason = 'scale_down'",
            (session_id, agent_id),
        )


async def _age_drain(env, session_id) -> None:
    async with env.pool.connection() as conn:
        await conn.execute(
            "UPDATE sessions SET status = jsonb_set(status, '{drain,since}',"
            " to_jsonb((now() - make_interval(secs => %s))::text)) WHERE id = %s",
            (env.settings.scale_drain_seconds + 1, session_id),
        )


async def test_scale_down_holds_leader_pod_until_handover(env):
    c, agents = await scaled_down(env, start=3, target=2)  # nothing busy; ordinal 2 leads
    await _lead(env, c.id, agents[2].id)
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3  # the idle leader's pod is held
    assert env.kube.has("Pod", "agent-alpha-2")
    assert (await env.get(c.id)).status["drain"]["waiting"] == [2]

    await env.rec.reconcile_once()  # still leading: still held
    assert sts_replicas(env) == 3

    await _lead(env, c.id, agents[0].id)  # the dispatcher's handover to a staying agent
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 2
    assert "drain" not in (await env.get(c.id)).status


async def test_scale_down_leader_hold_bounded_by_deadline(env):
    c, agents = await scaled_down(env, start=3, target=1)
    await _lead(env, c.id, agents[2].id)
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3
    await _age_drain(env, c.id)
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 1
    assert "drain" not in (await env.get(c.id)).status


async def test_scale_down_busy_leader_peer_unready_bounded(env):
    # the only staying peer (ordinal 0) is unready, so the pass cannot move the busy leader
    c, agents = await scaled_down(env, start=2, target=1, busy=(1,))
    await _lead(env, c.id, agents[1].id)
    async with env.pool.connection() as conn:
        await conn.execute("UPDATE agents SET ready = false WHERE id = %s", (agents[0].id,))
    await env.rec.reconcile_once()
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 2
    assert (await env.get(c.id)).status["drain"]["waiting"] == [1]
    await _age_drain(env, c.id)
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 1


async def test_scale_drain_seconds_setting(env):
    assert env.settings.scale_drain_seconds == 900
    assert make_settings(env.dsn, scale_drain_seconds=5).scale_drain_seconds == 5
    for bad in (0, -1):
        with pytest.raises(SettingsError, match="ORCH_SCALE_DRAIN_SECONDS"):
            make_settings(env.dsn, scale_drain_seconds=bad)


async def test_scale_up_cancels_drain(env):
    c, agents = await scaled_down(env, busy=(2,))
    await env.rec.reconcile_once()
    assert "drain" in (await env.get(c.id)).status
    uids = {i: env.kube.get("Pod", f"agent-alpha-{i}")["metadata"]["uid"] for i in range(3)}

    env.kube.reset_records()
    await env.update(c.id, replicas=3, max_replicas=3)
    await env.rec.reconcile_once()
    assert sts_replicas(env) == 3
    assert {i: env.kube.get("Pod", f"agent-alpha-{i}")["metadata"]["uid"] for i in range(3)} == uids
    assert env.kube.deleted() == []
    got = await env.get(c.id)
    assert "drain" not in got.status and "draining" not in got.status["message"]
    assert all(a.gone_at is None for a in await env.agents(c.id))


async def test_drain_changes_only_statefulset_replicas(env):
    c, _ = await scaled_down(env, busy=(2,))
    # a fresh process applies every object once, so the whole drain pass is visible
    env.rec = Reconciler(env.pool, env.kube, env.settings, wrapper_factory=None)
    env.kube.reset_records()
    await env.rec.reconcile_once()
    session = await env.get(c.id)
    target = {
        (o["kind"], o["metadata"]["name"]): o
        for o in render_session(session, env.settings, tokens_for(env.settings, c.id))
    }
    applied = {(a.kind, a.name): copy.deepcopy(a.obj) for a in env.kube.applied()}
    assert applied.keys() == target.keys()
    sts = applied[("StatefulSet", "agent-alpha")]
    assert sts["spec"].pop("replicas") == 3
    assert target[("StatefulSet", "agent-alpha")]["spec"].pop("replicas") == 1
    for key, obj in applied.items():
        assert obj == target[key], key


async def test_drain_status_reported(env):
    c, agents = await scaled_down(env, busy=(2,))
    await env.rec.reconcile_once()
    got = await env.get(c.id)
    drain = got.status["drain"]
    assert (drain["target"], drain["waiting"]) == (1, [2])
    since = datetime.fromisoformat(drain["since"])
    assert abs((datetime.now(UTC) - since).total_seconds()) < 60
    assert "draining 2 agents" in got.status["message"]
    assert got.status["replicas"] == 1

    await env.rec.reconcile_once()  # the drain goes on: since is kept, nothing rewritten
    again = await env.get(c.id)
    assert again.status == got.status

    await set_agent_status(env.pool, agents[2].id, state="idle")
    await env.rec.reconcile_once()
    done = await env.get(c.id)
    assert "drain" not in done.status
    assert "draining" not in done.status["message"]


async def test_vanished_pod_below_replicas_is_unready_not_gone(env):
    c = await env.session("alpha", replicas=2)
    env.kube.pods_ready = True
    await env.rec.reconcile_once()
    assert all(a.ready for a in await env.agents(c.id))
    env.kube.controller_paused = True
    del env.kube.objects[("Pod", "agents", "agent-alpha-1")]  # evicted, not yet recreated
    await env.rec.reconcile_once()
    agents = {a.ordinal: a for a in await env.agents(c.id)}
    assert agents[1].gone_at is None and agents[1].ready is False
    assert agents[0].ready is True


async def test_restart_command_deletes_pod(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()
    agents = await env.agents(c.id)
    old_uid = env.kube.get("Pod", "agent-alpha-1")["metadata"]["uid"]
    cmd = await insert_command(env.pool, agents[1].id, kind="restart")

    await env.rec.reconcile_once()
    assert env.kube.deleted("Pod") == ["agent-alpha-1"]
    assert env.kube.get("Pod", "agent-alpha-1")["metadata"]["uid"] != old_uid  # recreated
    row = (await env.rows("SELECT status, result FROM commands WHERE id = %s", (cmd["id"],)))[0]
    assert row["status"] == "done" and row["result"]["pod"] == "agent-alpha-1"

    # an agent row pointing at a pod without the session labels never gets it deleted
    env.kube.seed_orchestrator_objects()
    stray = await insert_agent(
        env.pool, c.id, ordinal=9, pod_name="agents-orchestrator-api-7d9f8c-x2k4q"
    )
    cmd2 = await insert_command(env.pool, stray["id"], kind="restart")
    env.kube.reset_records()
    await env.rec.reconcile_once()
    assert env.kube.deleted("Pod") == []
    assert env.kube.has("Pod", "agents-orchestrator-api-7d9f8c-x2k4q")
    row = (await env.rows("SELECT status, result FROM commands WHERE id = %s", (cmd2["id"],)))[0]
    assert row["status"] == "failed" and row["result"]["error"] == "pod_not_found"


# ---------------------------------------------------------------- prune and discard


async def test_prune_removes_undesired_labelled_only(env):
    c = await env.session("alpha")
    env.kube.seed(
        labelled("ConfigMap", "agent-alpha-old", "alpha"),
        labelled("Service", "agent-alpha-legacy", "alpha"),
        # only the session label: not ours to delete
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": "agent-alpha-half", "labels": {SESSION_LABEL: "alpha"}},
        },
        # only the managed-by label
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "agent-alpha-other",
                "labels": {MANAGED_BY_LABEL: "agents-orchestrator"},
            },
        },
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "agent-alpha-plain"}},
        # another session's objects are not this session's to prune
        labelled("ConfigMap", "agent-bravo-config", "bravo"),
    )
    await env.rec.reconcile_once()

    assert sorted(env.kube.deleted()) == ["agent-alpha-legacy", "agent-alpha-old"]
    for name in ("agent-alpha-half", "agent-alpha-other", "agent-alpha-plain"):
        assert env.kube.has("ConfigMap", name)
    assert env.kube.has("ConfigMap", "agent-bravo-config")
    assert env.kube.has("ConfigMap", "agent-alpha-config")
    assert (await env.get(c.id)).status["phase"] == "pending"


async def test_delete_removes_everything_including_pvc_then_purges_row(env):
    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()
    agent = (await env.agents(c.id))[0]
    await insert_message(env.pool, c.id)
    await insert_event(env.pool, c.id, agent.id)
    await insert_turn(env.pool, agent.id)
    await insert_command(env.pool, agent.id, kind="interrupt")
    await insert_check(env.pool, c.id)

    await env.delete(c.id)
    env.kube.reset_records()
    await env.rec.reconcile_once()

    assert sorted(k for (k, _ns, _n) in env.kube.deletes) == sorted(FIVE)
    assert "agent-alpha-workspace" in env.kube.deleted("PersistentVolumeClaim")
    for kind in (*FIVE, "Pod"):
        assert env.kube.names(kind) == [], kind
    assert await env.get(c.id) is None
    for table in ("agents", "messages", "events", "checks"):
        rows = await env.rows(f"SELECT count(*) AS n FROM {table} WHERE session_id = %s", (c.id,))
        assert rows[0]["n"] == 0, table
    for table in ("turns", "commands", "agent_status"):
        rows = await env.rows(f"SELECT count(*) AS n FROM {table} WHERE agent_id = %s", (agent.id,))
        assert rows[0]["n"] == 0, table


async def test_purge_notifies_session_changed_and_status(env):
    c = await env.session("alpha")
    await env.rec.reconcile_once()
    await env.delete(c.id)
    got: list = []
    ready = asyncio.Event()

    async def reader():
        async for ch, payload in listen(env.dsn, ["session_changed", "status"], on_ready=ready.set):
            got.append((ch, payload))
            if {x[0] for x in got} == {"session_changed", "status"}:
                return

    task = asyncio.create_task(reader())
    await asyncio.wait_for(ready.wait(), 5)
    await env.rec.reconcile_once()
    await asyncio.wait_for(task, 5)
    assert await env.get(c.id) is None
    assert ("session_changed", {"session_id": str(c.id)}) in got
    assert ("status", {"session_id": str(c.id)}) in got


async def test_delete_waits_while_objects_remain(env):
    c = await env.session("alpha")
    await env.rec.reconcile_once()
    await env.delete(c.id)
    env.kube.fail("PersistentVolumeClaim", "agent-alpha-workspace", verbs=["delete"])
    await env.rec.reconcile_once()

    got = await env.get(c.id)
    assert got is not None and got.status["phase"] == "error"
    assert env.kube.has("PersistentVolumeClaim", "agent-alpha-workspace")
    env.kube.heal("PersistentVolumeClaim", "agent-alpha-workspace")
    await env.rec.reconcile_once()
    assert await env.get(c.id) is None
    assert env.kube.names("PersistentVolumeClaim") == []


async def test_delete_removes_secret_by_name(env):
    a = await env.session("alpha")
    b = await env.session("bravo")
    await env.rec.reconcile_once()
    assert env.kube.has("Secret", "agent-alpha-ccw")
    # bravo's Secret is already gone (deleted by hand): the discard still completes
    del env.kube.objects[("Secret", "agents", "agent-bravo-ccw")]
    await env.delete(a.id)
    await env.delete(b.id)
    env.kube.reset_records()
    await env.rec.reconcile_once()

    assert "agent-alpha-ccw" in env.kube.deleted("Secret")
    assert not env.kube.has("Secret", "agent-alpha-ccw")
    secret_calls = [x for x in env.kube.calls if x.kind == "Secret"]
    assert {(x.verb, x.name) for x in secret_calls} == {
        ("delete", "agent-alpha-ccw"),
        ("delete", "agent-bravo-ccw"),
    }
    assert env.kube.forbidden == []
    assert await env.get(a.id) is None and await env.get(b.id) is None


async def test_pre_discard_false_blocks_deletion(env):
    c = await env.session("alpha")
    await env.rec.reconcile_once()
    seen: list = []
    allow = False

    async def pre_discard(session):
        seen.append(session.id)
        return allow

    env.rec.pre_discard = pre_discard
    await env.delete(c.id)
    env.kube.reset_records()
    await env.rec.reconcile_once()
    await env.rec.reconcile_once()

    assert seen == [c.id, c.id]
    assert env.kube.deletes == [] and env.kube.applies == []
    got = await env.get(c.id)
    assert got is not None and got.status["phase"] == "deleting"
    for kind in FIVE:
        assert env.kube.names(kind), kind

    allow = True
    await env.rec.reconcile_once()
    assert await env.get(c.id) is None
    assert sorted(k for (k, _ns, _n) in env.kube.deletes) == sorted(FIVE)


async def test_discard_skips_shutdown_handoffs_once_before_the_pods_go(env):
    c = await env.session("alpha", replicas=3)
    await env.delete(c.id)
    for i, (url, wsid) in enumerate(
        [("http://a0", "w0"), ("http://a1", "w1"), ("http://a2", None)]
    ):
        await insert_agent(env.pool, c.id, ordinal=i, url=url, wrapper_session_id=wsid)
    await insert_agent(env.pool, c.id, ordinal=3, url="http://g", wrapper_session_id="wg",
                       gone_at=datetime.now(UTC))  # fmt: skip
    skipped: list[tuple[str, int]] = []

    class Client:
        def __init__(self, url, token):
            self.url = url

        async def skip_shutdown_handoff(self, timeout):
            skipped.append((self.url, len(env.kube.deletes)))
            if self.url == "http://a1":  # an older wrapper: best effort, the discard goes on
                raise WrapperError(404, "not_found", "no route")

    env.rec.wrapper_factory = Client
    allow = False

    async def pre_discard(session):
        return allow

    env.rec.pre_discard = pre_discard
    env.kube.reset_records()
    await env.rec.reconcile_once()
    await env.rec.reconcile_once()
    allow = True
    await env.rec.reconcile_once()
    assert sorted(skipped) == [("http://a0", 0), ("http://a1", 0)]
    assert await env.get(c.id) is None


async def test_default_pre_discard_allows(env):
    c = await env.session("alpha")
    assert await env.rec.pre_discard(c) is True


# ---------------------------------------------------------------- the Role and the namespace


async def test_secrets_only_created_patched_deleted(env):
    # FakeKube enforces the Role: reading Secrets is refused
    for call in (
        env.kube.get_object("Secret", "agents", "agents-orchestrator-claude"),
        env.kube.list_objects("Secret", "agents", session_labels("alpha")),
    ):
        with pytest.raises(Forbidden):
            await call
    assert len(env.kube.forbidden) == 2
    env.kube.reset_records()

    c = await env.session("alpha")
    await env.rec.reconcile_once()
    await env.update(c.id, replicas=2)
    await env.rec.reconcile_once()

    assert env.kube.forbidden == []
    assert {(x.verb, x.name) for x in env.kube.calls if x.kind == "Secret"} == {
        ("patch", "agent-alpha-ccw")
    }
    secret = env.kube.applied("Secret")[-1].obj
    assert set(secret["stringData"]) == {
        "CCW_AUTH_TOKEN",
        "ORCH_AGENT_TOKEN",
    }
    got = await env.get(c.id)
    assert got.status["phase"] == "pending" and got.observed_generation == 2

    await env.delete(c.id)
    await env.rec.reconcile_once()
    assert env.kube.forbidden == []
    assert {x.verb for x in env.kube.calls if x.kind == "Secret"} == {"patch", "delete"}
    assert await env.get(c.id) is None


async def test_shared_namespace_never_touches_orchestrator_objects(env):
    seeded = env.kube.seed_orchestrator_objects()
    snapshot = {key: json.dumps(obj, sort_keys=True) for key, obj in env.kube.objects.items()}

    c = await env.session("alpha", replicas=2)
    await env.rec.reconcile_once()  # create
    env.kube.seed(labelled("ConfigMap", "agent-alpha-stale", "alpha"))
    await env.update(c.id, replicas=1)
    await env.rec.reconcile_once()  # prune and scale down
    assert env.kube.deleted() == ["agent-alpha-stale"]
    await env.delete(c.id)
    await env.rec.reconcile_once()  # discard
    assert await env.get(c.id) is None

    for kind, name in seeded:
        key = (kind, "agents", name)
        assert json.dumps(env.kube.objects[key], sort_keys=True) == snapshot[key], name
    assert set(env.kube.objects) == set(snapshot)  # only the orchestrator's objects remain
    assert env.kube.forbidden == []
    assert env.kube.calls
    for call in env.kube.calls:
        assert call.namespace == "agents", call
        if call.verb == "list":
            assert call.selector == session_labels("alpha"), call
        else:
            assert call.name.startswith("agent-alpha"), call


async def test_calls_outside_namespace_are_forbidden(env):
    with pytest.raises(Forbidden):
        await env.kube.list_pods("default", session_labels("alpha"))
    other = Env(env.pool, env.dsn)
    other.settings = make_settings(env.dsn, namespace="elsewhere")
    other.rec = Reconciler(env.pool, other.kube, other.settings, wrapper_factory=None)
    c = await other.session("alpha")
    await other.rec.reconcile_once()
    got = await other.get(c.id)
    assert got.status["phase"] == "error" and "outside the Role" in got.status["message"]


# ---------------------------------------------------------------- run loop


async def test_notify_triggers_immediate_reconcile(env):
    env.rec.settings = make_settings(env.dsn, reconcile_poll_seconds=60)
    stop = asyncio.Event()
    task = asyncio.create_task(env.rec.run(stop))
    try:
        await asyncio.sleep(0.5)  # first pass done, listening
        # inserted by SQL: no NOTIFY, and the poll is a minute away
        await env.rows(
            "INSERT INTO sessions (id, slug, spec) VALUES (%s, 'quiet', '{}') RETURNING id",
            (uuid.uuid4(),),
        )
        await asyncio.sleep(0.5)
        assert not env.kube.has("StatefulSet", "agent-quiet")
        await env.rows("SELECT pg_notify('session_changed', '{}') AS n")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not env.kube.has("StatefulSet", "agent-quiet"):
            await asyncio.sleep(0.05)
        assert env.kube.has("StatefulSet", "agent-quiet")
    finally:
        stop.set()
        await asyncio.wait_for(task, 5)


async def test_poll_reconciles_without_notify(env):
    env.rec.settings = make_settings(env.dsn, reconcile_poll_seconds=0.2)
    stop = asyncio.Event()
    task = asyncio.create_task(env.rec.run(stop))
    try:
        await asyncio.sleep(0.3)
        await env.rows(
            "INSERT INTO sessions (id, slug, spec) VALUES (%s, 'polled', '{}') RETURNING id",
            (uuid.uuid4(),),
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not env.kube.has("StatefulSet", "agent-polled"):
            await asyncio.sleep(0.05)
        assert env.kube.has("StatefulSet", "agent-polled")
    finally:
        stop.set()
        await asyncio.wait_for(task, 5)


async def test_unchanged_status_is_not_rewritten(env):
    """A steady state writes nothing, so the reconciler's own NOTIFY cannot wake it forever."""
    c = await env.session("alpha")
    await env.rec.reconcile_once()
    got: list = []
    ready = asyncio.Event()

    async def reader():
        async for ch, payload in listen(env.dsn, ["session_changed", "status"], on_ready=ready.set):
            got.append((ch, payload))

    task = asyncio.create_task(reader())
    try:
        await asyncio.wait_for(ready.wait(), 5)
        await env.rec.reconcile_once()
        await asyncio.sleep(0.5)
        assert got == []
        env.kube.set_pod("agent-alpha-0", ready=True, phase="Running")
        await env.rec.reconcile_once()
        await asyncio.sleep(0.5)
        assert ("session_changed", {"session_id": str(c.id)}) in got
        assert ("status", {"session_id": str(c.id)}) in got
    finally:
        task.cancel()


# ---------------------------------------------------------------- agents repository


async def test_agents_repo_writes(env):
    c = await env.session("alpha")
    async with env.pool.connection() as conn:
        a = await agents_repo.upsert_agent(
            conn, c.id, 0, "agent-alpha-0", "http://x", "Pending", False
        )
        again = await agents_repo.upsert_agent(
            conn, c.id, 0, "agent-alpha-0", "http://x", "Running", True
        )
        assert again.id == a.id and again.ready and again.pod_phase == "Running"
        assert await agents_repo.set_wrapper_session(conn, a.id, "s-1", None) is True
        got = await agents_repo.get_agent(conn, a.id)
        assert got.wrapper_session_id == "s-1" and got.wrapper_session_created_at is not None
        assert await agents_repo.clear_wrapper_session(conn, a.id) is True
        got = await agents_repo.get_agent(conn, a.id)
        assert got.wrapper_session_id is None and got.wrapper_session_created_at is None
        assert await agents_repo.mark_gone(conn, a.id) is True
        assert await agents_repo.mark_gone(conn, a.id) is False  # already gone
        listed = await agents_repo.list_agents(conn, c.id)
        assert [x.id for x in listed] == [a.id] and listed[0].gone_at is not None
        assert not listed[0].ready
        assert await agents_repo.get_agent(conn, uuid.uuid4()) is None
    rows = await env.rows("SELECT state FROM agent_status WHERE agent_id = %s", (a.id,))
    assert [r["state"] for r in rows] == ["unknown"]


async def test_restart_of_deleting_session_fails(env):
    c = await env.session("alpha")
    await env.rec.reconcile_once()
    agent = (await env.agents(c.id))[0]
    env.rec.pre_discard = _never
    await env.delete(c.id)
    cmd = await insert_command(env.pool, agent.id, kind="restart")
    await env.rec.reconcile_once()
    async with env.pool.connection() as conn:
        assert await queue.claim_command(conn, ["restart"]) is None
    row = (await env.rows("SELECT status, result FROM commands WHERE id = %s", (cmd["id"],)))[0]
    assert row["status"] == "failed" and row["result"]["error"] == "session_deleting"
    assert env.kube.deleted("Pod") == []


async def _never(session) -> bool:
    return False


# ---------------------------------------------------------------- LightkubeApi over HTTP


def _lightkube(handler) -> LightkubeApi:
    config = KubeConfig.from_dict(
        {
            "current-context": "c",
            "clusters": [{"name": "k", "cluster": {"server": "http://kube.test"}}],
            "contexts": [{"name": "c", "context": {"cluster": "k", "user": "u"}}],
            "users": [{"name": "u", "user": {}}],
        }
    )
    client = AsyncClient(config, transport=httpx2.MockTransport(handler))
    return LightkubeApi(client)


def _status(code: int, reason: str) -> httpx2.Response:
    return httpx2.Response(
        code,
        json={
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "code": code,
            "reason": reason,
            "message": f"{reason} for test",
        },
    )


async def test_lightkube_apply_is_server_side_with_field_manager_and_force():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        body = json.loads(request.content)
        body["metadata"]["uid"] = "u-1"
        return httpx2.Response(200, json=body)

    kube = _lightkube(handler)
    obj = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "agent-alpha-config", "namespace": "agents", "labels": {"a": "b"}},
        "data": {"k": "v"},
    }
    out = await kube.apply(obj)
    req = seen[0]
    assert req.method == "PATCH"
    assert req.url.path == "/api/v1/namespaces/agents/configmaps/agent-alpha-config"
    assert req.url.params["fieldManager"] == "agents-orchestrator"
    assert req.url.params["force"] == "true"
    assert req.headers["content-type"] == "application/apply-patch+yaml"
    assert out["metadata"]["uid"] == "u-1" and out["data"] == {"k": "v"}

    await kube.apply(
        {
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "agent-alpha", "namespace": "agents"},
            "spec": {
                "selector": {"matchLabels": {"a": "b"}},
                "serviceName": "agent-alpha",
                "template": {
                    "metadata": {"labels": {"a": "b"}},
                    "spec": {"containers": [{"name": "c", "image": "i"}]},
                },
            },
        }
    )
    assert seen[1].url.path == "/apis/apps/v1/namespaces/agents/statefulsets/agent-alpha"
    await kube.aclose()


async def test_lightkube_merge_patch_is_a_json_merge_patch():
    seen: list[httpx2.Request] = []
    sts = {
        "apiVersion": "apps/v1",
        "kind": "StatefulSet",
        "metadata": {"name": "agent-alpha", "namespace": "agents"},
        "spec": {
            "selector": {"matchLabels": {"a": "b"}},
            "serviceName": "agent-alpha",
            "updateStrategy": {"type": "OnDelete"},
            "template": {
                "metadata": {"labels": {"a": "b"}},
                "spec": {"containers": [{"name": "c", "image": "i"}]},
            },
        },
    }

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(200, json=sts)

    kube = _lightkube(handler)
    patch = {"spec": {"updateStrategy": {"type": "OnDelete", "rollingUpdate": None}}}
    out = await kube.merge_patch("StatefulSet", "agents", "agent-alpha", patch)
    (req,) = seen
    assert req.method == "PATCH"
    assert req.url.path == "/apis/apps/v1/namespaces/agents/statefulsets/agent-alpha"
    assert req.headers["content-type"] == "application/merge-patch+json"
    assert req.url.params["fieldManager"] == "agents-orchestrator"
    assert json.loads(req.content) == patch  # `rollingUpdate: null` removes the field
    assert out["spec"]["updateStrategy"] == {"type": "OnDelete"}
    await kube.aclose()


async def test_lightkube_get_list_delete_and_errors():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        path = request.url.path
        if path.endswith("/missing"):
            return _status(404, "NotFound")
        if "/secrets" in path:
            return _status(403, "Forbidden")
        if request.method == "GET" and path == "/api/v1/namespaces/agents/pods":
            return httpx2.Response(
                200,
                json={
                    "kind": "PodList",
                    "apiVersion": "v1",
                    "metadata": {},
                    "items": [
                        {
                            "metadata": {"name": "agent-alpha-0", "namespace": "agents"},
                            "status": {"phase": "Running"},
                        }
                    ],
                },
            )
        if request.method == "DELETE":
            return httpx2.Response(
                200, json={"kind": "Status", "apiVersion": "v1", "status": "Success"}
            )
        if request.method == "GET" and path.endswith("/pods/agent-alpha-0/log"):
            return httpx2.Response(200, text="one\ntwo\n")
        return _status(500, "InternalError")

    kube = _lightkube(handler)
    assert await kube.get_object("ConfigMap", "agents", "missing") is None
    assert await kube.delete("PersistentVolumeClaim", "agents", "missing") is False
    assert await kube.delete("Service", "agents", "agent-alpha") is True
    assert seen[-1].url.path == "/api/v1/namespaces/agents/services/agent-alpha"
    pods = await kube.list_pods("agents", session_labels("alpha"))
    assert [p["metadata"]["name"] for p in pods] == ["agent-alpha-0"]
    selector = seen[-1].url.params["labelSelector"]
    assert set(selector.split(",")) == {
        "agents.szymonrichert.pl/session=alpha",
        "app.kubernetes.io/managed-by=agents-orchestrator",
    }
    with pytest.raises(Forbidden):
        await kube.delete("Secret", "agents", "agent-alpha-ccw")
    with pytest.raises(KubeError):
        await kube.get_object("Service", "agents", "boom")
    log = await kube.read_pod_log("agents", "agent-alpha-0", 50)
    assert log == "one\ntwo"
    assert seen[-1].url.params["tailLines"] == "50"
    with pytest.raises(KubeError):
        await kube.list_objects("Deployment", "agents", {})
    await kube.aclose()


def test_lightkube_default_client_uses_env_config(monkeypatch, tmp_path):
    cfg = tmp_path / "kubeconfig"
    cfg.write_text(
        "apiVersion: v1\nkind: Config\ncurrent-context: c\n"
        "clusters: [{name: k, cluster: {server: 'http://from-kubeconfig.test'}}]\n"
        "contexts: [{name: c, context: {cluster: k, user: u}}]\n"
        "users: [{name: u, user: {}}]\n"
    )
    monkeypatch.setenv("KUBECONFIG", str(cfg))
    kube = LightkubeApi()
    assert kube.client._client.config.cluster.server == "http://from-kubeconfig.test"


async def test_reconcile_pass_releases_a_held_note_once_the_replacement_is_up(env):
    """A self-restart note stays held through the restart itself and is released by a later
    pass, once the replacement agent is ready with a wrapper session attached after it."""
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    (agent,) = await env.agents(c.id)
    (note,) = await env.rows(
        "INSERT INTO messages (session_id, text, not_before)"
        " VALUES (%s, 'note', now() + interval '1 day') RETURNING id",
        (c.id,),
    )
    cmd = await insert_command(env.pool, agent.id, kind="restart")
    await env.rows(
        "UPDATE commands SET note_message_id = %s WHERE id = %s RETURNING id",
        (note["id"], cmd["id"]),
    )

    async def held():
        row = (
            await env.rows(
                "SELECT not_before > now() AS held FROM messages WHERE id = %s", (note["id"],)
            )
        )[0]
        return row["held"]

    await env.rec.reconcile_once()  # the pod is deleted; the replacement is not attached yet
    assert env.kube.deleted("Pod") == ["agent-alpha-0"]
    assert await held()
    await env.rows(
        "UPDATE agents SET ready = true, wrapper_session_created_at = clock_timestamp()"
        " WHERE id = %s RETURNING id",
        (agent.id,),
    )
    await env.rec.reconcile_once()
    assert not await held()


# ------------------------------------------------------------ a live spec patch reaches the pods

GRAFANA_OLD = ["x", "mcp-grafana@0.1.0", "--", "-t"]
GRAFANA_NEW = ["x", "mcp-grafana@0.2.0", "--", "-t", "--disable-write"]


def _grafana(args: list[str]) -> dict:
    return {
        "wrapper": {"mcp_servers": {"grafana": {"type": "stdio", "command": "mise", "args": args}}}
    }


async def _patch_args(env: Env, session: sessions.Session, args: list[str]) -> bool:
    """The write the session PATCH ends in: replace_spec on the stored dump with the grafana
    server args replaced, no recheck."""
    (row,) = await env.rows("SELECT spec FROM sessions WHERE id = %s", (session.id,))
    stored = row["spec"]
    spec = copy.deepcopy(stored)
    spec["wrapper"]["mcp_servers"]["grafana"]["args"] = args

    async def recheck(locked) -> None:
        return None

    async with env.pool.connection() as conn:
        _, written = await sessions.replace_spec(
            conn, session.id, stored, SessionSpec.model_validate(spec), recheck
        )
    return written


def _rendered(env: Env, session: sessions.Session) -> list[dict]:
    return render_session(session, env.settings, tokens_for(env.settings, session.id))


def _hash_and_args(objs: list[dict]) -> tuple[str, list[str]]:
    by_kind = {o["kind"]: o for o in objs}
    annotations = by_kind["StatefulSet"]["spec"]["template"]["metadata"]["annotations"]
    cfg = yaml.safe_load(by_kind["ConfigMap"]["data"]["config.yaml"])
    return annotations[HASH_ANNOTATION], cfg["claude"]["mcp_servers"]["grafana"]["args"]


async def test_spec_patch_changes_rendered_config_and_hash(env):
    """A session before and after the use-case patch renders a config.yaml with the new MCP
    server args and a different config-hash annotation (the Replacer rolls on that hash)."""
    c = await env.session("alpha", replicas=1, **_grafana(GRAFANA_OLD))
    old_hash, old_args = _hash_and_args(_rendered(env, c))
    assert old_args == GRAFANA_OLD

    assert await _patch_args(env, c, GRAFANA_NEW)

    patched = await env.get(c.id)
    assert patched.generation == c.generation + 1
    new_hash, new_args = _hash_and_args(_rendered(env, patched))
    assert new_args == GRAFANA_NEW
    assert new_hash != old_hash


async def test_spec_patch_is_applied_once_by_reconcile(env):
    """One reconcile pass after the patch applies the ConfigMap and the StatefulSet with the new
    annotation; a second pass applies nothing."""
    c = await env.session("alpha", replicas=1, **_grafana(GRAFANA_OLD))
    await env.rec.reconcile_once()
    old_hash, _ = _hash_and_args(_rendered(env, c))
    sts = await env.kube.get_object("StatefulSet", "agents", "agent-alpha")
    assert sts["spec"]["template"]["metadata"]["annotations"][HASH_ANNOTATION] == old_hash

    assert await _patch_args(env, c, GRAFANA_NEW)
    env.kube.reset_records()
    await env.rec.reconcile_once()

    patched = await env.get(c.id)
    assert patched.observed_generation == patched.generation == c.generation + 1
    new_hash, new_args = _hash_and_args(_rendered(env, patched))
    kinds = {a.kind: a.obj for a in env.kube.applied()}
    assert set(kinds) == {"ConfigMap", "StatefulSet"}
    sts_applied = kinds["StatefulSet"]["spec"]["template"]["metadata"]["annotations"]
    assert sts_applied[HASH_ANNOTATION] == new_hash != old_hash
    cfg = yaml.safe_load(kinds["ConfigMap"]["data"]["config.yaml"])
    assert cfg["claude"]["mcp_servers"]["grafana"]["args"] == new_args == GRAFANA_NEW

    env.kube.reset_records()
    await env.rec.reconcile_once()
    assert env.kube.applied() == []
    assert env.kube.deletes == []


def _any_mcp_warnings(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "ccw" in r.getMessage()]


async def test_observe_warns_once_for_any_mcp_failure(env, caplog):
    await _crashing_agent(env, 2)
    await env.rec.reconcile_once()
    assert len(_any_mcp_warnings(caplog)) == 1


async def test_observe_other_step_failure_is_silent_and_untouched(env, caplog):
    c = await env.session("alpha", replicas=1)
    await env.rec.reconcile_once()
    agent = (await env.agents(c.id))[0]
    other = {"step": "create", "message": "boom", "log_tail": None}
    async with env.pool.connection() as conn:
        await agents_repo.set_start_failure(conn, agent.id, other)
    env.kube.set_pod("agent-alpha-0", ready=False, phase="Running")
    env.kube.controller_paused = True
    _crashloop(env, "agent-alpha-0", 2)
    await env.rec.reconcile_once()
    await env.rec.reconcile_once()
    assert _any_mcp_warnings(caplog) == []
    assert (await env.agents(c.id))[0].start_failure == other
