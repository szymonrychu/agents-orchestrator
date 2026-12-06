"""O7: a superleader attaches and detaches vault entries on manageable presets through the
entry-based admin routes; the save path is the shared one (vault check, row lock, events)."""

from __future__ import annotations

import json
import logging
import uuid

import httpx
import pytest
from factories import exec_sql
from psycopg.rows import dict_row
from test_agent_session_messaging import alone
from test_api_agent import client_for as agent_client
from test_api_agent import headers
from test_api_agent import make_settings as agent_settings
from test_api_presets_vault import ENTRY, GONE, OTHER, FakeVault, ref
from test_api_sessions import assert_error, client_for

from agents_orchestrator.api.admin import ADMIN_PREFIX
from agents_orchestrator.api.app import create_app
from agents_orchestrator.db import presets as repo
from agents_orchestrator.db import sessions as sessions_repo

pytestmark = pytest.mark.critical

P = "/api/v1/presets"
A = f"{ADMIN_PREFIX}/presets"
HARBOR = "44444444-4444-4444-8444-444444444444"
CANARY = "canary-value-must-never-show"


class ListingVault(FakeVault):
    """The fake vault that also lists its entries (GET /vault/v1/entries)."""

    def __init__(self):
        super().__init__()
        self.entries[HARBOR] = ("harbor", {"HARBOR_PASSWORD", "HARBOR_USER"}, None)
        self.listed = 0
        self.listing = None  # O8: a canned answer for GET /vault/v1/entries
        self.queries = []
        self.list_refusal = None  # a canned 422 error body for GET /vault/v1/entries

    def handler(self, req: httpx.Request) -> httpx.Response:
        if self.down:
            return httpx.Response(503, text="down")
        if req.method == "GET":
            if self.list_refusal is not None:
                return httpx.Response(422, json={"error": self.list_refusal})
            self.listed += 1
            self.queries.append(req.url.params.get("q"))
            if self.listing is not None:
                return httpx.Response(200, json=self.listing)
            return httpx.Response(
                200,
                json=[
                    {
                        "id": eid,
                        "name": name,
                        "envs": [
                            {"env": e, "protected": True, "value": None} for e in sorted(envs)
                        ],
                    }
                    for eid, (name, envs, _) in self.entries.items()
                ],
            )
        return super().handler(req)


@pytest.fixture
def vault():
    return ListingVault()


@pytest.fixture
async def boss(pool):
    return await alone(pool, "o7-boss", superleader=True)


@pytest.fixture
def app(pool, dsn, vault):
    settings = agent_settings(dsn).model_copy(
        update={
            "vault_url": "http://vault",
            "vault_token": "t",
            "kube_cluster_access_enabled": True,
            "docker_image": "docker:27-dind",
            "kube_namespace_access_namespaces": ["media"],
            "kube_namespace_access_tiers": ["read"],
        }
    )
    return create_app(settings, pool, vault_transport=httpx.MockTransport(vault.handler))


@pytest.fixture
def call(app, boss):
    async def go(method, path, **kw):
        async with agent_client(app, boss.leader_ip) as http:
            return await http.request(method, path, headers=headers(boss.id), **kw)

    return go


async def make(app, name, env=None, manageable=True, labels=("team-a",), **spec):
    async with client_for(app) as main:
        r = await main.post(
            P,
            json={
                "name": name,
                "spec": {"env": env or {}, **spec},
                "superleader_manageable": manageable,
                "labels": list(labels),
            },
        )
    assert r.status_code == 201, r.text
    return r.json()


async def vault_events(pool, preset_id):
    async with pool.connection() as conn:
        return await repo.vault_events(conn, uuid.UUID(preset_id))


async def test_not_superleader_403(pool, app, vault):
    plain = await alone(pool, "o7-plain")
    await make(app, "a")
    async with agent_client(app, plain.leader_ip) as http:
        r = await http.put(f"{A}/a/vault/{ENTRY}", headers=headers(plain.id), json={})
    assert_error(r, 403, "not_superleader")
    assert vault.calls == []


async def test_not_manageable_403(app, call, vault):
    await make(app, "hidden", manageable=False)
    for method in ("PUT", "DELETE"):
        kw = {"json": {}} if method == "PUT" else {}
        assert_error(await call(method, f"{A}/hidden/vault/{ENTRY}", **kw), 403, "not_manageable")
    assert vault.calls == [] and vault.listed == 0


async def test_privileged_preset_200(app, call):
    made = await make(app, "priv", kube_cluster_access=True)
    r = await call("PUT", f"{A}/priv/vault/{ENTRY}", json={"envs": {"TOKEN": "GH"}})
    assert r.status_code == 200, r.text
    assert r.json()["spec"]["env"]["GH"] == ref()
    r = await call("DELETE", f"{A}/priv/vault/{ENTRY}")
    assert r.status_code == 200, r.text
    assert r.json() == {"id": made["id"], "version": None, "status": None}
    stored = await call("GET", f"{A}/priv")
    assert "GH" not in stored.json()["spec"]["env"]


async def test_attach_without_envs_attaches_every_env_of_the_entry(app, call, pool, vault):
    made = await make(app, "all")
    r = await call("PUT", f"{A}/all/vault/{ENTRY}", json={})
    assert r.status_code == 200, r.text
    assert r.json()["spec"]["env"] == {"TOKEN": ref(ENTRY, "TOKEN"), "USER": ref(ENTRY, "USER")}
    rows = await vault_events(pool, made["id"])
    assert sorted((x["kind"], x["data"]["env"]) for x in rows) == [
        ("preset_vault_attached", "TOKEN"),
        ("preset_vault_attached", "USER"),
    ]
    assert vault.listed == 1


async def test_attach_is_one_save(app, call, pool, monkeypatch):
    made = await make(app, "one")
    saves = []
    real = repo.update

    async def counting(*a, **kw):
        saves.append(1)
        return await real(*a, **kw)

    monkeypatch.setattr(repo, "update", counting)
    r = await call("PUT", f"{A}/one/vault/{ENTRY}", json={})
    assert r.status_code == 200, r.text
    assert len(saves) == 1
    assert r.json()["updated_at"] > made["updated_at"]
    rows = await vault_events(pool, made["id"])
    assert len([x for x in rows if x["kind"] == "preset_vault_attached"]) == 2
    assert {x["actor"] for x in rows} == {"o7-boss"}


async def test_unknown_entry_422(app, call, vault):
    await make(app, "u")
    r = await call("PUT", f"{A}/u/vault/{GONE}", json={"envs": {"TOKEN": "X"}})
    assert_error(r, 422, "vault_entry_unknown")
    assert r.json()["error"]["envs"] == ["X"] and r.json()["error"]["entries"] == [GONE]
    r = await call("PUT", f"{A}/u/vault/{GONE}", json={})
    assert_error(r, 422, "vault_entry_unknown")
    assert r.json()["error"]["entries"] == [GONE]


async def test_unknown_entry_env_422(app, call):
    await make(app, "e")
    r = await call("PUT", f"{A}/e/vault/{ENTRY}", json={"envs": {"NOPE": "X"}})
    assert_error(r, 422, "vault_env_unknown")
    assert r.json()["error"]["envs"] == ["X"]


async def test_label_mismatch_422(app, call):
    await make(app, "m", labels=())
    r = await call("PUT", f"{A}/m/vault/{ENTRY}", json={"envs": {"TOKEN": "X"}})
    assert_error(r, 422, "vault_label_mismatch")
    assert r.json()["error"]["envs"] == ["X"]
    r = await call("GET", f"{A}/m")
    assert "X" not in r.json()["spec"]["env"]


async def test_vault_down_503(app, call, vault):
    await make(app, "d")
    vault.down = True
    for body in ({}, {"envs": {"TOKEN": "X"}}):
        assert_error(await call("PUT", f"{A}/d/vault/{ENTRY}", json=body), 503, "vault_unavailable")


async def test_existing_plain_env_409_then_replace_200(app, call, pool):
    made = await make(app, "c", {"TOKEN": {"value": "plain"}, "KEEP": {"value": "k"}})
    body = {"envs": {"TOKEN": "TOKEN"}}
    r = await call("PUT", f"{A}/c/vault/{ENTRY}", json=body)
    assert_error(r, 409, "env_exists")
    assert r.json()["error"]["envs"] == ["TOKEN"]
    assert (await call("GET", f"{A}/c")).json()["spec"]["env"]["TOKEN"] == {"value": "plain"}
    r = await call("PUT", f"{A}/c/vault/{ENTRY}", json={**body, "replace": True})
    assert r.status_code == 200, r.text
    env = r.json()["spec"]["env"]
    assert env["TOKEN"] == ref() and env["KEEP"] == {"value": "k"}
    rows = await vault_events(pool, made["id"])
    assert [x["kind"] for x in rows] == ["preset_vault_attached"]


async def test_replace_plain_env_on_privileged_preset_200(app, call):
    await make(app, "pp", {"TOKEN": {"value": "plain"}}, kube_cluster_access=True)
    body = {"envs": {"TOKEN": "TOKEN"}, "replace": True}
    r = await call("PUT", f"{A}/pp/vault/{ENTRY}", json=body)
    assert r.status_code == 200, r.text
    assert r.json()["spec"]["env"]["TOKEN"] == ref()


async def test_attach_marks_a_privileged_preset_and_still_allows_it(app, call):
    await make(app, "plain-p")
    await make(app, "kube-p", kube_cluster_access=True)
    for name, want in (("plain-p", False), ("kube-p", True)):
        r = await call("PUT", f"{A}/{name}/vault/{ENTRY}", json={"envs": {"TOKEN": "TOKEN"}})
        assert r.status_code == 200, r.text
        assert r.json()["attachment_privileged"] is want


async def test_attaching_the_same_ref_again_is_not_a_conflict(app, call):
    await make(app, "same", {"TOKEN": ref()})
    r = await call("PUT", f"{A}/same/vault/{ENTRY}", json={"envs": {"TOKEN": "TOKEN"}})
    assert r.status_code == 200, r.text


async def test_repoint_to_another_entry_200_with_replace(app, call, pool):
    made = await make(app, "r", {"TOKEN": ref(ENTRY)})
    body = {"envs": {"TOKEN": "TOKEN"}}
    assert_error(await call("PUT", f"{A}/r/vault/{OTHER}", json=body), 409, "env_exists")
    r = await call("PUT", f"{A}/r/vault/{OTHER}", json={**body, "replace": True})
    assert r.status_code == 200, r.text
    assert r.json()["spec"]["env"]["TOKEN"] == ref(OTHER)
    rows = (await vault_events(pool, made["id"]))[1:]  # the first is the attach at create
    assert sorted((x["kind"], x["data"]["entry"]) for x in rows) == [
        ("preset_vault_attached", OTHER),
        ("preset_vault_detached", ENTRY),
    ]


async def test_one_entry_env_backs_several_preset_envs_across_calls(app, call, pool):
    """Binding ruling: HARBOR_PASSWORD attached as both HARBOR_PASSWORD and
    HARBOR_ADMIN_PASSWORD through two PUTs; the second keeps the first's refs."""
    made = await make(app, "harbor", {"PLAIN": {"value": "p"}})
    first = await call(
        "PUT", f"{A}/harbor/vault/{HARBOR}", json={"envs": {"HARBOR_PASSWORD": "HARBOR_PASSWORD"}}
    )
    assert first.status_code == 200, first.text
    second = await call(
        "PUT",
        f"{A}/harbor/vault/{HARBOR}",
        json={"envs": {"HARBOR_PASSWORD": "HARBOR_ADMIN_PASSWORD"}},
    )
    assert second.status_code == 200, second.text
    pw = ref(HARBOR, "HARBOR_PASSWORD")
    assert second.json()["spec"]["env"] == {
        "PLAIN": {"value": "p"},
        "HARBOR_PASSWORD": pw,
        "HARBOR_ADMIN_PASSWORD": pw,
    }
    stored = (await call("GET", f"{A}/harbor")).json()["spec"]["env"]
    assert stored == second.json()["spec"]["env"]
    rows = await vault_events(pool, made["id"])
    assert sorted((x["kind"], x["data"]["env"]) for x in rows) == [
        ("preset_vault_attached", "HARBOR_ADMIN_PASSWORD"),
        ("preset_vault_attached", "HARBOR_PASSWORD"),
    ]
    # replace only overwrites a taken name; it never drops the other refs
    third = await call(
        "PUT",
        f"{A}/harbor/vault/{HARBOR}",
        json={"envs": {"HARBOR_USER": "HARBOR_USER"}, "replace": True},
    )
    assert third.status_code == 200, third.text
    assert set(third.json()["spec"]["env"]) == {
        "PLAIN",
        "HARBOR_PASSWORD",
        "HARBOR_ADMIN_PASSWORD",
        "HARBOR_USER",
    }


async def test_two_entry_envs_to_one_preset_env_422(app, call):
    await make(app, "dup")
    r = await call("PUT", f"{A}/dup/vault/{ENTRY}", json={"envs": {"TOKEN": "X", "USER": "X"}})
    assert r.status_code == 422, r.text


async def test_detach_by_entry_and_by_env(app, call, pool):
    made = await make(app, "det")
    pw = "HARBOR_PASSWORD"
    await call("PUT", f"{A}/det/vault/{HARBOR}", json={"envs": {pw: pw}})
    await call("PUT", f"{A}/det/vault/{HARBOR}", json={"envs": {pw: "ADMIN_PW"}})
    await call("PUT", f"{A}/det/vault/{ENTRY}", json={"envs": {"TOKEN": "TOKEN"}})
    r = await call("DELETE", f"{A}/det/vault/{HARBOR}?env=ADMIN_PW")
    assert r.status_code == 200, r.text
    assert set((await call("GET", f"{A}/det")).json()["spec"]["env"]) == {pw, "TOKEN"}
    assert_error(await call("DELETE", f"{A}/det/vault/{HARBOR}?env=ADMIN_PW"), 404, "not_attached")
    r = await call("DELETE", f"{A}/det/vault/{HARBOR}")
    assert set((await call("GET", f"{A}/det")).json()["spec"]["env"]) == {"TOKEN"}
    rows = await vault_events(pool, made["id"])
    detached = sorted(x["data"]["env"] for x in rows if x["kind"] == "preset_vault_detached")
    assert detached == ["ADMIN_PW", pw]


async def test_detach_of_nothing_404(app, call):
    await make(app, "none", {"TOKEN": {"value": "plain"}, "X": ref(OTHER)})
    assert_error(await call("DELETE", f"{A}/none/vault/{ENTRY}"), 404, "not_attached")
    # a plain env of the same name is not a ref to the entry
    assert_error(await call("DELETE", f"{A}/none/vault/{ENTRY}?env=TOKEN"), 404, "not_attached")
    assert_error(await call("DELETE", f"{A}/nope/vault/{ENTRY}"), 404, "not_found")


async def test_generic_put_with_a_ref_obeys_the_same_checks(app, call):
    await make(app, "gen")
    body = {"name": "gen", "spec": {"env": {"X": ref(GONE)}}}
    assert_error(await call("PUT", f"{A}/gen", json=body), 422, "vault_entry_unknown")
    body = {"name": "gen", "spec": {"env": {"X": ref(ENTRY)}}, "labels": []}
    assert_error(await call("PUT", f"{A}/gen", json=body), 422, "vault_label_mismatch")
    body = {"name": "gen", "spec": {"env": {"X": ref(ENTRY)}}}
    assert (await call("PUT", f"{A}/gen", json=body)).status_code == 200


async def test_admin_call_carries_vault_names_only(app, call, pool, boss, caplog):
    caplog.set_level(logging.INFO)
    await make(app, "aud")
    await call("PUT", f"{A}/aud/vault/{ENTRY}", json={"envs": {"TOKEN": "GH"}})
    await call("DELETE", f"{A}/aud/vault/{ENTRY}")
    async with pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT data FROM events WHERE session_id = %s AND type = 'admin_call' ORDER BY id",
            (boss.id,),
        )
        rows = [r["data"] for r in await cur.fetchall()]
    touched = [{"env": "GH", "entry": ENTRY, "entry_env": "TOKEN"}]
    assert [(r["method"], r["status"], r["vault"]) for r in rows] == [
        ("PUT", 200, touched),
        ("DELETE", 200, touched),
    ]
    assert CANARY not in json.dumps(rows)
    lines = [r.getMessage() for r in caplog.records if r.getMessage().startswith("admin ")]
    assert len(lines) == 2 and all(f"'entry': '{ENTRY}'" in line for line in lines)


async def test_concurrent_change_is_retried(app, call, monkeypatch):
    made = await make(app, "race", {"PLAIN": {"value": "p"}})
    real, calls = repo.update, []

    async def racing(conn, pid, name, spec, flag, labels, expected, project, recheck):
        if not calls:
            calls.append(1)
            other = {"env": {"PLAIN": {"value": "q"}}}
            async with app.state.pool.connection() as c:  # another writer, own transaction
                await real(c, pid, name, other, None, None, None, None)
        return await real(conn, pid, name, spec, flag, labels, expected, project, recheck)

    monkeypatch.setattr(repo, "update", racing)
    r = await call("PUT", f"{A}/race/vault/{ENTRY}", json={"envs": {"TOKEN": "TOKEN"}})
    assert r.status_code == 200, r.text
    assert r.json()["id"] == made["id"]
    assert r.json()["spec"]["env"] == {"PLAIN": {"value": "q"}, "TOKEN": ref()}


# ----------------------------------------------------------------------- O8: vault_list relay

V = f"{ADMIN_PREFIX}/vault"
READABLE = "canary-readable-host.example"
E_OPEN, E_OTHER, E_FREE, E_HIDDEN = (
    f"{n}{n}{n}{n}{n}{n}{n}{n}-0000-4000-8000-000000000000" for n in "abcd"
)


def listed(eid, name, labels, attachments, protected=False):
    return {
        "id": eid,
        "name": name,
        "labels": labels,
        "envs": [
            {"env": "HOST", "protected": protected, "value": None if protected else READABLE},
            {"env": "TOKEN", "protected": True, "value": None},
        ],
        "attachments": attachments,
    }


def att(preset_id, name="p"):
    return {"preset_id": preset_id, "preset_name": name, "env": "HOST", "entry_env": "HOST"}


async def test_vault_list_names_every_entry_and_marks_the_callers_project_ones(app, call, vault):
    mine = await make(app, "mine")
    vault.listing = [
        listed(E_OPEN, "open", [], [att(mine["id"])]),
        listed(E_FREE, "tagged", ["team-a"], [att(mine["id"])]),
        listed(E_OTHER, "other-project", ["project:other"], [att(mine["id"])]),
        listed(E_HIDDEN, "own-project", ["project:default", "project:other"], []),
    ]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    # decision 388 (T-120): the superleader reads every entry, so other projects' entries are
    # listed (without values) instead of dropped
    assert [e["name"] for e in r.json()["entries"]] == [
        "open",
        "tagged",
        "other-project",
        "own-project",
    ]


async def test_vault_list_keeps_readable_values_of_the_callers_extra_projects(
    app, call, vault, pool, boss
):
    """A superleader that also belongs to project `other` (T-120 Q5) keeps readable values of
    its entries; the third project's entry is listed without values."""
    await exec_sql(pool, "INSERT INTO projects (slug, name) VALUES ('other', 'Other')")
    async with pool.connection() as conn:
        await sessions_repo.set_extra_projects(conn, boss.id, ["other"])
    mine = await make(app, "mine")
    vault.listing = [
        listed(E_OTHER, "other-project", ["project:other"], [att(mine["id"])]),
        listed(E_HIDDEN, "third-project", ["project:third"], [att(mine["id"])]),
    ]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    got = {e["name"]: e for e in r.json()["entries"]}
    assert [e["value"] for e in got["other-project"]["envs"]] == [READABLE, None]
    assert [e["value"] for e in got["third-project"]["envs"]] == [None, None]


async def test_vault_list_hides_readable_values_unless_attached_to_a_manageable_preset(
    app, call, vault
):
    mine = await make(app, "mine")
    locked = await make(app, "locked", manageable=False)
    vault.listing = [
        listed(E_OPEN, "attached", [], [att(mine["id"]), att(locked["id"], "locked")]),
        listed(E_FREE, "unattached", [], []),
        listed(E_OTHER, "only-hidden", [], [att(locked["id"], "locked")]),
        listed(E_HIDDEN, "unknown-attachments", [], None),
    ]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    got = {e["name"]: e for e in r.json()["entries"]}
    assert {e["env"]: e["value"] for e in got["attached"]["envs"]} == {
        "HOST": READABLE,
        "TOKEN": None,
    }
    for name in ("unattached", "only-hidden", "unknown-attachments"):
        assert [(e["env"], e["protected"], e["value"]) for e in got[name]["envs"]] == [
            ("HOST", False, None),
            ("TOKEN", True, None),
        ]
    assert [(a["preset_id"], a["manageable"]) for a in got["attached"]["attachments"]] == [
        (mine["id"], True),
        (locked["id"], False),
    ]
    assert [(a["preset_id"], a["manageable"]) for a in got["only-hidden"]["attachments"]] == [
        (locked["id"], False)
    ]
    assert got["unknown-attachments"]["attachments"] is None
    assert r.text.count(READABLE) == 1


async def test_vault_list_marks_privileged_attachments(app, call, vault):
    plain = await make(app, "plain-p")
    kube = await make(app, "kube-p", kube_cluster_access=True)
    ns = await make(app, "ns-p", session_messaging=True)
    vault.listing = [
        listed(
            E_OPEN,
            "multi",
            [],
            [att(plain["id"]), att(kube["id"], "kube-p"), att(ns["id"], "ns-p")],
        )
    ]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    got = r.json()["entries"][0]["attachments"]
    assert [(a["preset_id"], a["privileged"]) for a in got] == [
        (plain["id"], False),
        (kube["id"], True),
        (ns["id"], False),
    ]


async def test_vault_list_privileged_marks_docker_and_namespace_access_flags(app, call, vault):
    docker = await make(app, "docker-p", docker=True)
    ns = await make(app, "nsacc-p", kube_namespace_access={"media": ["read"]})
    vault.listing = [
        listed(E_OPEN, "multi", [], [att(docker["id"], "docker-p"), att(ns["id"], "nsacc-p")])
    ]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    got = r.json()["entries"][0]["attachments"]
    assert [(a["preset_id"], a["privileged"]) for a in got] == [
        (docker["id"], True),
        (ns["id"], True),
    ]


async def test_vault_list_null_attachments_stay_null_and_hide_values(call, vault):
    vault.listing = [listed(E_OPEN, "null-att", [], None)]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    entry = r.json()["entries"][0]
    assert entry["attachments"] is None
    assert [e["value"] for e in entry["envs"]] == [None, None]


async def test_vault_list_to_reattach_includes_unmanageable(app, call, pool):
    mine = await make(app, "mine")
    locked = await make(app, "locked", manageable=False)
    await make(app, "clean")
    async with pool.connection() as conn:
        await repo.set_vault_reattach(conn, uuid.UUID(mine["id"]), ["B_KEY", "A_KEY"])
        await repo.set_vault_reattach(conn, uuid.UUID(locked["id"]), ["X_KEY"])
    r = await call("GET", V)
    assert sorted(r.json()["to_reattach"], key=lambda x: x["preset_name"]) == [
        {
            "preset_id": locked["id"],
            "preset_name": "locked",
            "envs": ["X_KEY"],
            "manageable": False,
        },
        {
            "preset_id": mine["id"],
            "preset_name": "mine",
            "envs": ["A_KEY", "B_KEY"],
            "manageable": True,
        },
    ]


async def test_vault_list_superleader_sees_other_project_entry_without_values(app, call, vault):
    mine = await make(app, "mine")
    foreign = listed(E_OTHER, "other-project", ["project:other"], [att(mine["id"])])
    foreign["envs"] = [
        {"env": "HOST", "protected": False, "value": READABLE},
        {"env": "TOKEN", "protected": True, "value": CANARY},
    ]
    vault.listing = [foreign]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    entry = r.json()["entries"][0]
    assert entry["name"] == "other-project"
    assert [(e["env"], e["value"]) for e in entry["envs"]] == [("HOST", None), ("TOKEN", None)]
    assert READABLE not in r.text
    assert CANARY not in r.text


async def test_vault_list_own_project_readable_value_kept(app, call, vault):
    mine = await make(app, "mine")
    vault.listing = [listed(E_OPEN, "own", ["project:default"], [att(mine["id"])])]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    assert [e["value"] for e in r.json()["entries"][0]["envs"]] == [READABLE, None]


async def test_vault_attachment_on_unmanageable_listed_with_manageable_false(app, call, vault):
    locked = await make(app, "locked", manageable=False)
    vault.listing = [listed(E_OPEN, "own", [], [att(locked["id"], "locked")])]
    r = await call("GET", V)
    assert r.status_code == 200, r.text
    entry = r.json()["entries"][0]
    assert [(a["preset_id"], a["manageable"], a["privileged"]) for a in entry["attachments"]] == [
        (locked["id"], False, False)
    ]
    assert [e["value"] for e in entry["envs"]] == [None, None]


async def test_vault_list_forwards_q(call, vault):
    vault.listing = []
    r = await call("GET", V, params={"q": "harbor"})
    assert r.status_code == 200 and r.json() == {"entries": [], "to_reattach": []}
    assert vault.queries == ["harbor"]


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
async def test_vault_list_other_methods_405_and_never_reach_the_vault(call, vault, method):
    r = await call(method, V)
    assert r.status_code == 405
    assert vault.calls == [] and vault.listed == 0


async def test_vault_list_not_superleader_403(pool, app, vault):
    plain = await alone(pool, "o8-plain")
    async with agent_client(app, plain.leader_ip) as http:
        r = await http.get(V, headers=headers(plain.id))
    assert_error(r, 403, "not_superleader")
    assert vault.listed == 0


async def test_vault_list_upstream_failures(call, vault):
    vault.down = True
    assert_error(await call("GET", V), 503, "upstream_unavailable")
    vault.down = False
    vault.listing = {"not": "a list"}
    assert_error(await call("GET", V), 502, "upstream_shape")
    vault.listing = ["not-an-object"]
    assert_error(await call("GET", V), 502, "upstream_shape")


async def test_vault_list_vault_refusal_is_503_vault_unavailable(call, vault):
    vault.list_refusal = {"code": "vault_entry_unknown", "message": "upstream detail"}
    r = await call("GET", V)
    assert_error(r, 503, "vault_unavailable")
    assert "upstream detail" not in r.text
    assert "vault_entry_unknown" not in r.text


async def test_vault_list_unconfigured_503(pool, dsn, boss):
    app = create_app(agent_settings(dsn), pool)
    async with agent_client(app, boss.leader_ip) as http:
        r = await http.get(V, headers=headers(boss.id))
    assert_error(r, 503, "upstream_unconfigured")
