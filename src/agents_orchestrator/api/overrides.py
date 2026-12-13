"""Entrypoint and manual overrides of a preset's spec at session create (S-128).

`merge` is the one rule: field by field, preset < entrypoint < manual, a field left out or
null at a level inheriting from the level below. It never mutates its inputs.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple

from agents_orchestrator import preset_policy
from agents_orchestrator.api import schemas
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.spec import (
    Resources,
    drop_overtaken_soft,
    parse_quantity,
    resources_filled,
)

MANUAL = "manual"
ENTRYPOINT = "entrypoint"
_SECTIONS = ("requests", "limits")
# the fields an agent or service level may only tighten (`_check_tighter`)
_TIGHTEN = ("usage_quota", "resources", "max_replicas")
# the value an unset preset field runs with, where it is not None
_UNSET_AS = {"questions": "tasks"}
# fields whose origin shows the override's own value, not the session's whole one
_OWN_VALUE = ("start_prompt", "start_prompt_append")

# user: free; service: a calling service's manual overrides, it cannot vouch that a human wrote
# them, so tighten-only; agent: tighten-only and no other start prompt on a privileged preset.
# Only a user level adds MCP servers (S-366 D3, D-1596).
Writer = Literal["user", "service", "agent"]


class Level(NamedTuple):
    origin: str
    overrides: schemas.SessionOverrides
    writer: Writer


def entrypoint_level(entrypoint: schemas.EntrypointRef) -> Level:
    return Level(
        f"{ENTRYPOINT}:{entrypoint.kind}:{entrypoint.ref}",
        entrypoint.overrides,
        entrypoint.written_by,
    )


def preset_ceiling(raw: dict[str, Any]) -> int:
    """The preset's own replica ceiling: its max_replicas, else its replicas."""
    return raw.get("max_replicas") or raw["replicas"]


def _effective_resources(spec: dict[str, Any], defaults: Mapping[str, Mapping[str, str]]) -> dict:
    """The resources the pod of `spec` gets: empty keys filled from the deploy defaults, and a
    request still missing equal to the limit of the same key (Kubernetes defaults it so)."""
    filled = resources_filled(Resources.model_validate(spec.get("resources") or {}), defaults)
    requests = {**filled.limits, **filled.requests}
    return {"requests": requests, "limits": dict(filled.limits)}


def _merged_resources(base: Mapping[str, Any] | None, over: Mapping[str, Any]) -> dict:
    """`base` resources with the cpu and memory entries of `over` set per key; every other key
    of `base` is kept. An empty section is left out. A request of `base` that a limit of `over`
    undercuts (and `over` does not set the request) is clamped down to that limit, so lowering
    a limit never ends in a request above it."""
    base = base or {}
    merged = {s: {**(base.get(s) or {}), **(over.get(s) or {})} for s in _SECTIONS}
    over_requests = over.get("requests") or {}
    for key, limit in (over.get("limits") or {}).items():
        request = merged["requests"].get(key)
        if key not in over_requests and request and parse_quantity(request) > parse_quantity(limit):
            merged["requests"][key] = limit
    return {s: v for s, v in merged.items() if v}


def _check_tighter(
    raw: dict[str, Any],
    fields: dict[str, Any],
    default_quota: int,
    default_resources: Mapping[str, Mapping[str, str]],
    sent: schemas.SessionOverrides,
) -> None:
    """Judges usage_quota, resources and the replica ceiling: each may only be tightened relative
    to the preset, by its effective value (deploy defaults filled in; 403 `override_not_tighter`).
    Of the resources only the keys the level overrides are judged. The ceiling is the normalised
    max_replicas; on a static preset `_fields` mirrors replicas into it, so `replicas` may be
    named too."""
    candidate = dict(raw)
    if "usage_quota" in fields:
        candidate["usage_quota"] = fields["usage_quota"]
    overridden: set[str] = set()
    if "resources" in fields:
        candidate["resources"] = _merged_resources(raw.get("resources"), fields["resources"])
        overridden = {f"resources.{s}.{k}" for s, keys in fields["resources"].items() for k in keys}
    looser = [
        path
        for path in preset_policy.quota_resource_changes(
            {**raw, "resources": _effective_resources(raw, default_resources)},
            {**candidate, "resources": _effective_resources(candidate, default_resources)},
            quota_default=default_quota,
        )
        if not path.startswith("resources.") or path in overridden
    ]
    ceiling = preset_ceiling(raw)
    # the gate is the normalised max_replicas (`_fields` mirrors replicas on a static preset);
    # the sent values only choose the names reported
    if fields.get("max_replicas", 0) > ceiling:
        named = [
            name
            for name in ("replicas", "max_replicas")
            if getattr(sent, name) is not None
            and (name == "max_replicas" or raw.get("static"))
            and getattr(sent, name) > ceiling
        ]
        looser += named
    if looser:
        raise ApiError(
            403,
            "override_not_tighter",
            "agent or service overrides may only tighten these preset limits: " + ", ".join(looser),
            extra={"fields": looser},
        )


def _check_privileged(raw: dict[str, Any], fields: dict[str, Any]) -> None:
    """An agent may not give a privileged preset another start prompt (403
    `privileged_target`); an empty prompt and none are the same."""
    if not preset_policy.privileged(raw):
        return
    prompts = [
        f
        for f in ("start_prompt", "start_prompt_append")
        if f in fields and _changes(raw, f, fields[f])
    ]
    if prompts:
        raise ApiError(
            403,
            "privileged_target",
            "only a human can start a preset with kube_cluster_access, kube_namespace_access"
            " or docker on with another start prompt",
            extra={"fields": prompts},
        )


def _check_human_only(fields: dict[str, Any]) -> None:
    """Only a human adds MCP servers (S-366 D3, D-1596): an agent or service level may not set
    mcp_servers at all (403 `override_field_not_allowed`); an empty one inherits."""
    if "mcp_servers" in fields:
        raise ApiError(
            403,
            "override_field_not_allowed",
            "only a human can add MCP servers to a session: mcp_servers",
            extra={"fields": ["mcp_servers"]},
        )


def _fields(raw: dict[str, Any], level: Level) -> dict[str, Any]:
    """The fields `level` sets, normalised: a usage_quota left empty (explicit {} or all-null
    keys) inherits like an absent one, empty resources sections are left out (nothing left: the
    resources inherit), and on a static preset replicas and max_replicas move together (one
    given sets both). An empty mcp_servers inherits too."""
    fields = level.overrides.model_dump(mode="json", exclude_none=True)
    for empty in ("usage_quota", "mcp_servers"):
        if fields.get(empty) == {}:
            del fields[empty]
    if "resources" in fields:
        fields["resources"] = {s: v for s, v in fields["resources"].items() if v}
        if not fields["resources"]:
            del fields["resources"]
    if raw.get("static") and ("replicas" in fields) != ("max_replicas" in fields):
        size = fields.get("replicas", fields.get("max_replicas"))
        fields["replicas"] = fields["max_replicas"] = size
    return fields


@dataclass
class SoftDrop:
    """Where `merge` reports the overtaken soft limit it dropped: (origin, soft limit)."""

    limit: tuple[str, int] | None = None


def merge(
    raw: dict[str, Any],
    levels: list[Level],
    *,
    default_quota: int,
    default_resources: Mapping[str, Mapping[str, str]],
    soft_drop: SoftDrop | None = None,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The raw preset spec (`replicas` set) with the `levels` (lowest first: entrypoint, then
    manual) applied, and for each field that differs from the preset the `value` the session
    runs with (for start_prompt, start_prompt_append and mcp_servers the winning override's own
    value; for mcp_servers every merged entry that differs from the preset's, null keys ignored,
    its origin the highest level contributing one) and the `origin` of the winning override (a
    field not in the map is the preset's).

    `start_prompt` replaces (empty: none); `start_prompt_append` is joined after the resulting
    prompt with a blank line, or is the prompt alone. `usage_quota` replaces the preset's object
    whole unless empty (then it inherits). A weekly soft limit of the final quota that the
    default hard limit has overtaken is dropped once, whichever level set it (stored bindings
    and presets outlive a lowered default); nothing left runs on the default quota. The drop is
    recorded in `soft_drop.limit` as (origin, soft limit), the origin `preset` for the preset's
    own. The tighten check of each non-user level and the origins map both compare against the
    preset without its overtaken soft limit.
    `resources` sets the overridden cpu and memory entries and keeps the rest. `mcp_servers`
    adds its entries to the preset's wrapper.mcp_servers by name (a name the preset has is
    replaced), entries of every level kept, the higher level winning a name. Each non-user
    level is checked against the preset, not the level below (`_check_tighter`,
    `_check_human_only`, and `_check_privileged` for an agent). See `_fields` for the
    normalisation and `_applied` for replicas."""
    values: dict[str, Any] = {}
    origins: dict[str, str] = {}
    ranks: dict[str, int] = {}
    mcp_by_name: dict[str, tuple[int, str]] = {}  # mcp_servers name -> (rank, origin) that set it
    own: dict[str, Any] = {}  # each `_OWN_VALUE` field as its winning level set it
    base = drop_overtaken_soft(raw, default_quota)
    for rank, level in enumerate(levels, 1):
        fields = _fields(raw, level)
        if level.writer == "agent":
            _check_privileged(raw, fields)
        if level.writer != "user":
            _check_human_only(fields)
        if level.writer != "user" and any(f in fields for f in _TIGHTEN):
            _check_tighter(
                base,
                fields,
                default_quota,
                default_resources,
                level.overrides,
            )
        if "resources" in fields:
            fields["resources"] = _merged_resources(values.get("resources"), fields["resources"])
        own.update((f, fields[f]) for f in _OWN_VALUE if f in fields)
        if "mcp_servers" in fields:
            mcp_by_name.update(dict.fromkeys(fields["mcp_servers"], (rank, level.origin)))
            fields["mcp_servers"] = {**values.get("mcp_servers", {}), **fields["mcp_servers"]}
        values.update(fields)
        origins.update(dict.fromkeys(fields, level.origin))
        ranks.update(dict.fromkeys(fields, rank))
    applied = _applied(raw, values, ranks)
    out = drop_overtaken_soft(applied, default_quota)
    ran = {f: own[f] if f in _OWN_VALUE else out[f] for f in origins if f != "mcp_servers"}
    if "mcp_servers" in values:
        shown = {
            n: e
            for n, e in values["mcp_servers"].items()
            if _set_deep(e) != _set_deep(_mcp_servers(base).get(n))
        }
        origins.pop("mcp_servers")
        if shown:
            ran["mcp_servers"] = shown
            origins["mcp_servers"] = max(mcp_by_name[n] for n in shown)[1]
    changed = {
        f: {"value": ran[f], "origin": origin}
        for f, origin in origins.items()
        if _changes(base, f, ran[f])
    }
    if out is not applied and soft_drop is not None:
        soft = applied["usage_quota"]["seven_day_soft_pct"]
        # usage_quota replaces whole, so the level that won it supplied the soft limit
        soft_drop.limit = (origins.get("usage_quota", "preset"), soft)
    return out, changed


def _set_keys(quota: Mapping[str, Any] | None) -> dict[str, Any]:
    return {k: v for k, v in (quota or {}).items() if v is not None}


def _set_deep(value: Any) -> Any:
    """`value` without its null keys at any depth (an unset key is a null one)."""
    if isinstance(value, dict):
        return {k: _set_deep(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_set_deep(v) for v in value]
    return value


def _quantities(resources: Mapping[str, Any] | None) -> dict[tuple[str, str], Any]:
    resources = resources or {}
    return {
        (s, k): parse_quantity(v)
        for s in _SECTIONS
        for k, v in (resources.get(s) or {}).items()
        if v is not None
    }


_CHANGES: dict[str, Callable[[dict[str, Any], Any], bool]] = {
    "start_prompt_append": lambda raw, value: bool(value),
    "start_prompt": lambda raw, value: (value or None) != (raw.get("start_prompt") or None),
    "usage_quota": lambda raw, value: _set_keys(value) != _set_keys(raw.get("usage_quota")),
    "resources": lambda raw, value: _quantities(value) != _quantities(raw.get("resources")),
    "max_replicas": lambda raw, value: value != preset_ceiling(raw),
    "mcp_servers": lambda raw, value: bool(value),
}


def _changes(raw: dict[str, Any], field: str, value: Any) -> bool:
    """Whether the session's `field` at `value` differs from the preset's spec `raw`: null keys
    and empty sections count as unset, quantities are compared parsed ('2' is '2000m'), and
    mcp_servers differs when it lists any entry (`merge` lists only those differing)."""
    if compare := _CHANGES.get(field):
        return compare(raw, value)
    stored = raw.get(field)
    return (_UNSET_AS.get(field) if stored is None else stored) != value


def _mcp_servers(raw: dict[str, Any]) -> dict[str, Any]:
    return (raw.get("wrapper") or {}).get("mcp_servers") or {}


def _applied(raw: dict[str, Any], values: dict[str, Any], ranks: dict[str, int]) -> dict[str, Any]:
    """`raw` with the merged override `values` set (see `merge`); `ranks` is the level each value
    came from (the preset is 0).

    The effective max_replicas is the override, else the preset's ceiling, and is written as the
    session's max_replicas. A replicas above it is 422 `overrides_replicas_above_max` when set at
    the same or a higher level than the ceiling, else clamped to it. On a static preset both
    must end equal (422 `overrides_static_replicas`)."""
    out = {
        **raw,
        **{f: values[f] for f in ("model", "effort", "usage_quota", "questions") if f in values},
    }
    if "resources" in values:
        out["resources"] = _merged_resources(raw.get("resources"), values["resources"])
    if "mcp_servers" in values:
        servers = {**_mcp_servers(raw), **values["mcp_servers"]}
        out["wrapper"] = {**(raw.get("wrapper") or {}), "mcp_servers": servers}
    if "replicas" in values or "max_replicas" in values:
        ceiling = values.get("max_replicas") or preset_ceiling(raw)
        replicas = values.get("replicas", raw["replicas"])
        if replicas > ceiling:
            if ranks.get("replicas", 0) >= ranks.get("max_replicas", 0):
                raise ApiError(
                    422,
                    "overrides_replicas_above_max",
                    f"replicas {replicas} exceeds the effective max_replicas {ceiling}",
                )
            replicas = ceiling
        if raw.get("static") and replicas != ceiling:
            raise ApiError(
                422,
                "overrides_static_replicas",
                f"a static preset runs replicas == max_replicas, got {replicas} and {ceiling}",
            )
        out["max_replicas"] = ceiling
        out["replicas"] = replicas
    if "start_prompt" in values or values.get("start_prompt_append"):
        prompt = values["start_prompt"] if "start_prompt" in values else raw.get("start_prompt")
        if append := values.get("start_prompt_append"):
            prompt = f"{prompt}\n\n{append}" if prompt else append
        out["start_prompt"] = prompt or None
    return out
