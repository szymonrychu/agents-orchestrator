"""Entrypoint and manual overrides of a preset's spec at session create (S-128).

`merge` is the one rule: field by field, preset < entrypoint < manual, a field left out or
null at a level inheriting from the level below. It never mutates its inputs.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any, Literal, NamedTuple

from agents_orchestrator import preset_policy
from agents_orchestrator.api import schemas
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.spec import (
    Resources,
    drop_overtaken_soft,
    parse_quantity,
    resources_filled,
    soft_overtaken,
)

log = logging.getLogger(__name__)

MANUAL = "manual"
ENTRYPOINT = "entrypoint"
_SECTIONS = ("requests", "limits")
# the fields an agent or service level may only tighten (`_check_tighter`)
_TIGHTEN = ("usage_quota", "resources", "max_replicas")

# user: free; service: a calling service's manual overrides, it cannot vouch that a human wrote
# them, so tighten-only; agent: tighten-only and no other start prompt on a privileged preset.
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
) -> None:
    """usage_quota, resources and max_replicas may only be tightened relative to the preset,
    each judged by its effective value (deploy defaults filled in; 403 `override_not_tighter`).
    Of the resources only the keys the level overrides are judged."""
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
    if fields.get("max_replicas", 0) > preset_ceiling(raw):
        looser.append("max_replicas")
    if looser:
        raise ApiError(
            403,
            "override_not_tighter",
            "an agent may only tighten these preset limits: " + ", ".join(looser),
            extra={"fields": looser},
        )


def _check_privileged(raw: dict[str, Any], fields: dict[str, Any]) -> None:
    """An agent may not give a privileged preset another start prompt (403 `privileged_target`);
    an empty prompt and none are the same."""
    if not preset_policy.privileged(raw):
        return
    prompts = [
        f
        for f in ("start_prompt", "start_prompt_append")
        if f in fields
        and (fields[f] or None) != ((raw.get(f) or None) if f == "start_prompt" else None)
    ]
    if prompts:
        raise ApiError(
            403,
            "privileged_target",
            "only a human can start a preset with kube_cluster_access, kube_namespace_access"
            " or docker on with another start prompt",
            extra={"fields": prompts},
        )


def _log_soft_drop(what: str, soft: int, default_quota: int, quiet: bool) -> None:
    log.log(
        logging.DEBUG if quiet else logging.INFO,
        "%s: soft limit %s%% dropped, not below the default hard limit %s%%",
        what,
        soft,
        default_quota,
    )


def _fields(raw: dict[str, Any], level: Level, default_quota: int, quiet: bool) -> dict[str, Any]:
    """The fields `level` sets, normalised: a soft limit the default hard limit has overtaken is
    dropped from its usage_quota, a usage_quota left empty (explicit {}, all-null keys or emptied
    by that drop) inherits like an absent one, empty resources sections are left out (nothing
    left: the resources inherit), and on a static preset replicas and max_replicas move together
    (one given sets both)."""
    fields = level.overrides.model_dump(mode="json", exclude_none=True)
    quota = level.overrides.usage_quota
    if soft_overtaken(quota, default_quota):
        _log_soft_drop(f"override {level.origin}", quota.seven_day_soft_pct, default_quota, quiet)
        del fields["usage_quota"]["seven_day_soft_pct"]
    if not fields.get("usage_quota", True):
        del fields["usage_quota"]
    if "resources" in fields:
        fields["resources"] = {s: v for s, v in fields["resources"].items() if v}
        if not fields["resources"]:
            del fields["resources"]
    if raw.get("static") and ("replicas" in fields) != ("max_replicas" in fields):
        size = fields.get("replicas", fields.get("max_replicas"))
        fields["replicas"] = fields["max_replicas"] = size
    return fields


def merge(
    raw: dict[str, Any],
    levels: list[Level],
    *,
    default_quota: int,
    default_resources: Mapping[str, Mapping[str, str]],
    preset_name: str,
    quiet: bool = False,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The raw preset spec (`replicas` set) with the `levels` (lowest first: entrypoint, then
    manual) applied, and for each field that differs from the preset the `value` the session
    runs with (for start_prompt and start_prompt_append the winning override's) and the
    `origin` of the winning override (a field not in the map is the preset's).

    `start_prompt` replaces (empty: none); `start_prompt_append` is joined after the resulting
    prompt with a blank line, or is the prompt alone. `usage_quota` replaces the preset's object
    whole unless empty (then it inherits); the preset's overtaken soft limit is dropped here too.
    `resources` sets the overridden cpu and memory entries and keeps the rest. Each non-user
    level is checked against the preset, not the level below (`_check_tighter`, and
    `_check_privileged` for an agent). `quiet` logs the soft-limit drops at DEBUG (the check
    route). See `_fields` for the normalisation and `_applied` for replicas."""
    kept = drop_overtaken_soft(raw, default_quota)
    if kept is not raw:
        _log_soft_drop(
            f"preset {preset_name}", raw["usage_quota"]["seven_day_soft_pct"], default_quota, quiet
        )
        raw = kept
    values: dict[str, Any] = {}
    origins: dict[str, str] = {}
    ranks: dict[str, int] = {}
    for rank, level in enumerate(levels, 1):
        fields = _fields(raw, level, default_quota, quiet)
        if level.writer == "agent":
            _check_privileged(raw, fields)
        if level.writer != "user" and any(f in fields for f in _TIGHTEN):
            _check_tighter(raw, fields, default_quota, default_resources)
        if "resources" in fields:
            fields["resources"] = _merged_resources(values.get("resources"), fields["resources"])
        values.update(fields)
        origins.update(dict.fromkeys(fields, level.origin))
        ranks.update(dict.fromkeys(fields, rank))
    out = _applied(raw, values, ranks)
    ran = {f: values[f] if f.startswith("start_prompt") else out[f] for f in origins}
    return out, {
        f: {"value": ran[f], "origin": origin}
        for f, origin in origins.items()
        if _changes(raw, f, ran[f])
    }


def _set_keys(quota: Mapping[str, Any] | None) -> dict[str, Any]:
    return {k: v for k, v in (quota or {}).items() if v is not None}


def _quantities(resources: Mapping[str, Any] | None) -> dict[tuple[str, str], Any]:
    resources = resources or {}
    return {
        (s, k): parse_quantity(v)
        for s in _SECTIONS
        for k, v in (resources.get(s) or {}).items()
        if v is not None
    }


def _changes(raw: dict[str, Any], field: str, value: Any) -> bool:
    """Whether the session's `field` at `value` differs from the preset's spec `raw`: null keys
    and empty sections count as unset, quantities are compared parsed ('2' is '2000m')."""
    if field == "start_prompt_append":
        return bool(value)
    if field == "start_prompt":
        return (value or None) != (raw.get("start_prompt") or None)
    if field == "usage_quota":
        return _set_keys(value) != _set_keys(raw.get(field))
    if field == "resources":
        return _quantities(value) != _quantities(raw.get(field))
    if field == "max_replicas":
        return value != preset_ceiling(raw)
    return raw.get(field) != value


def _applied(raw: dict[str, Any], values: dict[str, Any], ranks: dict[str, int]) -> dict[str, Any]:
    """`raw` with the merged override `values` set (see `merge`); `ranks` is the level each value
    came from (the preset is 0).

    The effective max_replicas is the override, else the preset's ceiling, and is written as the
    session's max_replicas. A replicas above it is 422 `overrides_replicas_above_max` when set at
    the same or a higher level than the ceiling, else clamped to it. On a static preset both
    must end equal (422 `overrides_static_replicas`)."""
    out = {**raw, **{f: values[f] for f in ("model", "effort", "usage_quota") if f in values}}
    if "resources" in values:
        out["resources"] = _merged_resources(raw.get("resources"), values["resources"])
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
