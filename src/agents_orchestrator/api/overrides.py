"""Entrypoint and manual overrides of a preset's spec at session create (S-128).

`merge` is the one rule: field by field, preset < entrypoint < manual, a field left out or
null at a level inheriting from the level below. It never mutates its inputs.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NamedTuple

from agents_orchestrator import preset_policy
from agents_orchestrator.api import schemas
from agents_orchestrator.api.errors import ApiError
from agents_orchestrator.spec import Resources, resources_filled

MANUAL = "manual"
ENTRYPOINT = "entrypoint"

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


def _check_tighter(
    raw: dict[str, Any],
    fields: dict[str, Any],
    default_quota: int,
    default_resources: Mapping[str, Mapping[str, str]],
) -> None:
    """usage_quota, resources and max_replicas may only be tightened relative to the preset,
    each judged by its effective value (deploy defaults filled in; 403 `override_not_tighter`)."""
    candidate = {**raw, **{f: fields[f] for f in ("usage_quota", "resources") if f in fields}}
    looser = preset_policy.quota_resource_changes(
        {**raw, "resources": _effective_resources(raw, default_resources)},
        {**candidate, "resources": _effective_resources(candidate, default_resources)},
        quota_default=default_quota,
    )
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
    """An agent may not give a privileged preset another start prompt (403 `privileged_target`)."""
    if not preset_policy.privileged(raw):
        return
    prompts = [
        f
        for f in ("start_prompt", "start_prompt_append")
        if f in fields and (fields[f] or None) != (raw.get(f) if f == "start_prompt" else None)
    ]
    if prompts:
        raise ApiError(
            403,
            "privileged_target",
            "only a human can start a preset with kube_cluster_access, kube_namespace_access"
            " or docker on with another start prompt",
            extra={"fields": prompts},
        )


def merge(
    raw: dict[str, Any],
    levels: list[Level],
    *,
    default_quota: int,
    default_resources: Mapping[str, Mapping[str, str]],
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """The raw preset spec (`replicas` set) with the `levels` (lowest first: entrypoint, then
    manual) applied, and for each overridden field the winning override `value` and its
    `origin` (a field not in the map is the preset's).

    `start_prompt` replaces (empty: none); `start_prompt_append` is joined after the resulting
    prompt with a blank line, or is the prompt alone. `usage_quota` and `resources` replace the
    preset's object whole. Each non-user level is checked against the preset, not the level
    below (`_check_tighter`, and `_check_privileged` for an agent). See `_applied` for
    replicas."""
    values: dict[str, Any] = {}
    origins: dict[str, dict[str, Any]] = {}
    for level in levels:
        fields = level.overrides.model_dump(mode="json", exclude_none=True)
        if level.writer == "agent":
            _check_privileged(raw, fields)
        if level.writer != "user":
            _check_tighter(raw, fields, default_quota, default_resources)
        values.update(fields)
        origins.update({f: {"value": v, "origin": level.origin} for f, v in fields.items()})
    return _applied(raw, values), {f: o for f, o in origins.items() if _changes(raw, f, o["value"])}


def _changes(raw: dict[str, Any], field: str, value: Any) -> bool:
    """Whether setting `field` to `value` differs from the preset's spec `raw`."""
    if field == "start_prompt_append":
        return bool(value)
    if field == "start_prompt":
        return (value or None) != (raw.get("start_prompt") or None)
    return raw.get(field) != value


def _applied(raw: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
    """`raw` with the merged override `values` set (see `merge`).

    The effective max_replicas is the override, else the preset's ceiling. An overridden
    replicas above it is 422 `overrides_replicas_above_max`; the preset's own replicas is
    clamped to it. That ceiling is written as the session's max_replicas unless the preset is
    static and max_replicas was not overridden."""
    out = {
        **raw,
        **{f: values[f] for f in ("model", "effort", "usage_quota", "resources") if f in values},
    }
    if "replicas" in values or "max_replicas" in values:
        ceiling = values.get("max_replicas") or preset_ceiling(raw)
        replicas = values.get("replicas", min(raw["replicas"], ceiling))
        if replicas > ceiling:
            raise ApiError(
                422,
                "overrides_replicas_above_max",
                f"replicas {replicas} exceeds the effective max_replicas {ceiling}",
            )
        if "max_replicas" in values or not raw.get("static"):
            out["max_replicas"] = ceiling
        out["replicas"] = replicas
    if "start_prompt" in values or values.get("start_prompt_append"):
        prompt = values["start_prompt"] if "start_prompt" in values else raw.get("start_prompt")
        if append := values.get("start_prompt_append"):
            prompt = f"{prompt}\n\n{append}" if prompt else append
        out["start_prompt"] = prompt or None
    return out
