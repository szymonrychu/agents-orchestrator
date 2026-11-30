"""Entrypoint and manual overrides of a preset's spec at session create (S-128).

`merge` is the one rule: field by field, preset < entrypoint < manual, a field left out or
null at a level inheriting from the level below. It never mutates its inputs.
"""

from __future__ import annotations

from typing import Any

from agents_orchestrator import preset_policy
from agents_orchestrator.api import schemas
from agents_orchestrator.api.errors import ApiError

MANUAL = "manual"


def _origin(entrypoint: schemas.EntrypointRef) -> str:
    return f"entrypoint:{entrypoint.kind}:{entrypoint.ref}"


def _check_agent_level(raw: dict[str, Any], fields: dict[str, Any], default_quota: int) -> None:
    """An agent-written level (a superleader create, or a binding an agent saved) may not give a
    privileged preset another start prompt (403 `privileged_target`) and may only tighten
    usage_quota, resources and max_replicas relative to the preset (403 `override_not_tighter`)."""
    if preset_policy.privileged(raw):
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
    candidate = {**raw, **{f: fields[f] for f in ("usage_quota", "resources") if f in fields}}
    looser = preset_policy.quota_resource_changes(raw, candidate, quota_default=default_quota)
    if fields.get("max_replicas", 0) > (raw.get("max_replicas") or raw["replicas"]):
        looser.append("max_replicas")
    if looser:
        raise ApiError(
            403,
            "override_not_tighter",
            "an agent may only tighten these preset limits: " + ", ".join(looser),
            extra={"fields": looser},
        )


def merge(
    raw: dict[str, Any],
    entrypoint: schemas.EntrypointRef | None,
    manual: schemas.SessionOverrides | None,
    *,
    manual_by_agent: bool,
    default_quota: int,
) -> tuple[dict[str, Any], dict[str, str]]:
    """The raw preset spec (`replicas` set) with the entrypoint's and then the manual overrides
    applied, and the origin of each overridden field (`manual` or `entrypoint:<kind>:<ref>`;
    a field not in the map is the preset's).

    `start_prompt` replaces (empty: none); `start_prompt_append` is joined after the resulting
    prompt with a blank line, or is the prompt alone. `usage_quota` and `resources` replace the
    preset's object whole. replicas may not exceed the effective max_replicas (the override,
    else the preset's max_replicas, else its replicas; 422 `overrides_replicas_above_max`), and
    that ceiling becomes the session's max_replicas unless the preset is static. Each
    agent-written level is checked against the preset by `_check_agent_level`."""
    levels: list[tuple[str, schemas.SessionOverrides, bool]] = []
    if entrypoint is not None:
        levels.append((_origin(entrypoint), entrypoint.overrides, entrypoint.written_by == "agent"))
    if manual is not None:
        levels.append((MANUAL, manual, manual_by_agent))
    values: dict[str, Any] = {}
    origins: dict[str, str] = {}
    for origin, overrides, by_agent in levels:
        fields = overrides.model_dump(mode="json", exclude_none=True)
        if by_agent:
            _check_agent_level(raw, fields, default_quota)
        values.update(fields)
        origins.update(dict.fromkeys(fields, origin))
    return _applied(raw, values), origins


def _applied(raw: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
    """`raw` with the merged override `values` set (see `merge`)."""
    out = {
        **raw,
        **{f: values[f] for f in ("model", "effort", "usage_quota", "resources") if f in values},
    }
    if "replicas" in values or "max_replicas" in values:
        ceiling = values.get("max_replicas") or raw.get("max_replicas") or raw["replicas"]
        replicas = values.get("replicas", raw["replicas"])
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
