"""The managed-settings overlay of a session pod with its live command grants (S-230 step 2).

The wrapper replaces non-deny lists, so the preset's own `permissions.allow` entries stay in the
list and the grant rules follow them.
"""

from __future__ import annotations

import copy
from typing import Any


def compose_overlay(
    preset_overlay: dict[str, Any] | None, rules: list[str]
) -> dict[str, Any] | None:
    """The preset overlay with the grant `rules` appended once each to `permissions.allow`.

    No rules returns the preset overlay as is (None stays None). Every other key is kept.
    """
    if not rules:
        return preset_overlay
    overlay = copy.deepcopy(preset_overlay) if preset_overlay else {}
    permissions = overlay.get("permissions")
    if not isinstance(permissions, dict):
        permissions = overlay["permissions"] = {}
    allow = list(permissions.get("allow") or [])
    allow += [r for r in dict.fromkeys(rules) if r not in allow]
    permissions["allow"] = allow
    return overlay
