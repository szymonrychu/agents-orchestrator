"""Every service entrypoint module imports in a fresh interpreter (no circular import)."""

from __future__ import annotations

import subprocess
import sys

MODULES = ("agents_orchestrator.dispatcher.loop", "agents_orchestrator.db.handoffs")


def test_modules_import_in_fresh_interpreter() -> None:
    for module in MODULES:
        result = subprocess.run(
            [sys.executable, "-c", f"import {module}"], capture_output=True, text=True, check=False
        )
        assert result.returncode == 0, result.stderr
