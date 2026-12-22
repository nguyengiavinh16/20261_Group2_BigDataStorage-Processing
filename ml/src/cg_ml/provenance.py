"""Which code produced a report or a model (protocol 1.5: every report names its version)."""

from __future__ import annotations

import subprocess
from pathlib import Path


def git_info(cwd: Path | None = None) -> dict:
    """{"commit": <sha or "unknown">, "dirty": <bool or None>}; never raises."""

    cwd = (cwd or Path(__file__).resolve().parents[3]).resolve()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args], cwd=cwd, capture_output=True, text=True, timeout=10, check=True
        ).stdout.strip()

    try:
        # A downloaded ZIP can sit inside an unrelated repository in the user's home.
        if Path(git("rev-parse", "--show-toplevel")).resolve() != cwd:
            return {"commit": "unknown", "dirty": None}
        return {"commit": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain"))}
    except (OSError, subprocess.SubprocessError):
        return {"commit": "unknown", "dirty": None}
