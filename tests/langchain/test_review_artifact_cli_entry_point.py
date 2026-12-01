"""Verify the reviewable-findings-artifact console script resolves inside the installed package."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

_ENTRY_POINT_PROBE = """
import importlib.metadata
import sys

entry_points = importlib.metadata.entry_points(group="console_scripts")
matches = [ep for ep in entry_points if ep.name == "reviewable-findings-artifact"]
assert len(matches) == 1, "expected exactly one reviewable-findings-artifact console script"
main = matches[0].load()
sys.argv = ["reviewable-findings-artifact", "--help"]
try:
    main()
except SystemExit as exc:
    raise SystemExit(exc.code if exc.code is not None else 0) from None
"""


def _subprocess_env_without_repo_root() -> dict[str, str]:
    env = dict(os.environ)
    repo_root = REPO_ROOT.resolve()
    if "PYTHONPATH" in env:
        trimmed = [
            entry
            for entry in env["PYTHONPATH"].split(os.pathsep)
            if entry and Path(entry).resolve() != repo_root
        ]
        if trimmed:
            env["PYTHONPATH"] = os.pathsep.join(trimmed)
        else:
            env.pop("PYTHONPATH", None)
    return env


def test_installed_entry_point_help_exits_zero(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, "-c", _ENTRY_POINT_PROBE],
        cwd=tmp_path,
        env=_subprocess_env_without_repo_root(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout
