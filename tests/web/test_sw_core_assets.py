"""Service worker precache invariants for mutable workspace and runtime config paths."""

from __future__ import annotations

import subprocess
from pathlib import Path

from tests.web.sw_core_assets import assert_mutable_paths_not_in_core_assets

ROOT = Path(__file__).resolve().parents[2]
SW_PATH = ROOT / "apps" / "web" / "sw.js"


def test_core_assets_exclude_mutable_workspace_and_default_config() -> None:
    assert_mutable_paths_not_in_core_assets(SW_PATH)


def test_rg_finds_no_mutable_json_paths_in_sw_js() -> None:
    """Mirror acceptance: ``rg -n 'data/workspace.json|config/default.json' apps/web/sw.js`` has no hits."""
    proc = subprocess.run(
        [
            "rg",
            "-n",
            "data/workspace.json|config/default.json",
            "apps/web/sw.js",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1, proc.stdout
    assert proc.stdout.strip() == ""
