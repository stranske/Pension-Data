"""Service worker precache invariants for mutable workspace and runtime config paths."""

from __future__ import annotations

from pathlib import Path

from tests.web.sw_core_assets import assert_mutable_paths_not_in_core_assets

ROOT = Path(__file__).resolve().parents[2]
SW_PATH = ROOT / "apps" / "web" / "sw.js"


def test_core_assets_exclude_mutable_workspace_and_default_config() -> None:
    """Mirror acceptance: mutable JSON paths must not appear inside ``CORE_ASSETS``."""
    assert_mutable_paths_not_in_core_assets(SW_PATH)
