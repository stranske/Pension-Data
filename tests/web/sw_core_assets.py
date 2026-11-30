"""Guards that mutable workspace paths stay out of the service worker precache list."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SW_PATH = ROOT / "apps" / "web" / "sw.js"

FORBIDDEN_CORE_ASSET_REFERENCES = (
    "./data/workspace.json",
    "./config/default.json",
    "data/workspace.json",
    "config/default.json",
)


def assert_mutable_paths_not_in_core_assets(sw_path: Path = DEFAULT_SW_PATH) -> None:
    """Mirror ``rg`` acceptance: mutable JSON paths must not appear inside ``CORE_ASSETS``."""
    source = sw_path.read_text(encoding="utf-8")
    start = source.index("const CORE_ASSETS = [")
    end = source.index("];", start)
    block = source[start:end]
    assert "workspace.json" not in block
    assert "default.json" not in block
    for line in block.splitlines():
        for needle in FORBIDDEN_CORE_ASSET_REFERENCES:
            assert needle not in line, f"CORE_ASSETS must not reference {needle}"
