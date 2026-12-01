"""Verify the reviewable-findings-artifact console script resolves inside the installed package."""

from __future__ import annotations

import importlib.metadata
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _reviewable_findings_main():
    entry_points = importlib.metadata.entry_points(group="console_scripts")
    matches = [
        ep for ep in entry_points if ep.name == "reviewable-findings-artifact"
    ]
    assert len(matches) == 1, "expected exactly one reviewable-findings-artifact console script"
    return matches[0].load()


def test_installed_entry_point_help_exits_zero(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo_root = REPO_ROOT.resolve()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        sys,
        "path",
        [
            entry
            for entry in sys.path
            if entry and Path(entry).resolve() != repo_root
        ],
    )

    main = _reviewable_findings_main()
    with (
        patch.object(sys, "argv", ["reviewable-findings-artifact", "--help"]),
        pytest.raises(SystemExit) as exit_info,
    ):
        main()
    assert exit_info.value.code == 0