"""Tests for python -m pension_data.interop.resolve_report."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from pension_data.interop.resolve_report import main

ROOT = Path(__file__).resolve().parents[2]
PDF = ROOT / "tests" / "fixtures" / "public_corpus" / "okfprs" / "2024-Combined-ACFR-OKFF.pdf"
PINNED_MAP = (
    ROOT
    / "tests"
    / "fixtures"
    / "upstream"
    / "manager-database"
    / "real_documents"
    / "identity-map-manager.json"
)
EXPECTED_RESOLVED_CANONICAL_IDS = [
    "manager:cik_0001061186",
    "manager:cik_0001316367",
    "manager:cik_0001361974",
    "manager:cik_0000003520",
]


def _cli_args(out_dir: Path, *, identity_map: Path = PINNED_MAP, page_index: int = 84) -> list[str]:
    return [
        "--identity-map",
        str(identity_map),
        "--pdf",
        str(PDF),
        "--page-index",
        str(page_index),
        "--out",
        str(out_dir),
    ]


def test_okfprs_page_resolves_four_of_sixty_two(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out_dir = tmp_path / "out"
    exit_code = main(_cli_args(out_dir))
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "resolved 4 of 62 (page_index 84)" in captured.out

    resolutions_path = out_dir / "resolutions.json"
    assert resolutions_path.is_file()
    payload = json.loads(resolutions_path.read_text(encoding="utf-8"))

    assert payload["schema_version"] == "pension-data-resolutions/v1"
    assert payload["pdf_sha256"] == hashlib.sha256(PDF.read_bytes()).hexdigest()
    assert payload["identity_map_sha256"] == hashlib.sha256(PINNED_MAP.read_bytes()).hexdigest()
    assert payload["page_index"] == 84
    assert payload["total"] == 62
    assert payload["resolved"] == 4

    rows = payload["rows"]
    assert len(rows) == 62
    for row in rows:
        assert set(row.keys()) == {
            "printed_name",
            "asset_class",
            "page",
            "canonical_id",
            "resolved",
            "reason",
        }
        assert row["page"] == 84

    resolved_ids = [row["canonical_id"] for row in rows if row["resolved"]]
    assert resolved_ids == EXPECTED_RESOLVED_CANONICAL_IDS


def test_module_runs_with_python_dash_m(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    src_root = ROOT / "src"
    python_path = os.pathsep.join(filter(None, (str(src_root), os.environ.get("PYTHONPATH"))))
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "pension_data.interop.resolve_report",
            *_cli_args(out_dir),
        ],
        capture_output=True,
        check=False,
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": python_path},
        text=True,
    )

    assert completed.returncode == 0, completed.stderr
    assert (out_dir / "resolutions.json").is_file()
    assert "resolved 4 of 62 (page_index 84)" in completed.stdout


def test_missing_identity_map_exits_two(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out_dir = tmp_path / "out"
    missing_map = tmp_path / "missing-identity-map.json"

    exit_code = main(_cli_args(out_dir, identity_map=missing_map))
    captured = capsys.readouterr()

    assert exit_code == 2
    assert captured.err.strip()
    assert not (out_dir / "resolutions.json").exists()


def test_negative_page_index_exits_two(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    out_dir = tmp_path / "out"

    exit_code = main(_cli_args(out_dir, page_index=-1))
    captured = capsys.readouterr()

    assert exit_code == 2
    assert captured.err.strip()
    assert not (out_dir / "resolutions.json").exists()
