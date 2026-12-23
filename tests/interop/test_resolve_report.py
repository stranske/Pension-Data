"""Tests for python -m pension_data.interop.resolve_report."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

from pension_data.interop import resolve_report
from pension_data.interop.manager_table import ManagerRow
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


def test_controlled_rows_preserve_order_and_all_fields(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    identity_map_path = tmp_path / "identity-map.json"
    identity_map_path.write_text(
        json.dumps(
            {
                "schema_version": "identity-map/v1",
                "entity_type": "manager",
                "entries": [
                    {
                        "canonical_id": "manager:cik_0000000001",
                        "aliases": ["Alpha Capital Management LLC"],
                    },
                    {
                        "canonical_id": "manager:cik_0000000002",
                        "aliases": ["Shared Name Advisors"],
                    },
                    {
                        "canonical_id": "manager:cik_0000000003",
                        "aliases": ["Shared Name Advisors Inc."],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    pdf_path = tmp_path / "report.pdf"
    pdf_path.write_bytes(b"%PDF-1.4\n%%EOF\n")
    out_dir = tmp_path / "out"

    controlled_rows = [
        ManagerRow(name="Beta Unlisted Partners LP", asset_class="Private Equity", page=3),
        ManagerRow(name="Alpha Capital Management", asset_class="Equity", page=3),
        ManagerRow(name="Shared Name Advisors", asset_class="Fixed Income", page=3),
        ManagerRow(name="Gamma Unknown LLC", asset_class="Real Estate", page=3),
    ]

    def _fake_extract_manager_rows_from_bytes(
        pdf_bytes: bytes, page_index: int
    ) -> list[ManagerRow]:
        assert pdf_bytes == pdf_path.read_bytes()
        assert page_index == 3
        return controlled_rows

    monkeypatch.setattr(
        resolve_report, "extract_manager_rows_from_bytes", _fake_extract_manager_rows_from_bytes
    )

    exit_code = main(
        [
            "--identity-map",
            str(identity_map_path),
            "--pdf",
            str(pdf_path),
            "--page-index",
            "3",
            "--out",
            str(out_dir),
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.out == "resolved 1 of 4 (page_index 3)\n"

    payload = json.loads((out_dir / "resolutions.json").read_text(encoding="utf-8"))
    assert payload == {
        "schema_version": "pension-data-resolutions/v1",
        "pdf_sha256": hashlib.sha256(pdf_path.read_bytes()).hexdigest(),
        "identity_map_sha256": hashlib.sha256(identity_map_path.read_bytes()).hexdigest(),
        "page_index": 3,
        "total": 4,
        "resolved": 1,
        "rows": [
            {
                "printed_name": "Beta Unlisted Partners LP",
                "asset_class": "Private Equity",
                "page": 3,
                "canonical_id": "manager:unresolved_beta_unlisted_partners",
                "resolved": False,
                "reason": "no_match",
            },
            {
                "printed_name": "Alpha Capital Management",
                "asset_class": "Equity",
                "page": 3,
                "canonical_id": "manager:cik_0000000001",
                "resolved": True,
                "reason": "exact_alias",
            },
            {
                "printed_name": "Shared Name Advisors",
                "asset_class": "Fixed Income",
                "page": 3,
                "canonical_id": "manager:unresolved_shared_name_advisors",
                "resolved": False,
                "reason": "ambiguous",
            },
            {
                "printed_name": "Gamma Unknown LLC",
                "asset_class": "Real Estate",
                "page": 3,
                "canonical_id": "manager:unresolved_gamma_unknown",
                "resolved": False,
                "reason": "no_match",
            },
        ],
    }


def test_write_failure_leaves_no_partial_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    out_dir = tmp_path / "out"
    real_named_temporary_file = tempfile.NamedTemporaryFile

    class _PartialWriteFile:
        def __init__(self, wrapped: Any) -> None:
            self._wrapped = wrapped
            self.name = wrapped.name

        def __enter__(self) -> _PartialWriteFile:
            self._wrapped.__enter__()
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
            return bool(self._wrapped.__exit__(exc_type, exc, tb))

        def write(self, data: str) -> int:
            self._wrapped.write(data[:16])
            self._wrapped.flush()
            raise OSError("simulated disk full after partial write")

        def flush(self) -> None:
            self._wrapped.flush()

    def _failing_named_temporary_file(*args: Any, **kwargs: Any) -> _PartialWriteFile:
        return _PartialWriteFile(real_named_temporary_file(*args, **kwargs))

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", _failing_named_temporary_file)

    exit_code = main(_cli_args(out_dir))
    captured = capsys.readouterr()

    assert exit_code == 2
    assert "simulated disk full after partial write" in captured.err
    assert not (out_dir / "resolutions.json").exists()
    assert list(out_dir.iterdir()) == []


def test_output_hashes_match_bytes_used_for_resolution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Regression for hash-then-reparse TOCTOU (issue #1136)."""
    import io

    hashed_map = {
        "schema_version": "identity-map/v1",
        "entity_type": "manager",
        "entries": [],
    }
    parsed_map = {
        "schema_version": "identity-map/v1",
        "entity_type": "manager",
        "entries": [
            {
                "canonical_id": "manager:cik_0000000001",
                "aliases": ["Alpha Capital Management LLC"],
            }
        ],
    }
    identity_map_path = tmp_path / "identity-map.json"
    identity_map_path.write_text(json.dumps(parsed_map), encoding="utf-8")
    parsed_map_bytes = identity_map_path.read_bytes()
    hashed_map_bytes = json.dumps(hashed_map).encode("utf-8")

    pdf_path = tmp_path / "report.pdf"
    pdf_path.write_bytes(b"%PDF-1.4\n%%EOF\n")
    out_dir = tmp_path / "out"

    controlled_rows = [
        ManagerRow(name="Alpha Capital Management", asset_class="Equity", page=0),
    ]

    if hasattr(resolve_report, "extract_manager_rows_from_bytes"):

        def _fake_extract_manager_rows_from_bytes(
            pdf_bytes: bytes, page_index: int
        ) -> list[ManagerRow]:
            assert pdf_bytes == pdf_path.read_bytes()
            assert page_index == 0
            return controlled_rows

        monkeypatch.setattr(
            resolve_report,
            "extract_manager_rows_from_bytes",
            _fake_extract_manager_rows_from_bytes,
        )
    else:

        def _fake_extract_manager_rows(pdf_path_arg: Path, page_index: int) -> list[ManagerRow]:
            assert pdf_path_arg == pdf_path
            assert page_index == 0
            return controlled_rows

        monkeypatch.setattr(resolve_report, "extract_manager_rows", _fake_extract_manager_rows)

    identity_map_read_count = 0
    real_read_bytes = Path.read_bytes

    def _patched_read_bytes(self: Path) -> bytes:
        nonlocal identity_map_read_count
        if self == identity_map_path:
            identity_map_read_count += 1
            if identity_map_read_count == 1:
                return hashed_map_bytes
            return real_read_bytes(self)
        return real_read_bytes(self)

    identity_map_open_count = 0
    real_open = Path.open

    def _patched_open(self: Path, mode: str = "r", *args: object, **kwargs: object):  # noqa: ANN001
        nonlocal identity_map_open_count
        if self == identity_map_path and "b" in mode:
            identity_map_open_count += 1
            if identity_map_open_count == 1:
                return io.BytesIO(hashed_map_bytes)
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "read_bytes", _patched_read_bytes)
    monkeypatch.setattr(Path, "open", _patched_open)

    exit_code = main(
        [
            "--identity-map",
            str(identity_map_path),
            "--pdf",
            str(pdf_path),
            "--page-index",
            "0",
            "--out",
            str(out_dir),
        ]
    )
    captured = capsys.readouterr()

    assert exit_code == 0, captured.err
    payload = json.loads((out_dir / "resolutions.json").read_text(encoding="utf-8"))

    parsed_digest = hashlib.sha256(parsed_map_bytes).hexdigest()
    hashed_digest = hashlib.sha256(hashed_map_bytes).hexdigest()
    if payload["rows"][0]["resolved"]:
        assert payload["identity_map_sha256"] == parsed_digest
        assert payload["identity_map_sha256"] != hashed_digest
    else:
        assert payload["identity_map_sha256"] == hashed_digest
