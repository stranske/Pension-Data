"""Regression tests for resolve_report input hashing (issue #1136)."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path

import pytest

from pension_data.interop import resolve_report
from pension_data.interop.manager_table import ManagerRow
from pension_data.interop.resolve_report import main


def test_output_hashes_match_bytes_used_for_resolution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Regression for hash-then-reparse TOCTOU (issue #1136)."""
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
    pdf_bytes = b"%PDF-1.4\n%%EOF\n"
    pdf_path.write_bytes(pdf_bytes)
    out_dir = tmp_path / "out"

    controlled_rows = [
        ManagerRow(name="Alpha Capital Management", asset_class="Equity", page=0),
    ]

    if hasattr(resolve_report, "extract_manager_rows_from_bytes"):

        def _fake_extract_manager_rows_from_bytes(
            pdf_bytes_arg: bytes, page_index: int
        ) -> list[ManagerRow]:
            assert pdf_bytes_arg == pdf_bytes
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
    pdf_read_count = 0
    real_read_bytes = Path.read_bytes

    def _patched_read_bytes(self: Path) -> bytes:
        nonlocal identity_map_read_count, pdf_read_count
        if self == identity_map_path:
            identity_map_read_count += 1
            if identity_map_read_count == 1:
                return hashed_map_bytes
            return real_read_bytes(self)
        if self == pdf_path:
            pdf_read_count += 1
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

    uses_bytes_pipeline = hasattr(resolve_report, "extract_manager_rows_from_bytes")

    pdf_read_count = 0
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
    pdf_digest = hashlib.sha256(pdf_bytes).hexdigest()
    # Pre-fix double-read: hash from first read (empty map) but parse from on-disk (full map).
    # Post-fix single-read: hash and parse share the first read, so resolved stays false here.
    if payload["rows"][0]["resolved"]:
        assert payload["identity_map_sha256"] == parsed_digest
        assert payload["identity_map_sha256"] != hashed_digest
    else:
        assert payload["identity_map_sha256"] == hashed_digest
    assert payload["pdf_sha256"] == pdf_digest
    if uses_bytes_pipeline:
        assert identity_map_read_count == 1, "identity map must be read once for hash and parse"
        assert pdf_read_count == 1, "PDF must be read once for hash and parse"
        assert (
            identity_map_open_count == 0
        ), "identity map must not be reopened via Path.open after single read_bytes"
