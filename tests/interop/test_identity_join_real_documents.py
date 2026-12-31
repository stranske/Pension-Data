"""Identity join on the OKFPRS 2024 public ACFR manager table (real_documents stage)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from pension_data.interop.identity_join import load_identity_map, resolve_names
from pension_data.interop.manager_table import (
    discover_manager_table_pages,
    extract_manager_rows,
)

ROOT = Path(__file__).resolve().parents[2]
PDF = ROOT / "tests" / "fixtures" / "public_corpus" / "okfprs" / "2024-Combined-ACFR-OKFF.pdf"
EXPECTED = ROOT / "tests" / "fixtures" / "public_corpus" / "okfprs" / "expected_identities.json"
PINNED_MAP = (
    ROOT
    / "tests"
    / "fixtures"
    / "upstream"
    / "manager-database"
    / "real_documents"
    / "identity-map-manager.json"
)
PINS = ROOT / "tests" / "fixtures" / "upstream" / "PINS.json"
EXPECTED_SHA256 = "f8f1041378a21e85715ff022099917a411baeff87fec08b57a479ac50445728f"


def test_manager_table_rows_match_the_page() -> None:
    payload = json.loads(EXPECTED.read_text(encoding="utf-8"))
    assert payload["document_sha256"] == EXPECTED_SHA256
    page_index = payload["page_zero_based"]
    digest = hashlib.sha256(PDF.read_bytes()).hexdigest()
    assert digest == EXPECTED_SHA256

    rows = extract_manager_rows(PDF, page_index)
    expected_names = payload["names"]
    assert len(rows) >= len(expected_names)

    for index, expected in enumerate(expected_names):
        row = rows[index]
        assert row.name == expected["printed_name"]
        assert row.asset_class == "Equity"
        assert row.page == expected["page"]

    ardian = next(row for row in rows if row.name.startswith("Ardian Early Secondary"))
    assert ardian.name == "Ardian Early Secondary Fund  VI"
    assert ardian.asset_class == "Other Assets"

    garcia = next(row for row in rows if row.name == "Garcia Hamilton & Associates")
    assert garcia.asset_class == "Fixed Income"
    assert garcia.fair_value == 54_860.0
    assert garcia.fair_value_unit == "thousand_usd"

    assert discover_manager_table_pages(PDF.read_bytes()) == (page_index,)


def test_real_documents_identity_map_matches_pin() -> None:
    pins = json.loads(PINS.read_text(encoding="utf-8"))
    expected_sha = next(
        pin["sha256"]
        for pin in pins["pins"]
        if pin["name"] == "manager-database-identity-real-documents"
    )
    digest = hashlib.sha256(PINNED_MAP.read_bytes()).hexdigest()
    assert digest == expected_sha


def test_real_report_managers_resolve_through_sec_map() -> None:
    payload = json.loads(EXPECTED.read_text(encoding="utf-8"))
    page_index = payload["page_zero_based"]
    expected_names = payload["names"]

    rows = extract_manager_rows(PDF, page_index)
    printed_names = [row.name for row in rows[: len(expected_names)]]
    identity_map = load_identity_map(PINNED_MAP)
    results = resolve_names(printed_names, identity_map)

    assert len(results) == len(expected_names)
    resolved_count = sum(1 for item in expected_names if item["expected_resolved"])
    unresolved_count = len(expected_names) - resolved_count
    assert resolved_count == 4
    assert unresolved_count == 8

    for result, expected in zip(results, expected_names, strict=True):
        assert result.canonical_id == expected["expected_canonical_id"]
        assert result.resolved is expected["expected_resolved"]
