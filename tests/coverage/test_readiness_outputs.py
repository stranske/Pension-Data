"""Tests for extraction-readiness outputs and cohort metrics."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from pension_data.coverage.readiness import (
    build_publication_artifacts,
    build_readiness_artifacts,
    derive_extraction_blocker_reason,
    derive_readiness_state,
    write_coverage_artifacts,
)
from pension_data.langchain.review_artifact import (
    build_extraction_quality_dashboard_artifact,
    validate_reviewable_findings_artifact,
)
from pension_data.quality.anomaly_rules import TimeSeriesPoint
from pension_data.sources.schema import SourceMapRecord


def _fixture_records() -> list[SourceMapRecord]:
    return [
        SourceMapRecord(
            plan_id="CA-PERS",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.gov/ca.pdf",
            source_authority_tier="official",
            official_resolution_state="available_official",
            expected_plan_identity="CA-PERS",
        ),
        SourceMapRecord(
            plan_id="TX-ERS",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.com/tx-third-party.pdf",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="available_non_official_only",
            expected_plan_identity="TX-ERS",
            mismatch_reason="non_official_only",
        ),
        SourceMapRecord(
            plan_id="AS-GERF",
            plan_period="FY2024",
            cohort="territory",
            source_url="https://example.com/as-not-found",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="not_found",
            expected_plan_identity="AS-GERF",
            mismatch_reason=None,
        ),
        SourceMapRecord(
            plan_id="OR-SERS",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.gov/or-official.pdf",
            source_authority_tier="official",
            official_resolution_state="available_official",
            expected_plan_identity="OR-SERS",
            observed_plan_identity=None,
            mismatch_reason="stale_period",
        ),
        SourceMapRecord(
            plan_id="WA-SRS",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.gov/wa-official.pdf",
            source_authority_tier="official",
            official_resolution_state="available_official",
            expected_plan_identity="WA-SRS",
            observed_plan_identity="WA-SRS-ALT",
            mismatch_reason="wrong_plan",
        ),
    ]


def _system_type_lookup() -> dict[str, str]:
    return {
        "ca-pers": "public-pension",
        "tx-ers": "public-pension",
        "as-gerf": "public-pension",
        "or-sers": "public-pension",
        "wa-srs": "teacher-pension",
    }


def _fixture_points() -> list[TimeSeriesPoint]:
    return [
        TimeSeriesPoint(
            plan_id="CA-PERS",
            period="2024",
            observed_at=datetime(2025, 1, 1, tzinfo=UTC),
            funded_ratio=0.82,
            allocations={"public_equity": 0.45, "fixed_income": 0.35},
            confidence=0.95,
            evidence_refs=("doc:ca:2024",),
            provenance={"source_url": "https://example.gov/ca-2024.pdf"},
        ),
        TimeSeriesPoint(
            plan_id="CA-PERS",
            period="2025",
            observed_at=datetime(2026, 1, 1, tzinfo=UTC),
            funded_ratio=0.69,
            allocations={"public_equity": 0.58, "fixed_income": 0.22},
            confidence=0.90,
            evidence_refs=("doc:ca:2025",),
            provenance={"source_url": "https://example.gov/ca-2025.pdf"},
        ),
    ]


def test_readiness_rows_and_summary_are_deterministic() -> None:
    records = _fixture_records()
    first = build_readiness_artifacts(
        records,
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    second = build_readiness_artifacts(
        list(reversed(records)),
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    assert first == second


def test_readiness_outputs_include_expected_states_and_cohort_metrics() -> None:
    artifacts = build_readiness_artifacts(
        _fixture_records(),
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    readiness_rows = artifacts["readiness_rows"]
    summary_rows = artifacts["summary_by_cohort"]

    assert readiness_rows == [
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2024",
            "cohort": "state",
            "system_type": "public-pension",
            "official_resolution_state": "available_official",
            "source_authority_tier": "official",
            "mismatch_reason": "",
            "extraction_blocker_reason": "",
            "is_extraction_ready": True,
            "readiness_state": "ready",
        },
        {
            "plan_id": "OR-SERS",
            "plan_period": "FY2024",
            "cohort": "state",
            "system_type": "public-pension",
            "official_resolution_state": "available_official",
            "source_authority_tier": "official",
            "mismatch_reason": "stale_period",
            "extraction_blocker_reason": "stale_period",
            "is_extraction_ready": False,
            "readiness_state": "blocked_quality",
        },
        {
            "plan_id": "TX-ERS",
            "plan_period": "FY2024",
            "cohort": "state",
            "system_type": "public-pension",
            "official_resolution_state": "available_non_official_only",
            "source_authority_tier": "high-confidence-third-party",
            "mismatch_reason": "non_official_only",
            "extraction_blocker_reason": "non_official_only",
            "is_extraction_ready": False,
            "readiness_state": "blocked_source",
        },
        {
            "plan_id": "WA-SRS",
            "plan_period": "FY2024",
            "cohort": "state",
            "system_type": "teacher-pension",
            "official_resolution_state": "available_official",
            "source_authority_tier": "official",
            "mismatch_reason": "wrong_plan",
            "extraction_blocker_reason": "wrong_plan",
            "is_extraction_ready": False,
            "readiness_state": "blocked_quality",
        },
        {
            "plan_id": "AS-GERF",
            "plan_period": "FY2024",
            "cohort": "territory",
            "system_type": "public-pension",
            "official_resolution_state": "not_found",
            "source_authority_tier": "high-confidence-third-party",
            "mismatch_reason": "",
            "extraction_blocker_reason": "official_source_unresolved",
            "is_extraction_ready": False,
            "readiness_state": "blocked_source",
        },
    ]
    assert summary_rows == [
        {
            "cohort": "state",
            "total_plan_periods": 4,
            "unresolved_official_count": 1,
            "mismatch_count": 3,
            "unresolved_official_rate": 0.25,
            "mismatch_rate": 0.75,
            "stale_period_rate": 0.25,
            "total_plan_years": 8,
            "missing_year_count": 4,
            "partial_year_count": 1,
            "full_year_count": 3,
            "missing_year_rate": 0.5,
            "partial_year_rate": 0.125,
        },
        {
            "cohort": "territory",
            "total_plan_periods": 1,
            "unresolved_official_count": 1,
            "mismatch_count": 0,
            "unresolved_official_rate": 1.0,
            "mismatch_rate": 0.0,
            "stale_period_rate": 0.0,
            "total_plan_years": 2,
            "missing_year_count": 2,
            "partial_year_count": 0,
            "full_year_count": 0,
            "missing_year_rate": 1.0,
            "partial_year_rate": 0.0,
        },
    ]
    assert artifacts["summary_by_system_type"] == [
        {
            "system_type": "public-pension",
            "total_plan_periods": 4,
            "unresolved_official_count": 2,
            "mismatch_count": 2,
            "unresolved_official_rate": 0.5,
            "mismatch_rate": 0.5,
            "stale_period_rate": 0.25,
            "total_plan_years": 8,
            "missing_year_count": 5,
            "partial_year_count": 1,
            "full_year_count": 2,
            "missing_year_rate": 0.625,
            "partial_year_rate": 0.125,
        },
        {
            "system_type": "teacher-pension",
            "total_plan_periods": 1,
            "unresolved_official_count": 0,
            "mismatch_count": 1,
            "unresolved_official_rate": 0.0,
            "mismatch_rate": 1.0,
            "stale_period_rate": 0.0,
            "total_plan_years": 2,
            "missing_year_count": 1,
            "partial_year_count": 0,
            "full_year_count": 1,
            "missing_year_rate": 0.5,
            "partial_year_rate": 0.0,
        },
    ]


def test_extraction_blocker_reason_distinguishes_unresolved_official_sources() -> None:
    records = _fixture_records()
    reason_by_plan = {
        record.plan_id: derive_extraction_blocker_reason(record) for record in records
    }

    assert reason_by_plan == {
        "AS-GERF": "official_source_unresolved",
        "CA-PERS": "",
        "OR-SERS": "stale_period",
        "TX-ERS": "non_official_only",
        "WA-SRS": "wrong_plan",
    }


def test_valid_non_official_only_wins_over_contradictory_available_official_same_plan_year() -> (
    None
):
    third_party_url = "https://example.com/zz-third-party-valid.pdf"
    records = [
        SourceMapRecord(
            plan_id="ZZ-TEST",
            plan_period="FY2024",
            cohort="state",
            source_url=third_party_url,
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="available_non_official_only",
            expected_plan_identity="ZZ-TEST",
            mismatch_reason="non_official_only",
        ),
        SourceMapRecord(
            plan_id="ZZ-TEST",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.com/zz-contradictory-official.pdf",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="available_official",
            expected_plan_identity="ZZ-TEST",
            mismatch_reason=None,
        ),
    ]
    artifacts = build_readiness_artifacts(
        records,
        target_years=(2024,),
        system_type_by_plan_id={"zz-test": "public-pension"},
    )
    gap_row = artifacts["annual_report_gap_rows"][0]
    assert gap_row["plan_id"] == "ZZ-TEST"
    assert gap_row["plan_year"] == 2024
    assert gap_row["official_resolution_state"] == "available_non_official_only"
    assert gap_row["annual_report_source_url"] == third_party_url

    readiness_row = artifacts["plan_year_readiness_rows"][0]
    assert readiness_row["plan_id"] == "ZZ-TEST"
    assert readiness_row["plan_year"] == 2024
    assert readiness_row["extraction_blocker_reason"] == "non_official_only"


def _dual_official_ready_and_stale_records(
    *,
    ready_url: str,
    stale_url: str,
    stale_first: bool,
) -> list[SourceMapRecord]:
    ready = SourceMapRecord(
        plan_id="CA-PERS",
        plan_period="FY2024",
        cohort="state",
        source_url=ready_url,
        source_authority_tier="official",
        official_resolution_state="available_official",
        expected_plan_identity="CA-PERS",
    )
    stale = SourceMapRecord(
        plan_id="CA-PERS",
        plan_period="FY2024",
        cohort="state",
        source_url=stale_url,
        source_authority_tier="official",
        official_resolution_state="available_official",
        expected_plan_identity="CA-PERS",
        mismatch_reason="stale_period",
    )
    return [stale, ready] if stale_first else [ready, stale]


def _assert_plan_year_readiness_consistent_with_dashboard(
    records: list[SourceMapRecord],
    run_root: Path,
    *,
    expected_ready_url: str,
) -> None:
    artifacts = build_readiness_artifacts(
        records,
        target_years=(2024,),
        system_type_by_plan_id=_system_type_lookup(),
    )
    readiness_row = next(
        row
        for row in artifacts["plan_year_readiness_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2024
    )
    gap_row = next(
        row
        for row in artifacts["annual_report_gap_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2024
    )
    assert readiness_row["readiness_state"] == "ready"
    assert readiness_row["is_extraction_ready"] is True
    assert readiness_row["extraction_blocker_reason"] == ""
    assert gap_row["annual_report_source_url"] == expected_ready_url
    assert gap_row["coverage_gap_state"] == "full"

    run_root.mkdir(parents=True, exist_ok=True)
    paths = write_coverage_artifacts(artifacts, output_root=run_root)
    readiness_csv_path = Path(paths["readiness_rows_csv"]).rename(run_root / "legacy_readiness.csv")
    contract_path = run_root / "persistence_contract.json"
    contract_path.write_text(
        json.dumps({"source_authority_readiness": ["plan_id", "plan_period"]}),
        encoding="utf-8",
    )
    review_artifact = build_extraction_quality_dashboard_artifact(
        generated_at="2026-11-17T00:00:00Z",
        artifact_date="2026-11-17",
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_csv_path,
    )
    validate_reviewable_findings_artifact(review_artifact)
    finding = next(
        item
        for item in review_artifact["findings"]
        if item["finding_id"] == "finding:CA-PERS:FY2024:extraction-readiness"
    )
    assert finding["value"] == 1.0
    assert finding["severity"] == "info"
    assert any("stale_period" in ref for ref in finding["provenance_refs"])
    readiness_ref = review_artifact["source_artifact_ids"][1]
    assert any(
        ref == f"{readiness_ref}#CA-PERS:FY2024:source_authority_tier=official"
        ":readiness_state=ready:extraction_blocker_reason=none"
        for ref in finding["provenance_refs"]
    )
    assert any(
        "extraction_blocker_reason=stale_period" in ref for ref in finding["provenance_refs"]
    )


def test_ready_official_wins_over_stale_official_peer_regardless_of_url_and_input_order(
    tmp_path: Path,
) -> None:
    # Stale URL sorts ahead of the ready URL so URL-only tie-break would pick blocked_quality.
    canonical_ready_url = "https://example.com/aaa-ready-official.pdf"
    canonical_stale_url = "https://example.com/zzz-stale-official.pdf"
    permutations = (
        (canonical_ready_url, canonical_stale_url, False),
        (canonical_ready_url, canonical_stale_url, True),
        (canonical_stale_url, canonical_ready_url, False),
        (canonical_stale_url, canonical_ready_url, True),
    )
    for index, (ready_url, stale_url, stale_first) in enumerate(permutations):
        records = _dual_official_ready_and_stale_records(
            ready_url=ready_url,
            stale_url=stale_url,
            stale_first=stale_first,
        )
        run_root = tmp_path / f"order-{index}"
        _assert_plan_year_readiness_consistent_with_dashboard(
            records,
            run_root,
            expected_ready_url=ready_url,
        )


def test_contradictory_available_official_wins_over_clean_not_found_same_plan_year() -> None:
    records = [
        SourceMapRecord(
            plan_id="ZZ-TEST",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.com/zz-not-found",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="not_found",
            expected_plan_identity="ZZ-TEST",
            mismatch_reason=None,
        ),
        SourceMapRecord(
            plan_id="ZZ-TEST",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.com/zz-contradictory-official.pdf",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="available_official",
            expected_plan_identity="ZZ-TEST",
            mismatch_reason=None,
        ),
    ]
    artifacts = build_readiness_artifacts(
        records,
        target_years=(2024,),
        system_type_by_plan_id={"zz-test": "public-pension"},
    )
    readiness_row = artifacts["plan_year_readiness_rows"][0]
    assert readiness_row["plan_id"] == "ZZ-TEST"
    assert readiness_row["plan_year"] == 2024
    assert readiness_row["extraction_blocker_reason"] == "authority_resolution_mismatch"


def test_available_official_third_party_without_mismatch_is_authority_resolution_mismatch() -> None:
    record = SourceMapRecord(
        plan_id="CA-PERS",
        plan_period="FY2023",
        cohort="state",
        source_url="https://example.com/ca-third-party.pdf",
        source_authority_tier="high-confidence-third-party",
        official_resolution_state="available_official",
        expected_plan_identity="CA-PERS",
        mismatch_reason=None,
    )

    assert derive_extraction_blocker_reason(record) == "authority_resolution_mismatch"
    assert derive_readiness_state(record) == "blocked_source"


def test_non_official_only_mismatch_is_always_blocked_source() -> None:
    record = SourceMapRecord(
        plan_id="TX-ERS",
        plan_period="FY2024",
        cohort="state",
        source_url="https://example.com/tx-third-party.pdf",
        source_authority_tier="high-confidence-third-party",
        official_resolution_state="available_official",
        expected_plan_identity="TX-ERS",
        mismatch_reason="non_official_only",
    )

    assert derive_extraction_blocker_reason(record) == "non_official_only"
    assert derive_readiness_state(record) == "blocked_source"


def test_annual_report_gap_rows_cover_full_partial_and_missing_states() -> None:
    artifacts = build_readiness_artifacts(
        _fixture_records(),
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )

    assert artifacts["target_year_window"] == [2023, 2024]
    gap_rows = artifacts["annual_report_gap_rows"]
    assert len(gap_rows) == 10

    ca_2024 = [row for row in gap_rows if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2024][
        0
    ]
    tx_2024 = [row for row in gap_rows if row["plan_id"] == "TX-ERS" and row["plan_year"] == 2024][
        0
    ]
    ca_2023 = [row for row in gap_rows if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2023][
        0
    ]
    assert ca_2024["coverage_gap_state"] == "full"
    assert tx_2024["coverage_gap_state"] == "partial"
    assert ca_2023["coverage_gap_state"] == "missing"


def test_plan_year_readiness_rows_expose_ready_vs_blocked_per_year() -> None:
    artifacts = build_readiness_artifacts(
        _fixture_records(),
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    readiness_by_plan_year = {
        (row["plan_id"], row["plan_year"]): row for row in artifacts["plan_year_readiness_rows"]
    }

    assert readiness_by_plan_year[("CA-PERS", 2024)]["readiness_state"] == "ready"
    assert readiness_by_plan_year[("CA-PERS", 2024)]["is_extraction_ready"] is True
    assert (
        readiness_by_plan_year[("TX-ERS", 2024)]["extraction_blocker_reason"] == "non_official_only"
    )
    assert readiness_by_plan_year[("TX-ERS", 2024)]["readiness_state"] == "blocked_source"
    assert readiness_by_plan_year[("WA-SRS", 2024)]["readiness_state"] == "blocked_quality"
    assert (
        readiness_by_plan_year[("CA-PERS", 2023)]["extraction_blocker_reason"]
        == "official_source_unresolved"
    )


def test_publication_artifacts_include_prioritized_review_queue_rows() -> None:
    artifacts = build_publication_artifacts(
        _fixture_records(),
        anomaly_points=_fixture_points(),
        queued_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    assert artifacts["anomaly_routing_status"] == "ok"
    assert artifacts["anomaly_routing_error"] == ""
    anomaly_rows = artifacts["anomaly_rows"]
    assert isinstance(anomaly_rows, list)
    assert anomaly_rows
    assert all("priority" in row for row in anomaly_rows)

    queue_rows = artifacts["review_queue_rows"]
    assert isinstance(queue_rows, list)
    assert queue_rows
    assert queue_rows[0]["priority"] in {"high", "medium", "low"}
    assert queue_rows[0]["queue_id"].startswith("review:")
    assert queue_rows[0]["created_at"] == "2026-01-02T00:00:00+00:00"


def test_publication_artifacts_do_not_block_when_anomaly_routing_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _raise_failure(_: list[TimeSeriesPoint]) -> list[object]:
        raise RuntimeError("simulated anomaly failure")

    monkeypatch.setattr("pension_data.coverage.readiness.detect_anomalies", _raise_failure)
    artifacts = build_publication_artifacts(
        _fixture_records(),
        anomaly_points=_fixture_points(),
    )

    assert artifacts["readiness_rows"]
    assert artifacts["summary_by_cohort"]
    assert artifacts["summary_by_system_type"]
    assert artifacts["anomaly_rows"] == []
    assert artifacts["review_queue_rows"] == []
    assert artifacts["anomaly_routing_status"] == "degraded"
    assert artifacts["anomaly_routing_error"] == "RuntimeError: simulated anomaly failure"


def test_write_coverage_artifacts_is_deterministic_for_json_and_csv(tmp_path: Path) -> None:
    artifacts = build_readiness_artifacts(
        _fixture_records(),
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    first_paths = write_coverage_artifacts(artifacts, output_root=tmp_path / "run-1")
    second_paths = write_coverage_artifacts(artifacts, output_root=tmp_path / "run-2")

    first_files = {
        name: Path(path).read_text(encoding="utf-8") for name, path in first_paths.items()
    }
    second_files = {
        name: Path(path).read_text(encoding="utf-8") for name, path in second_paths.items()
    }
    assert first_files == second_files
    assert "blocked_source" in first_files["readiness_rows_json"]
    assert "extraction_blocker_reason" in first_files["readiness_rows_csv"]
    assert "official_source_unresolved" in first_files["readiness_rows_json"]
    assert "plan_year,cohort,system_type" in first_files["plan_year_readiness_rows_csv"]
    assert "blocked_quality" in first_files["plan_year_readiness_rows_json"]
    assert "coverage_gap_state" in first_files["annual_report_gap_rows_csv"]
    assert "system_type,total_plan_periods" in first_files["summary_by_system_type_csv"]


def test_multi_source_readiness_csv_yields_one_review_finding_per_plan_period(
    tmp_path: Path,
) -> None:
    records = [
        *_fixture_records(),
        SourceMapRecord(
            plan_id="CA-PERS",
            plan_period="FY2024",
            cohort="state",
            source_url="https://example.com/ca-third-party.pdf",
            source_authority_tier="high-confidence-third-party",
            official_resolution_state="available_non_official_only",
            expected_plan_identity="CA-PERS",
            mismatch_reason="non_official_only",
        ),
    ]
    artifacts = build_readiness_artifacts(
        records,
        target_years=(2023, 2024),
        system_type_by_plan_id=_system_type_lookup(),
    )
    paths = write_coverage_artifacts(artifacts, output_root=tmp_path)
    # This standalone coverage export is an explicit legacy input to the dashboard.
    readiness_csv_path = Path(paths["readiness_rows_csv"]).rename(tmp_path / "legacy_readiness.csv")
    contract_path = tmp_path / "persistence_contract.json"
    contract_path.write_text(
        json.dumps({"source_authority_readiness": ["plan_id", "plan_period"]}),
        encoding="utf-8",
    )

    review_artifact = build_extraction_quality_dashboard_artifact(
        generated_at="2026-11-17T00:00:00Z",
        artifact_date="2026-11-17",
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_csv_path,
    )

    validate_reviewable_findings_artifact(review_artifact)
    finding_ids = [finding["finding_id"] for finding in review_artifact["findings"]]
    assert len(finding_ids) == len(set(finding_ids)) == 5
    ca_finding = next(
        finding for finding in review_artifact["findings"] if finding["entity"] == "CA-PERS"
    )
    assert ca_finding["finding_id"] == "finding:CA-PERS:FY2024:extraction-readiness"
    assert ca_finding["severity"] == "info"
    assert any(
        "extraction_blocker_reason=non_official_only" in ref
        for ref in ca_finding["provenance_refs"]
    )
