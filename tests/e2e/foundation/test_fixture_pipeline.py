"""Foundation fixture e2e pipeline tests."""

from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from pension_data.ops.foundation import run_foundation_fixture_pipeline

REPO_ROOT = Path(__file__).resolve().parents[3]
FIXTURE_DIR = Path(__file__).parent / "fixtures"


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    pythonpath_entries = [str(REPO_ROOT / "src"), str(REPO_ROOT)]
    existing = env.get("PYTHONPATH")
    if existing:
        pythonpath_entries.append(existing)
    env["PYTHONPATH"] = os.pathsep.join(pythonpath_entries)
    return env


def _load_fixture_payload(name: str) -> dict[str, object]:
    return json.loads((FIXTURE_DIR / name).read_text(encoding="utf-8"))


def test_fixture_pipeline_runs_registry_to_coverage_and_writes_artifacts(tmp_path: Path) -> None:
    ledger, artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=FIXTURE_DIR / "foundation_fixture_success.json",
        output_root=tmp_path,
        run_id="fixture-success-run",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:30+00:00",
    )

    assert ledger.status == "success"
    assert [item.stage for item in ledger.stage_metrics] == [
        "registry",
        "source_map",
        "discovery",
        "ingestion",
        "coverage",
    ]
    assert all(item.status == "ok" for item in ledger.stage_metrics)
    assert ledger.failures == ()

    for key in (
        "discovery_rows_json",
        "ingestion_summary_json",
        "coverage_readiness_json",
        "readiness_rows_csv",
        "latest_run_ledger_json",
        "run_ledger_jsonl",
    ):
        path = Path(artifact_paths[key])
        assert path.exists(), f"missing artifact file for key: {key}"

    expected_readiness_csv = tmp_path / "coverage" / "readiness_rows.csv"
    assert Path(artifact_paths["readiness_rows_csv"]) == expected_readiness_csv

    coverage_payload = json.loads(
        Path(artifact_paths["coverage_readiness_json"]).read_text(encoding="utf-8")
    )
    assert len(coverage_payload["readiness_rows"]) == 3
    assert coverage_payload["summary_by_cohort"][0]["cohort"] == "state"

    with expected_readiness_csv.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames is not None
        assert {"plan_id", "plan_period", "is_extraction_ready"} <= set(reader.fieldnames)
        csv_rows = list(reader)

    expected_rows = [
        (
            str(row["plan_id"]),
            str(row["plan_period"]),
            str(row["is_extraction_ready"]),
        )
        for row in coverage_payload["readiness_rows"]
    ]
    actual_rows = [
        (row["plan_id"], row["plan_period"], row["is_extraction_ready"]) for row in csv_rows
    ]
    assert actual_rows == expected_rows


def test_fixture_pipeline_cli_emits_readiness_csv_under_output_root(tmp_path: Path) -> None:
    output_root = tmp_path / "foundation-cli-out"
    completed = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "tools" / "foundation" / "run_fixture_pipeline.py"),
            "--fixture",
            str(FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(output_root),
            "--run-id",
            "fixture-cli-success-run",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    cli_payload = json.loads(completed.stdout)
    assert cli_payload["status"] == "success"

    expected_readiness_csv = (output_root / "coverage" / "readiness_rows.csv").resolve()
    assert cli_payload["artifacts"]["readiness_rows_csv"] == str(expected_readiness_csv)
    assert expected_readiness_csv.is_file()

    coverage_payload = json.loads(
        Path(cli_payload["artifacts"]["coverage_readiness_json"]).read_text(encoding="utf-8")
    )
    with expected_readiness_csv.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames is not None
        assert {"plan_id", "plan_period", "is_extraction_ready"} <= set(reader.fieldnames)
        csv_rows = list(reader)

    assert [
        (row["plan_id"], row["plan_period"], row["is_extraction_ready"]) for row in csv_rows
    ] == [
        (
            str(row["plan_id"]),
            str(row["plan_period"]),
            str(row["is_extraction_ready"]),
        )
        for row in coverage_payload["readiness_rows"]
    ]


def test_fixture_pipeline_classifies_robots_restriction_and_skips_downstream_stages(
    tmp_path: Path,
) -> None:
    ledger, artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=FIXTURE_DIR / "foundation_fixture_robots_failure.json",
        output_root=tmp_path,
        run_id="fixture-robots-failure",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:10+00:00",
    )

    assert ledger.status == "failed"
    assert len(ledger.failures) == 1
    failure = ledger.failures[0]
    assert failure.stage == "discovery"
    assert failure.category == "robots_restriction"

    stage_status = {item.stage: item.status for item in ledger.stage_metrics}
    assert stage_status["registry"] == "ok"
    assert stage_status["source_map"] == "ok"
    assert stage_status["discovery"] == "error"
    assert stage_status["ingestion"] == "skipped"
    assert stage_status["coverage"] == "skipped"

    latest_ledger = json.loads(
        Path(artifact_paths["latest_run_ledger_json"]).read_text(encoding="utf-8")
    )
    assert latest_ledger["status"] == "failed"
    assert latest_ledger["failures"][0]["category"] == "robots_restriction"
    assert "readiness_rows_csv" not in artifact_paths
    assert not (tmp_path / "coverage" / "readiness_rows.csv").exists()


def test_fixture_pipeline_domain_validation_allows_source_urls_with_port(tmp_path: Path) -> None:
    payload = _load_fixture_payload("foundation_fixture_success.json")
    discovered_rows = payload["discovered_records"]
    assert isinstance(discovered_rows, list)
    ingestion_rows = payload["ingestion_items"]
    assert isinstance(ingestion_rows, list)

    replacements: dict[str, str] = {}
    for row in discovered_rows:
        assert isinstance(row, dict)
        source_url = row.get("source_url")
        assert isinstance(source_url, str)
        if source_url.startswith("https://reports.ca.gov/"):
            updated = source_url.replace("https://reports.ca.gov/", "https://reports.ca.gov:443/")
            row["source_url"] = updated
            replacements[source_url] = updated

    for row in ingestion_rows:
        assert isinstance(row, dict)
        source_url = row.get("source_url")
        if isinstance(source_url, str) and source_url in replacements:
            row["source_url"] = replacements[source_url]
        revised = row.get("revised_of_source_url")
        if isinstance(revised, str) and revised in replacements:
            row["revised_of_source_url"] = replacements[revised]

    fixture_path = tmp_path / "fixture-with-port.json"
    fixture_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "source_map.csv").write_text(
        (FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, _artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-port-host",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:30+00:00",
    )
    assert ledger.status == "success"


def test_fixture_pipeline_contradictory_third_party_available_official_is_not_extraction_ready(
    tmp_path: Path,
) -> None:
    payload = _load_fixture_payload("foundation_fixture_success.json")
    contradictory_url = "https://reports.ca.gov/pensions/ca-pers-fy2023-third-party.pdf"
    discovered_rows = payload["discovered_records"]
    ingestion_rows = payload["ingestion_items"]
    assert isinstance(discovered_rows, list)
    assert isinstance(ingestion_rows, list)
    discovered_rows.append(
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2023",
            "cohort": "state",
            "source_url": contradictory_url,
            "source_authority_tier": "high-confidence-third-party",
            "official_resolution_state": "available_official",
            "expected_plan_identity": "CA-PERS",
            "observed_plan_identity": "CA-PERS",
            "mismatch_reason": None,
        }
    )
    ingestion_rows.append(
        {
            "plan_id": "CA-PERS",
            "plan_period": "FY2023",
            "source_url": contradictory_url,
            "fetched_at": "2026-02-01T00:00:00Z",
            "byte_size": 64000,
            "revised_of_source_url": None,
        }
    )

    fixture_path = tmp_path / "fixture-contradictory-authority.json"
    fixture_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "source_map.csv").write_text(
        (FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-contradictory-authority",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:30+00:00",
    )
    assert ledger.status == "success"

    discovery_payload = json.loads(
        Path(artifact_paths["discovery_rows_json"]).read_text(encoding="utf-8")
    )
    contradictory_discovery = next(
        row for row in discovery_payload if row["source_url"] == contradictory_url
    )
    assert contradictory_discovery["source_validation_errors"]
    assert "available_official requires source_authority_tier" in "; ".join(
        contradictory_discovery["source_validation_errors"]
    )
    official_discovery = [
        row for row in discovery_payload if row["source_url"] != contradictory_url
    ]
    assert official_discovery
    assert all(not row["source_validation_errors"] for row in official_discovery)

    coverage_payload = json.loads(
        Path(artifact_paths["coverage_readiness_json"]).read_text(encoding="utf-8")
    )
    contradictory_readiness = next(
        row
        for row in coverage_payload["readiness_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_period"] == "FY2023"
    )
    assert contradictory_readiness["is_extraction_ready"] is False
    assert contradictory_readiness["readiness_state"] == "blocked_source"
    assert contradictory_readiness["extraction_blocker_reason"] == "authority_resolution_mismatch"

    contradictory_gap = next(
        row
        for row in coverage_payload["annual_report_gap_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2023
    )
    assert contradictory_gap["coverage_gap_state"] == "partial"
    assert contradictory_gap["annual_report_source_url"] == contradictory_url

    contradictory_plan_year = next(
        row
        for row in coverage_payload["plan_year_readiness_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2023
    )
    assert contradictory_plan_year["is_extraction_ready"] is False
    assert contradictory_plan_year["readiness_state"] == "blocked_source"
    assert contradictory_plan_year["extraction_blocker_reason"] == "authority_resolution_mismatch"

    official_readiness = [
        row for row in coverage_payload["readiness_rows"] if row["plan_period"] == "FY2024"
    ]
    assert official_readiness
    assert all(row["is_extraction_ready"] for row in official_readiness)

    mirror_readiness = next(
        row for row in coverage_payload["readiness_rows"] if row["plan_id"] == "TX-ERS"
    )
    assert mirror_readiness["readiness_state"] == "ready"
    assert mirror_readiness["extraction_blocker_reason"] == ""


def test_fixture_pipeline_fails_when_source_map_plan_id_is_not_in_registry(tmp_path: Path) -> None:
    source_map_with_unknown_plan = (FIXTURE_DIR / "source_map.csv").read_text(
        encoding="utf-8"
    ) + "ZZ-UNKNOWN,Unknown Plan,ZZ-UNKNOWN,https://unknown.example.org,reports.ca.gov,annual_report,single_page,5,1,official,,,,\n"
    source_map_path = tmp_path / "source_map_with_unknown.csv"
    source_map_path.write_text(source_map_with_unknown_plan, encoding="utf-8")

    fixture_payload = _load_fixture_payload("foundation_fixture_success.json")
    fixture_payload["source_map_seed"] = source_map_path.name
    fixture_path = tmp_path / "fixture-invalid-source-map.json"
    fixture_path.write_text(json.dumps(fixture_payload, indent=2, sort_keys=True), encoding="utf-8")

    # Registry seed is referenced relatively by fixture path, so copy it next to the temp fixture.
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, _artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-registry-mismatch",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:10+00:00",
    )
    assert ledger.status == "failed"
    assert len(ledger.failures) == 1
    assert ledger.failures[0].stage == "source_map"
    assert ledger.failures[0].category == "source_map_breakage"
    assert "not present in registry seed" in ledger.failures[0].message


def test_fixture_pipeline_fails_when_source_map_seed_host_identities_conflict(
    tmp_path: Path,
) -> None:
    source_map_text = (FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8")
    conflict_row = (
        "CA-PERS,California Public Employees' Retirement System,TX-ERS,"
        "https://reports.ca.gov/conflict-path,reports.ca.gov,annual_report,single_page,5,1,official,,,,\n"
    )
    source_map_path = tmp_path / "source_map_conflict.csv"
    source_map_path.write_text(source_map_text + conflict_row, encoding="utf-8")

    fixture_payload = _load_fixture_payload("foundation_fixture_success.json")
    fixture_payload["source_map_seed"] = source_map_path.name
    fixture_path = tmp_path / "fixture-source-map-identity-conflict.json"
    fixture_path.write_text(json.dumps(fixture_payload, indent=2, sort_keys=True), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, _artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-source-map-identity-conflict",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:10+00:00",
    )
    assert ledger.status == "failed"
    assert len(ledger.failures) == 1
    assert ledger.failures[0].stage == "source_map"
    assert ledger.failures[0].category == "source_map_breakage"
    assert "conflicting expected_plan_identity" in ledger.failures[0].message


@pytest.mark.parametrize(
    "align_row_expected_identity",
    [False, True],
    ids=["observed_only_mismatch", "both_identities_match_ca_pers"],
)
def test_fixture_pipeline_blocks_unflagged_tx_ers_plan_identity_mismatch(
    tmp_path: Path,
    align_row_expected_identity: bool,
) -> None:
    payload = _load_fixture_payload("foundation_fixture_success.json")
    discovered_rows = payload["discovered_records"]
    assert isinstance(discovered_rows, list)

    tx_rows = [
        row for row in discovered_rows if isinstance(row, dict) and row.get("plan_id") == "TX-ERS"
    ]
    assert len(tx_rows) == 1
    tx_rows[0]["observed_plan_identity"] = "CA-PERS"
    if align_row_expected_identity:
        tx_rows[0]["expected_plan_identity"] = "CA-PERS"
    assert tx_rows[0]["mismatch_reason"] is None

    fixture_path = tmp_path / "fixture-tx-ers-identity-mismatch.json"
    fixture_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "source_map.csv").write_text(
        (FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-tx-ers-identity-mismatch",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:30+00:00",
    )
    assert ledger.status == "success"

    coverage_payload = json.loads(
        Path(artifact_paths["coverage_readiness_json"]).read_text(encoding="utf-8")
    )
    tx_readiness = next(
        row
        for row in coverage_payload["readiness_rows"]
        if row["plan_id"] == "TX-ERS" and row["plan_period"] == "FY2024"
    )
    assert tx_readiness["mismatch_reason"] == "wrong_plan"
    assert tx_readiness["extraction_blocker_reason"] == "wrong_plan"
    assert tx_readiness["readiness_state"] == "blocked_quality"
    assert tx_readiness["is_extraction_ready"] is False

    tx_plan_year = next(
        row
        for row in coverage_payload["plan_year_readiness_rows"]
        if row["plan_id"] == "TX-ERS" and row["plan_year"] == 2024
    )
    assert tx_plan_year["extraction_blocker_reason"] == "wrong_plan"
    assert tx_plan_year["readiness_state"] == "blocked_quality"
    assert tx_plan_year["is_extraction_ready"] is False

    ca_readiness = [
        row for row in coverage_payload["readiness_rows"] if row["plan_id"] == "CA-PERS"
    ]
    assert len(ca_readiness) == 2
    assert all(row["readiness_state"] == "ready" for row in ca_readiness)
    assert all(row["is_extraction_ready"] is True for row in ca_readiness)
    assert all(row["extraction_blocker_reason"] == "" for row in ca_readiness)

    ca_plan_year = next(
        row
        for row in coverage_payload["plan_year_readiness_rows"]
        if row["plan_id"] == "CA-PERS" and row["plan_year"] == 2024
    )
    assert ca_plan_year["readiness_state"] == "ready"
    assert ca_plan_year["is_extraction_ready"] is True
    assert ca_plan_year["extraction_blocker_reason"] == ""

    assert coverage_payload["summary_by_cohort"][0]["mismatch_count"] == 1

    discovery_metric = next(item for item in ledger.stage_metrics if item.stage == "discovery")
    assert discovery_metric.error_count == 0

    discovery_payload = json.loads(
        Path(artifact_paths["discovery_rows_json"]).read_text(encoding="utf-8")
    )
    tx_discovery = next(row for row in discovery_payload if row["plan_id"] == "TX-ERS")
    assert tx_discovery["expected_plan_identity"] == "TX-ERS"
    assert tx_discovery["observed_plan_identity"] == "CA-PERS"
    assert tx_discovery["mismatch_reason"] == "wrong_plan"
    assert tx_discovery["source_validation_errors"] == []

    ca_discovery = [row for row in discovery_payload if row["plan_id"] == "CA-PERS"]
    assert len(ca_discovery) == 2
    assert all(row["mismatch_reason"] == "" for row in ca_discovery)
    assert all(row["source_validation_errors"] == [] for row in ca_discovery)


def test_fixture_pipeline_discovery_records_source_map_validation_errors_in_ledger(
    tmp_path: Path,
) -> None:
    payload = _load_fixture_payload("foundation_fixture_success.json")
    discovered_rows = payload["discovered_records"]
    assert isinstance(discovered_rows, list)

    tx_row = next(
        row for row in discovered_rows if isinstance(row, dict) and row.get("plan_id") == "TX-ERS"
    )
    tx_row["observed_plan_identity"] = "CA-PERS"
    tx_row["mismatch_reason"] = "stale_period"
    tx_row["source_authority_tier"] = "high-confidence-third-party"

    fixture_path = tmp_path / "fixture-tx-ers-conflicting-reason.json"
    fixture_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "source_map.csv").write_text(
        (FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    ledger, artifact_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=tmp_path,
        run_id="fixture-tx-ers-conflicting-reason",
        started_at="2026-03-02T00:00:00+00:00",
        completed_at="2026-03-02T00:00:30+00:00",
    )
    assert ledger.status == "success"
    discovery_metric = next(item for item in ledger.stage_metrics if item.stage == "discovery")
    assert discovery_metric.error_count == 2

    discovery_payload = json.loads(
        Path(artifact_paths["discovery_rows_json"]).read_text(encoding="utf-8")
    )
    tx_discovery = next(row for row in discovery_payload if row["plan_id"] == "TX-ERS")
    assert tx_discovery["source_validation_errors"] == [
        "available_official requires source_authority_tier of 'official' or 'official-mirror'",
        "observed_plan_identity is only valid when mismatch_reason is wrong_plan",
    ]
