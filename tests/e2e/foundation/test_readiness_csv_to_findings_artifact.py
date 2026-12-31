"""Fixture-proof integration tests: foundation readiness CSV -> reviewable findings artifact.

Scope note: these tests exercise checked-in fixture inputs
(``tests/e2e/foundation/fixtures/foundation_fixture_success.json`` and
``tests/parser/fixtures/calpers_fy2024_excerpt.pdf``) to prove the
producer-to-consumer contract between:

1. ``tools/foundation/run_fixture_pipeline.py`` (emits ``<output-root>/coverage/readiness_rows.csv``)
2. ``run_one_pdf_pilot`` (separately emits ``extraction_persistence/persistence_contract.json``)
3. ``reviewable-findings-artifact`` / ``pension_data.langchain.review_artifact_cli`` (consumes both paths)

Fixture execution here is fixture proof only, not live multi-plan ingestion or
production acceptance.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from pension_data.coverage.readiness import build_readiness_artifacts, write_coverage_artifacts
from pension_data.langchain import review_artifact_cli as artifact_cli
from pension_data.langchain.review_artifact import (
    ReviewableFindingsArtifactError,
    build_extraction_quality_dashboard_artifact,
    validate_reviewable_findings_artifact,
)
from pension_data.ops.foundation import run_foundation_fixture_pipeline
from pension_data.ops.one_pdf_pilot import OnePdfPilotInput, run_one_pdf_pilot
from pension_data.sources.schema import SourceMapRecord

REPO_ROOT = Path(__file__).resolve().parents[3]
FOUNDATION_FIXTURE_DIR = Path(__file__).parent / "fixtures"
CALPERS_EXCERPT_PDF = REPO_ROOT / "tests" / "parser" / "fixtures" / "calpers_fy2024_excerpt.pdf"
FOUNDATION_CLI = REPO_ROOT / "tools" / "foundation" / "run_fixture_pipeline.py"
FINDINGS_GENERATOR_CLI = (
    REPO_ROOT / "scripts" / "langchain" / "build_reviewable_findings_artifact.py"
)


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    pythonpath_entries = [str(REPO_ROOT / "src"), str(REPO_ROOT)]
    existing = env.get("PYTHONPATH")
    if existing:
        pythonpath_entries.append(existing)
    env["PYTHONPATH"] = os.pathsep.join(pythonpath_entries)
    return env


def _produce_pilot_persistence_contract(output_root: Path, *, run_id: str) -> Path:
    """Produce a genuine persistence_contract.json via the existing one-PDF pilot."""
    pilot_result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=CALPERS_EXCERPT_PDF,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-01-01",
        ),
        output_root=output_root,
        run_id=run_id,
    )
    persistence_contract_path = Path(pilot_result["persistence_contract_json"])
    assert (
        persistence_contract_path.is_file()
    ), f"one-PDF pilot did not emit persistence_contract_json: {persistence_contract_path}"
    return persistence_contract_path


def test_foundation_readiness_csv_and_one_pdf_pilot_persistence_build_findings_artifact(
    tmp_path: Path,
) -> None:
    """Fixture proof: consume foundation readiness CSV + separate one-PDF pilot persistence."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-persistence-proof",
    )

    foundation_root = tmp_path / "foundation_out"
    foundation_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-readiness-proof",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert foundation_run.returncode == 0, foundation_run.stderr

    foundation_payload = json.loads(foundation_run.stdout)
    assert foundation_payload["status"] == "success"
    readiness_csv_path = Path(foundation_payload["artifacts"]["readiness_rows_csv"])
    assert readiness_csv_path == (foundation_root / "coverage" / "readiness_rows.csv").resolve()
    assert readiness_csv_path.is_file()

    coverage_json = json.loads(
        Path(foundation_payload["artifacts"]["coverage_readiness_json"]).read_text(encoding="utf-8")
    )
    with readiness_csv_path.open("r", encoding="utf-8", newline="") as handle:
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
        for row in coverage_json["readiness_rows"]
    ]

    output_artifact_path = tmp_path / "reviewable-findings" / "extraction-quality-dashboard.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--generated-at",
            "2026-11-30T00:00:00Z",
            "--artifact-date",
            "2026-11-30",
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode == 0, generator_run.stderr
    assert output_artifact_path.is_file()

    artifact = json.loads(output_artifact_path.read_text(encoding="utf-8"))
    validate_reviewable_findings_artifact(artifact)
    assert artifact["source_artifact_ids"] == [
        persistence_contract_path.as_posix(),
        readiness_csv_path.as_posix(),
    ]
    assert artifact["total_candidate_findings"] == 2
    assert artifact["truncated"] is False
    assert [finding["finding_id"] for finding in artifact["findings"]] == [
        "finding:CA-PERS:FY2024:extraction-readiness",
        "finding:TX-ERS:FY2024:extraction-readiness",
    ]
    assert all(finding["value"] == 1.0 for finding in artifact["findings"])
    assert all(finding["severity"] == "info" for finding in artifact["findings"])
    assert {action["action"] for action in artifact["langchain_actions"]} == {"explain", "compare"}


@pytest.mark.parametrize(
    "align_row_expected_identity",
    [False, True],
    ids=["observed_only_mismatch", "both_identities_match_ca_pers"],
)
def test_unflagged_tx_ers_plan_identity_mismatch_flows_to_blocked_dashboard_finding(
    tmp_path: Path,
    align_row_expected_identity: bool,
) -> None:
    """TX-ERS identity mismatch flows from readiness CSV into a warning finding."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-tx-ers-mismatch-proof",
    )

    fixture_payload = json.loads(
        (FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json").read_text(encoding="utf-8")
    )
    tx_rows = [
        row for row in fixture_payload["discovered_records"] if row.get("plan_id") == "TX-ERS"
    ]
    assert len(tx_rows) == 1
    tx_rows[0]["observed_plan_identity"] = "CA-PERS"
    if align_row_expected_identity:
        tx_rows[0]["expected_plan_identity"] = "CA-PERS"
    assert tx_rows[0]["mismatch_reason"] is None

    fixture_dir = tmp_path / "mutated_fixture"
    fixture_dir.mkdir()
    mutated_fixture_path = fixture_dir / "foundation_fixture_tx_ers_mismatch.json"
    mutated_fixture_path.write_text(
        json.dumps(fixture_payload, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    (fixture_dir / "registry_seed.csv").write_text(
        (FOUNDATION_FIXTURE_DIR / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (fixture_dir / "source_map.csv").write_text(
        (FOUNDATION_FIXTURE_DIR / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    foundation_root = tmp_path / "foundation_out"
    foundation_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(mutated_fixture_path),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-tx-ers-mismatch-proof",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert foundation_run.returncode == 0, foundation_run.stderr

    foundation_payload = json.loads(foundation_run.stdout)
    assert foundation_payload["status"] == "success"
    readiness_csv_path = Path(foundation_payload["artifacts"]["readiness_rows_csv"])
    assert readiness_csv_path.is_file()

    with readiness_csv_path.open("r", encoding="utf-8", newline="") as handle:
        csv_rows = list(csv.DictReader(handle))
    tx_csv_row = next(row for row in csv_rows if row["plan_id"] == "TX-ERS")
    assert tx_csv_row["mismatch_reason"] == "wrong_plan"
    assert tx_csv_row["extraction_blocker_reason"] == "wrong_plan"
    assert tx_csv_row["is_extraction_ready"] == "False"
    assert tx_csv_row["readiness_state"] == "blocked_quality"

    output_artifact_path = tmp_path / "reviewable-findings" / "extraction-quality-dashboard.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--generated-at",
            "2026-11-30T00:00:00Z",
            "--artifact-date",
            "2026-11-30",
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode == 0, generator_run.stderr
    assert output_artifact_path.is_file()

    artifact = json.loads(output_artifact_path.read_text(encoding="utf-8"))
    validate_reviewable_findings_artifact(artifact)
    findings_by_id = {finding["finding_id"]: finding for finding in artifact["findings"]}

    ca_finding = findings_by_id["finding:CA-PERS:FY2024:extraction-readiness"]
    assert ca_finding["value"] == 1.0
    assert ca_finding["severity"] == "info"

    tx_finding = findings_by_id["finding:TX-ERS:FY2024:extraction-readiness"]
    assert tx_finding["value"] == 0.0
    assert tx_finding["severity"] == "warning"
    assert any(
        "extraction_blocker_reason=wrong_plan" in ref for ref in tx_finding["provenance_refs"]
    )
    assert any("readiness_state=blocked_quality" in ref for ref in tx_finding["provenance_refs"])


def test_generator_fails_closed_when_readiness_csv_is_missing(tmp_path: Path) -> None:
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-missing-readiness-proof",
    )
    missing_readiness_csv = tmp_path / "coverage" / "missing-readiness.csv"
    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"

    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(missing_readiness_csv),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert not output_artifact_path.exists()


def test_success_then_failure_on_same_root_rejects_stale_readiness_for_dashboard(
    tmp_path: Path,
) -> None:
    """A failed latest foundation run must not publish prior success readiness as current."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-success-then-failure-proof",
    )
    foundation_root = tmp_path / "foundation_out"

    success_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-success-before-failure",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert success_run.returncode == 0, success_run.stderr
    success_payload = json.loads(success_run.stdout)
    assert success_payload["status"] == "success"
    readiness_csv_path = Path(success_payload["artifacts"]["readiness_rows_csv"])
    assert readiness_csv_path.is_file()
    success_artifacts = success_payload["artifacts"]
    binding_path = Path(success_artifacts["readiness_rows_run_binding_json"])
    binding_bytes = binding_path.read_bytes()
    readiness_bytes = readiness_csv_path.read_bytes()
    latest_ledger_payload = json.loads(
        Path(success_artifacts["latest_run_ledger_json"]).read_text(encoding="utf-8")
    )
    assert isinstance(latest_ledger_payload["execution_id"], str)
    assert latest_ledger_payload["execution_id"].strip()
    assert json.loads(binding_bytes) == {
        "run_id": "foundation-success-before-failure",
        "execution_id": latest_ledger_payload["execution_id"],
        "readiness_rows_csv": str(readiness_csv_path),
        "readiness_rows_csv_sha256": hashlib.sha256(readiness_bytes).hexdigest(),
        "latest_run_ledger_json": success_artifacts["latest_run_ledger_json"],
    }
    history_path = Path(success_artifacts["run_ledger_jsonl"])
    success_history = history_path.read_text(encoding="utf-8").splitlines()
    assert len(success_history) == 1
    assert json.loads(success_history[0])["run_id"] == "foundation-success-before-failure"

    failure_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_robots_failure.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-failure-after-success",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert failure_run.returncode != 0
    failure_payload = json.loads(failure_run.stdout)
    assert failure_payload["status"] == "failed"
    assert readiness_csv_path.read_bytes() == readiness_bytes
    assert binding_path.read_bytes() == binding_bytes
    history = history_path.read_text(encoding="utf-8").splitlines()
    assert history[:-1] == success_history
    assert json.loads(history[-1])["run_id"] == "foundation-failure-after-success"

    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert "foundation-failure-after-success has status 'failed'" in generator_run.stderr
    assert "refusing readiness" in generator_run.stderr
    assert not output_artifact_path.exists()

    with pytest.raises(ReviewableFindingsArtifactError, match="refusing readiness"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=persistence_contract_path,
            readiness_csv_path=readiness_csv_path,
        )


def test_standalone_rewrite_of_standard_readiness_csv_rejected_under_prior_binding(
    tmp_path: Path,
) -> None:
    """A standalone rewrite of coverage/readiness_rows.csv cannot reuse a prior foundation binding."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-standalone-rewrite-proof",
    )
    foundation_root = tmp_path / "foundation_out"

    success_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-initial-success",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert success_run.returncode == 0, success_run.stderr
    success_payload = json.loads(success_run.stdout)
    readiness_csv_path = Path(success_payload["artifacts"]["readiness_rows_csv"])
    binding_path = Path(success_payload["artifacts"]["readiness_rows_run_binding_json"])
    original_csv_bytes = readiness_csv_path.read_bytes()
    original_binding_bytes = binding_path.read_bytes()

    standalone_artifacts = build_readiness_artifacts(
        [
            SourceMapRecord(
                plan_id="OR-PERS",
                plan_period="FY2024",
                cohort="state",
                source_url="https://example.gov/or-pers-2024.pdf",
                source_authority_tier="official",
                official_resolution_state="available_official",
                expected_plan_identity="OR-PERS",
            )
        ],
        target_years=(2024,),
        system_type_by_plan_id={"or-pers": "public-pension"},
    )
    write_coverage_artifacts(standalone_artifacts, output_root=foundation_root)

    assert readiness_csv_path.read_bytes() != original_csv_bytes
    assert binding_path.read_bytes() == original_binding_bytes

    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert "digest" in generator_run.stderr.lower()
    assert str(binding_path) in generator_run.stderr
    assert not output_artifact_path.exists()

    with pytest.raises(ReviewableFindingsArtifactError, match="digest"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=persistence_contract_path,
            readiness_csv_path=readiness_csv_path,
        )


@pytest.mark.parametrize("target", ["ledger", "binding"])
def test_invalid_utf8_in_ledger_or_binding_produces_path_specific_error_and_no_dashboard(
    tmp_path: Path, target: str
) -> None:
    """Invalid UTF-8 in latest_run_ledger.json or readiness_rows.run.json fails cleanly."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id=f"calpers-excerpt-invalid-utf8-{target}",
    )
    foundation_root = tmp_path / "foundation_out"

    success_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            f"foundation-utf8-{target}",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert success_run.returncode == 0, success_run.stderr
    success_payload = json.loads(success_run.stdout)
    readiness_csv_path = Path(success_payload["artifacts"]["readiness_rows_csv"])
    corrupted_path = Path(
        success_payload["artifacts"][
            "latest_run_ledger_json" if target == "ledger" else "readiness_rows_run_binding_json"
        ]
    )
    corrupted_path.write_bytes(b"\xff\xfe\x80")

    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "Traceback" not in generator_run.stderr
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert str(corrupted_path) in generator_run.stderr
    assert not output_artifact_path.exists()


def test_binding_write_failure_records_failed_coverage_run_and_preserves_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A binding write failure records a failed coverage run and preserves prior ledger history."""
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-binding-write-failure-proof",
    )
    foundation_root = tmp_path / "foundation_out"
    fixture_path = FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"

    first_ledger, first_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=foundation_root,
        run_id="foundation-before-binding-failure",
    )
    assert first_ledger.status == "success"
    history_path = Path(first_paths["run_ledger_jsonl"])
    prior_history = history_path.read_text(encoding="utf-8").splitlines()
    assert len(prior_history) == 1
    binding_path = Path(first_paths["readiness_rows_run_binding_json"])
    prior_binding_bytes = binding_path.read_bytes()

    def _fail_binding(
        *,
        readiness_csv_path: Path,
        run_id: str,
        execution_id: str,
        latest_run_ledger_path: Path,
    ) -> Path:
        raise OSError(f"simulated binding write failure for {readiness_csv_path}")

    monkeypatch.setattr("pension_data.ops.foundation.publish_readiness_run_binding", _fail_binding)

    failed_ledger, failed_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=foundation_root,
        run_id="foundation-binding-write-failure",
    )
    assert failed_ledger.status == "failed"
    coverage_metrics = [m for m in failed_ledger.stage_metrics if m.stage == "coverage"]
    assert len(coverage_metrics) == 1
    assert coverage_metrics[0].status == "error"
    assert coverage_metrics[0].error_count == 1
    assert "simulated binding write failure" in coverage_metrics[0].notes
    assert len(failed_ledger.failures) == 1
    assert failed_ledger.failures[0].stage == "coverage"
    assert "simulated binding write failure" in failed_ledger.failures[0].message
    assert "readiness_rows_run_binding_json" not in failed_paths

    latest_payload = json.loads(
        Path(failed_paths["latest_run_ledger_json"]).read_text(encoding="utf-8")
    )
    assert latest_payload["run_id"] == "foundation-binding-write-failure"
    assert latest_payload["status"] == "failed"
    assert latest_payload["failures"][0]["stage"] == "coverage"
    assert "simulated binding write failure" in latest_payload["failures"][0]["message"]

    history = history_path.read_text(encoding="utf-8").splitlines()
    assert history[:-1] == prior_history
    assert json.loads(history[-1])["run_id"] == "foundation-binding-write-failure"
    assert json.loads(history[-1])["status"] == "failed"
    assert binding_path.read_bytes() == prior_binding_bytes

    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"
    readiness_csv_path = foundation_root / "coverage" / "readiness_rows.csv"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert "foundation-binding-write-failure has status 'failed'" in generator_run.stderr
    assert not output_artifact_path.exists()


def test_failed_discovery_emits_no_readiness_csv_and_generator_fails_closed(
    tmp_path: Path,
) -> None:
    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-failed-discovery-proof",
    )
    foundation_root = tmp_path / "foundation_failed_out"

    foundation_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_robots_failure.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-discovery-failure-proof",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert foundation_run.returncode != 0
    foundation_payload = json.loads(foundation_run.stdout)
    assert foundation_payload["status"] == "failed"
    assert "readiness_rows_csv" not in foundation_payload["artifacts"]

    absent_readiness_csv = foundation_root / "coverage" / "readiness_rows.csv"
    assert not absent_readiness_csv.exists()

    output_artifact_path = tmp_path / "reviewable-findings" / "should-not-exist.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(absent_readiness_csv),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode != 0
    assert "ReviewableFindingsArtifactError" in generator_run.stderr
    assert not output_artifact_path.exists()


def test_generator_readiness_default_aligns_with_foundation_default_output_root(
    tmp_path: Path,
) -> None:
    """Default --output-root of foundation CLI matches default --readiness-csv of generator CLI."""
    assert artifact_cli.DEFAULT_READINESS_CSV_PATH == "artifacts/coverage/readiness_rows.csv"

    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-default-readiness-proof",
    )
    workdir = tmp_path / "default_root_workdir"
    workdir.mkdir()

    foundation_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--run-id",
            "foundation-default-root-proof",
        ],
        cwd=workdir,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert foundation_run.returncode == 0, foundation_run.stderr

    default_readiness_csv = workdir / artifact_cli.DEFAULT_READINESS_CSV_PATH
    assert default_readiness_csv.is_file()

    output_artifact_path = tmp_path / "default-readiness-dashboard.json"
    generator_run = subprocess.run(
        [
            sys.executable,
            str(FINDINGS_GENERATOR_CLI),
            "--persistence-contract",
            str(persistence_contract_path),
            "--generated-at",
            "2026-11-30T00:00:00Z",
            "--artifact-date",
            "2026-11-30",
            "--output",
            str(output_artifact_path),
        ],
        cwd=workdir,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode == 0, generator_run.stderr
    assert output_artifact_path.is_file()

    artifact = json.loads(output_artifact_path.read_text(encoding="utf-8"))
    validate_reviewable_findings_artifact(artifact)
    assert artifact["source_artifact_ids"] == [
        persistence_contract_path.as_posix(),
        artifact_cli.DEFAULT_READINESS_CSV_PATH,
    ]


def test_installed_console_script_matches_foundation_fixture_e2e_build_step(
    tmp_path: Path,
) -> None:
    """Regression: E2E calls ``reviewable-findings-artifact`` on PATH after ``pip install -e``."""
    console_script = shutil.which("reviewable-findings-artifact")
    assert (
        console_script is not None
    ), "reviewable-findings-artifact must be on PATH when the package is installed"

    persistence_contract_path = _produce_pilot_persistence_contract(
        tmp_path / "pilot_out",
        run_id="calpers-excerpt-console-script-proof",
    )
    foundation_root = tmp_path / "foundation_out"
    foundation_run = subprocess.run(
        [
            sys.executable,
            str(FOUNDATION_CLI),
            "--fixture",
            str(FOUNDATION_FIXTURE_DIR / "foundation_fixture_success.json"),
            "--output-root",
            str(foundation_root),
            "--run-id",
            "foundation-console-script-proof",
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert foundation_run.returncode == 0, foundation_run.stderr
    readiness_csv_path = foundation_root / "coverage" / "readiness_rows.csv"
    assert readiness_csv_path.is_file()

    output_artifact_path = tmp_path / "reviewable-findings" / "extraction-quality-dashboard.json"
    generator_run = subprocess.run(
        [
            console_script,
            "--persistence-contract",
            str(persistence_contract_path),
            "--readiness-csv",
            str(readiness_csv_path),
            "--output",
            str(output_artifact_path),
        ],
        cwd=REPO_ROOT,
        env=_subprocess_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert generator_run.returncode == 0, generator_run.stderr
    assert output_artifact_path.is_file()
    validate_reviewable_findings_artifact(
        json.loads(output_artifact_path.read_text(encoding="utf-8"))
    )


def _strip_comment_lines(block: str) -> str:
    return "\n".join(line.partition("#")[0] for line in block.splitlines())


def test_foundation_fixture_e2e_build_step_uses_installed_console_script() -> None:
    """Guard the Foundation Fixture E2E build step against repo-path generator invocation."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    _, _, build_block = text.partition("name: Build reviewable findings artifact")
    build_block, _, _ = build_block.partition(
        "name: Verify reviewable findings generator fails on missing readiness CSV"
    )
    assert "reviewable-findings-artifact" in build_block
    assert "build_reviewable_findings_artifact.py" not in build_block


def test_foundation_fixture_e2e_build_step_validates_artifact_inline() -> None:
    """The build step must validate the generated JSON before the negative readiness case."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    _, _, build_block = text.partition("name: Build reviewable findings artifact")
    build_block, _, _ = build_block.partition(
        "name: Verify reviewable findings generator fails on missing readiness CSV"
    )
    _, _, validator_script = build_block.partition("python - <<'PY'")
    validator_script, _, _ = validator_script.partition("\n          PY\n")
    validator_code = _strip_comment_lines(validator_script)
    assert "validate_reviewable_findings_artifact(json.load(handle))" in validator_code
    assert '"artifacts/reviewable-findings/extraction-quality-dashboard.json"' in validator_code


def test_foundation_fixture_e2e_build_step_passes_pilot_persistence_and_readiness_paths() -> None:
    """The console build step must wire pilot persistence output and foundation readiness CSV."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    _, _, build_block = text.partition("name: Build reviewable findings artifact")
    build_block, _, _ = build_block.partition(
        "name: Verify reviewable findings generator fails on missing readiness CSV"
    )
    assert (
        "PERSISTENCE_CONTRACT: ${{ steps.one_pdf_pilot.outputs.persistence_contract_json }}"
        in build_block
    )
    _, marker, command_block = build_block.partition("\n          reviewable-findings-artifact ")
    assert marker, "build step must invoke the reviewable-findings-artifact console script"
    command_block, _, _ = command_block.partition("python - <<'PY'")
    command = _strip_comment_lines(command_block)
    assert '--persistence-contract "$PERSISTENCE_CONTRACT"' in command
    assert "--readiness-csv artifacts/coverage/readiness_rows.csv" in command
    assert "--output artifacts/reviewable-findings/extraction-quality-dashboard.json" in command


def test_foundation_fixture_e2e_installs_package_before_console_script() -> None:
    """The console script build step must run after editable install puts it on PATH."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    install_marker = 'python -m pip install -e ".[dev]"'
    build_marker = "name: Build reviewable findings artifact"
    assert install_marker in text
    assert build_marker in text
    assert text.index(install_marker) < text.index(build_marker)


def test_foundation_fixture_e2e_missing_csv_step_uses_repo_shim_script() -> None:
    """The negative CI step exercises the repo-path shim for missing readiness inputs."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    _, _, negative_block = text.partition(
        "name: Verify reviewable findings generator fails on missing readiness CSV"
    )
    negative_block, _, _ = negative_block.partition("name: Run foundation fixture tests")
    assert "build_reviewable_findings_artifact.py" in negative_block
    assert "missing-readiness.csv" in negative_block


def test_foundation_fixture_e2e_pytest_bundle_matches_workflow() -> None:
    """Keep the Foundation Fixture E2E pytest step aligned with local verification."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    expected_command = (
        "pytest -q --no-cov tests/ops/test_foundation_ledger.py "
        "tests/e2e/foundation/test_fixture_pipeline.py "
        "tests/e2e/foundation/test_readiness_csv_to_findings_artifact.py "
        "tests/ops/test_one_pdf_pilot_real_pdf.py"
    )
    assert expected_command in text


def test_foundation_fixture_e2e_triggers_on_pull_request_to_main() -> None:
    """Foundation Fixture E2E must run on PRs so the console-script build step is gated before merge."""
    workflow_path = REPO_ROOT / ".github" / "workflows" / "foundation-fixture-e2e.yml"
    text = workflow_path.read_text(encoding="utf-8")
    _, _, trigger_block = text.partition("on:")
    trigger_block, _, _ = trigger_block.partition("\n\njobs:")
    assert "pull_request:" in trigger_block
    assert "branches: [main]" in trigger_block


def test_foundation_fixture_e2e_generated_artifacts_are_gitignored() -> None:
    """Keep CI-generated foundation outputs out of git so PR automation cannot re-commit them."""
    rel_paths = (
        "artifacts/foundation/latest_run_ledger.json",
        "artifacts/coverage/readiness_rows.csv",
        "artifacts/one_pdf_pilot_calpers_excerpt/run.json",
        "artifacts/reviewable-findings/extraction-quality-dashboard.json",
    )
    for rel in rel_paths:
        ignored = subprocess.run(
            ["git", "check-ignore", "-q", rel],
            cwd=REPO_ROOT,
            check=False,
        )
        assert ignored.returncode == 0, f"{rel} must be listed in .gitignore"
        tracked = subprocess.run(
            ["git", "ls-files", "--error-unmatch", rel],
            cwd=REPO_ROOT,
            capture_output=True,
            check=False,
        )
        assert tracked.returncode != 0, f"{rel} must not be tracked in git"
