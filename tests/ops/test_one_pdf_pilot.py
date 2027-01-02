"""Regression tests for one-PDF pilot harness artifact contract."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest
from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
from tests.parser.test_pdf_pipeline import _build_pypdf_split_actuarial_pdf

import pension_data.ops.one_pdf_pilot as pilot_module
from pension_data.api.artifact_data import load_query_data_snapshot
from pension_data.db.models.artifacts import RawArtifactRecord
from pension_data.ops import one_pdf_pilot_cli
from pension_data.ops.document_orchestration import DocumentOrchestrationState
from pension_data.ops.one_pdf_pilot import (
    ONE_PDF_PILOT_REVIEW_DIRNAME,
    OnePdfPilotInput,
    one_pdf_pilot_input_contract,
    resolve_one_pdf_pilot_input,
    resolve_one_pdf_pilot_runtime_options,
    run_one_pdf_pilot,
)
from pension_data.quant.workspace_producer import build_quant_workspace
from pension_data.sources.schema import SOURCE_AUTHORITY_TIERS, SourceAuthorityTier


def _write_pdf_like_text(path: Path, text: str) -> None:
    path.write_bytes(text.encode("latin-1"))


def _build_winansi_pdf(lines: list[str]) -> bytes:
    writer = PdfWriter()
    page = writer.add_blank_page(width=612, height=792)
    page[NameObject("/Resources")] = DictionaryObject(
        {
            NameObject("/Font"): DictionaryObject(
                {
                    NameObject("/F1"): DictionaryObject(
                        {
                            NameObject("/Type"): NameObject("/Font"),
                            NameObject("/Subtype"): NameObject("/Type1"),
                            NameObject("/BaseFont"): NameObject("/Helvetica"),
                            NameObject("/Encoding"): NameObject("/WinAnsiEncoding"),
                        }
                    )
                }
            )
        }
    )
    ops = ["BT /F1 12 Tf"]
    for index, line in enumerate(lines):
        escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        ops.append(f"1 0 0 1 60 {730 - 20 * index} Tm ({escaped}) Tj")
    ops.append("ET")
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("cp1252"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def _resolve_declared_artifact_path(run_root: Path, declared: str) -> Path:
    candidate = Path(declared)
    if candidate.is_absolute():
        return candidate
    return run_root / candidate


@pytest.mark.parametrize("authority_tier", [None, *SOURCE_AUTHORITY_TIERS])
@pytest.mark.parametrize("metadata_source", ["direct", "argument", "environment"])
@pytest.mark.parametrize(
    ("escalation_required", "actionable_flags"),
    [
        pytest.param(False, (), id="clear"),
        pytest.param(False, ("native_text:missing_text",), id="flags-only"),
        pytest.param(True, (), id="escalation-only"),
        pytest.param(
            True,
            ("doc_lineage_unreadable_pages:1", "manual_review_needed"),
            id="escalation-with-flags",
        ),
    ],
)
def test_one_pdf_pilot_writes_expected_artifact_contract(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    authority_tier: SourceAuthorityTier | None,
    metadata_source: str,
    escalation_required: bool,
    actionable_flags: tuple[str, ...],
) -> None:
    original_parser = pilot_module.parse_pdf_to_funded_input

    def parser_with_review_outcome(payload):
        return replace(
            original_parser(payload),
            escalation_required=escalation_required,
            actionable_flags=actionable_flags,
        )

    monkeypatch.setattr(pilot_module, "parse_pdf_to_funded_input", parser_with_review_outcome)
    pdf_path = tmp_path / "pilot.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Funded Ratio: 78.4%",
                "AAL: $640 million",
                "AVA: $501.8 million",
                "Discount Rate: 6.8%",
                "Employer Contribution Rate: 12.4%",
                "Employee Contribution Rate: 7.5%",
                "Participant Count: 325000",
            )
        ),
    )

    inputs = {
        "pdf_path": pdf_path,
        "plan_id": "CA-PERS",
        "plan_period": "FY2024",
        "effective_date": "2024-06-30",
        "ingestion_date": "2026-03-03",
    }
    padded_authority = f" {authority_tier} " if authority_tier is not None else None
    if metadata_source == "direct":
        pilot_input = OnePdfPilotInput(**inputs, source_authority_tier=padded_authority)
    else:
        from_environment = metadata_source == "environment"
        pilot_input = resolve_one_pdf_pilot_input(
            **inputs,
            source_authority_tier=None if from_environment else padded_authority,
            env=(
                {"ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER": padded_authority or " "}
                if from_environment
                else {}
            ),
        )

    result = run_one_pdf_pilot(
        pilot_input=pilot_input,
        output_root=tmp_path / "outputs",
        run_id="pilot-contract",
    )

    manifest_path = Path(result["run_manifest_json"])
    assert manifest_path.exists()
    parser_path = Path(result["parser_result_json"])
    coverage_path = Path(result["coverage_summary_json"])
    component_report_path = Path(result["component_coverage_report_json"])
    assert parser_path.exists()
    assert coverage_path.exists()
    assert component_report_path.exists()
    assert Path(result["persistence_contract_json"]).exists()
    assert Path(result["staging_core_metrics_json"]).exists()
    assert Path(result["staging_manager_fund_vehicle_relationships_json"]).exists()
    assert Path(result["extraction_warnings_json"]).exists()
    assert Path(result["schema_component_datasets_manifest_json"]).exists()
    assert Path(result["source_pdf"]).exists()
    assert Path(result["workspace_bundle_json"]).exists()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    parser_payload = json.loads(parser_path.read_text(encoding="utf-8"))
    assert parser_payload["escalation_required"] is escalation_required
    assert parser_payload["actionable_flags"] == list(actionable_flags)
    expected_context = {
        "actionable_flags": list(actionable_flags),
        "escalation_required": escalation_required,
        "source_authority_status": "declared" if authority_tier is not None else "unknown",
        "source_authority_tier": authority_tier,
    }
    assert manifest["input"]["source_authority_tier"] == authority_tier
    assert manifest["review_context"] == expected_context
    bundle = json.loads(Path(result["workspace_bundle_json"]).read_text(encoding="utf-8"))
    assert bundle["datasets"][0]["rows"]
    for row in bundle["datasets"][0]["rows"]:
        assert row["review_context"] == expected_context
    artifact_files = manifest["artifact_files"]
    expected_keys = {
        "parser_result_json",
        "coverage_summary_json",
        "component_coverage_report_json",
        "persistence_contract_json",
        "staging_core_metrics_json",
        "staging_manager_fund_vehicle_relationships_json",
        "extraction_warnings_json",
        "schema_component_datasets_manifest_json",
        "orchestration_ledger_json",
        "orchestration_published_rows_json",
        "orchestration_review_queue_rows_json",
        "orchestration_state_json",
        "source_pdf",
        "workspace_bundle_json",
    }
    expected_result_keys = expected_keys | {"run_id", "run_manifest_json"}
    expected_keys.add("financial_flow_rows_json")
    assert set(artifact_files) == expected_keys
    assert set(result) == expected_result_keys
    run_root = manifest_path.parent
    for artifact_path in artifact_files.values():
        assert _resolve_declared_artifact_path(run_root, artifact_path).exists()

    coverage = json.loads(coverage_path.read_text(encoding="utf-8"))
    assert coverage["has_required_funded_metrics"] is True
    assert coverage["staging_core_metric_count"] > 0
    assert coverage["missing_required_metrics"] == []
    component_report = json.loads(component_report_path.read_text(encoding="utf-8"))
    assert component_report["is_valid"] is True
    assert component_report["expected_component_count"] == 19


def test_one_pdf_pilot_preserves_cad_units_for_canadian_report_layout(tmp_path: Path) -> None:
    pdf_path = tmp_path / "ontario.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Ontario Sample Pension Plan",
                "Amounts in thousands of Canadian dollars",
                "Funded ratio 90.0%",
                "Actuarial accrued liability C$900,000",
                "Actuarial value of assets C$810,000",
                "Discount rate 6.25%",
                "Employer contribution rate 11.5%",
                "Employee contribution rate 10.5%",
                "Participant count 180,000",
            )
        ),
    )
    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="ONT",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "outputs",
        run_id="ontario-cad",
    )
    core_rows = json.loads(Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8"))
    aal = next(row for row in core_rows if row["metric_name"] == "aal_usd")
    assert aal["normalized_unit"] == "cad"
    assert aal["as_reported_unit"] == "thousand_cad"
    assert aal["normalized_value"] == 900_000_000.0
    warning_rows = json.loads(Path(result["extraction_warnings_json"]).read_text(encoding="utf-8"))
    assert any(row["code"] == "non_usd_currency" for row in warning_rows)


def test_euro_and_pound_amounts_in_a_pdf_are_not_stored_as_usd(tmp_path: Path) -> None:
    cases = (
        ("Amounts in thousands", "EUR 900,000", "EUR 810,000", "eur", True),
        ("Amounts in thousands", "€900,000", "€810,000", "eur", True),
        ("Amounts in thousands", "£900,000", "£810,000", "gbp", True),
        ("Amounts in thousands of euros", "900,000", "810,000", "eur", True),
        ("Amounts in thousands of pounds sterling", "900,000", "810,000", "gbp", True),
        ("Amounts in thousands", "$900,000", "$810,000", "usd", False),
    )

    for index, (heading, aal, ava, expected_unit, expect_warning) in enumerate(cases):
        case_dir = tmp_path / f"case-{index}"
        case_dir.mkdir()
        pdf_path = case_dir / "plan.pdf"
        pdf_path.write_bytes(
            _build_winansi_pdf(
                [
                    heading,
                    "Funded ratio   90.0%",
                    f"Actuarial accrued liability   {aal}",
                    f"Actuarial value of assets   {ava}",
                    "Discount rate   6.25%",
                    "Employer contribution rate   11.5%",
                    "Employee contribution rate   10.5%",
                    "Participant count   180,000",
                ]
            )
        )
        result = run_one_pdf_pilot(
            pilot_input=resolve_one_pdf_pilot_input(
                pdf_path=pdf_path,
                plan_id="P",
                plan_period="FY2024",
                effective_date="2024-06-30",
                ingestion_date="2024-12-01",
                env={},
            ),
            output_root=case_dir / "out",
            run_id=f"currency-case-{index}",
        )

        core_rows = json.loads(
            Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8")
        )
        for metric_name in ("aal_usd", "ava_usd"):
            metric_row = next(row for row in core_rows if row["metric_name"] == metric_name)
            assert metric_row["normalized_unit"] == expected_unit, (
                f"case {index} ({heading!r}, {aal!r}) {metric_name}: "
                f"expected {expected_unit!r}, got {metric_row['normalized_unit']!r}"
            )

        warning_rows = json.loads(
            Path(result["extraction_warnings_json"]).read_text(encoding="utf-8")
        )
        has_warning = any(row["code"] == "non_usd_currency" for row in warning_rows)
        assert has_warning is expect_warning, (
            f"case {index} ({heading!r}, {aal!r}): expected non_usd_currency={expect_warning}, "
            f"got {warning_rows!r}"
        )


@pytest.mark.parametrize(
    ("variant_id", "narrative_lines"),
    [
        ("baseline", ()),
        ("euro-narrative", ("Foreign currency exposure: Euro",)),
        ("gbp-narrative", ("Investments in British pounds sterling",)),
        ("bare-eur-narrative", ("Foreign currency exposure: EUR 50 million",)),
        ("euro-sign-narrative", ("Foreign currency exposure: €50 million",)),
        ("pound-sign-narrative", ("Holdings in £20 million UK gilts",)),
    ],
)
def test_narrative_currency_lines_do_not_override_usd_dollar_metrics(
    tmp_path: Path,
    variant_id: str,
    narrative_lines: tuple[str, ...],
) -> None:
    case_dir = tmp_path / variant_id
    case_dir.mkdir()
    pdf_path = case_dir / "plan.pdf"
    pdf_path.write_bytes(
        _build_winansi_pdf(
            [
                "Amounts in thousands",
                *narrative_lines,
                "Funded ratio   90.0%",
                "Actuarial accrued liability   $900,000",
                "Actuarial value of assets   $810,000",
                "Discount rate   6.25%",
                "Employer contribution rate   11.5%",
                "Employee contribution rate   10.5%",
                "Participant count   180,000",
            ]
        )
    )
    result = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=pdf_path,
            plan_id="P",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2024-12-01",
            env={},
        ),
        output_root=case_dir / "out",
        run_id=f"usd-competing-{variant_id}",
    )

    core_rows = json.loads(Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8"))
    for metric_name in ("aal_usd", "ava_usd"):
        metric_row = next(row for row in core_rows if row["metric_name"] == metric_name)
        assert metric_row["normalized_unit"] == "usd", (
            f"variant {variant_id!r} {metric_name}: expected 'usd', "
            f"got {metric_row['normalized_unit']!r}"
        )

    warning_rows = json.loads(Path(result["extraction_warnings_json"]).read_text(encoding="utf-8"))
    assert not any(
        row["code"] == "non_usd_currency" for row in warning_rows
    ), f"variant {variant_id!r}: unexpected non_usd_currency warning in {warning_rows!r}"


def test_one_pdf_pilot_artifacts_follow_deterministic_layout(tmp_path: Path) -> None:
    pdf_path = tmp_path / "layout.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Funded Ratio: 78.4%",
                "AAL: $640 million",
                "AVA: $501.8 million",
                "Discount Rate: 6.8%",
                "Employer Contribution Rate: 12.4%",
                "Employee Contribution Rate: 7.5%",
                "Participant Count: 325000",
            )
        ),
    )

    output_root = tmp_path / "artifacts"
    run_id = "pilot-layout"
    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
        ),
        output_root=output_root,
        run_id=run_id,
    )

    expected_run_root = output_root / "one_pdf_pilot" / run_id
    assert Path(result["run_manifest_json"]) == expected_run_root / "run_manifest.json"
    assert Path(result["parser_result_json"]) == expected_run_root / "parser_result.json"
    assert Path(result["workspace_bundle_json"]) == expected_run_root / "workspace-bundle.json"
    assert Path(result["coverage_summary_json"]) == (
        expected_run_root / "coverage" / "component_coverage_summary.json"
    )
    assert Path(result["component_coverage_report_json"]) == (
        expected_run_root / "coverage" / "component_coverage_report.json"
    )
    assert Path(result["persistence_contract_json"]) == (
        expected_run_root / "extraction_persistence" / "persistence_contract.json"
    )
    assert Path(result["staging_core_metrics_json"]) == (
        expected_run_root / "extraction_persistence" / "staging_core_metrics.json"
    )
    assert Path(result["staging_manager_fund_vehicle_relationships_json"]) == (
        expected_run_root
        / "extraction_persistence"
        / "staging_manager_fund_vehicle_relationships.json"
    )
    assert Path(result["extraction_warnings_json"]) == (
        expected_run_root / "extraction_persistence" / "extraction_warnings.json"
    )
    assert Path(result["schema_component_datasets_manifest_json"]) == (
        expected_run_root / "extraction_persistence" / "component_datasets_manifest.json"
    )

    manifest = json.loads(Path(result["run_manifest_json"]).read_text(encoding="utf-8"))
    artifact_paths = {
        key: _resolve_declared_artifact_path(expected_run_root, value)
        for key, value in manifest["artifact_files"].items()
    }
    assert artifact_paths["orchestration_ledger_json"] == (
        expected_run_root / "document_orchestration" / run_id / "ledger.json"
    )
    assert artifact_paths["orchestration_published_rows_json"] == (
        expected_run_root / "document_orchestration" / run_id / "published_rows.json"
    )
    assert artifact_paths["orchestration_review_queue_rows_json"] == (
        expected_run_root / "document_orchestration" / run_id / "review_queue_rows.json"
    )
    assert artifact_paths["orchestration_state_json"] == (
        expected_run_root / "document_orchestration" / run_id / "state.json"
    )
    for artifact_path in artifact_paths.values():
        assert artifact_path.is_relative_to(expected_run_root)
    assert Path(result["source_pdf"]).read_bytes() == pdf_path.read_bytes()
    assert manifest["input"]["source_locator"].startswith("sources/")
    assert manifest["input"]["source_locator"].endswith(".pdf")
    assert manifest["source_locators"] == {
        manifest["input"]["source_document_id"]: manifest["input"]["source_locator"]
    }


def test_one_pdf_pilot_fails_when_required_metrics_are_missing(tmp_path: Path) -> None:
    pdf_path = tmp_path / "missing-metrics.pdf"
    _write_pdf_like_text(pdf_path, "This page does not include funded metric labels.")

    with pytest.raises(ValueError, match="Unable to parse required funded metrics"):
        run_one_pdf_pilot(
            pilot_input=OnePdfPilotInput(
                pdf_path=pdf_path,
                plan_id="CA-PERS",
                plan_period="FY2024",
                effective_date="2024-06-30",
                ingestion_date="2026-03-03",
            ),
            output_root=tmp_path / "outputs",
            run_id="pilot-missing-metrics",
        )
    # Nothing recognizable was found, so there is no evidence to retain.
    assert not (tmp_path / "outputs").exists()


def _blank_participant_count_input(tmp_path: Path) -> OnePdfPilotInput:
    pdf_path = tmp_path / "blank-participant-count.pdf"
    pdf_path.write_bytes(_build_pypdf_split_actuarial_pdf("-"))
    return OnePdfPilotInput(
        pdf_path=pdf_path,
        plan_id="CA-PERS",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        source_document_id="doc:incomplete",
        parser_backend="legacy",
    )


def test_incomplete_parse_exits_nonzero_and_retains_review_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    pilot_input = _blank_participant_count_input(tmp_path)
    output_root = tmp_path / "outputs"
    argv = ["one-pdf-pilot", "--output-root", str(output_root), "--run-id", "incomplete"]
    for field in (
        "pdf_path",
        "plan_id",
        "plan_period",
        "effective_date",
        "ingestion_date",
        "source_document_id",
        "parser_backend",
    ):
        argv += [f"--{field.replace('_', '-')}", str(getattr(pilot_input, field))]
    monkeypatch.setattr("sys.argv", argv)

    assert one_pdf_pilot_cli.main() == 1

    stderr = capsys.readouterr().err
    assert "Missing metrics: participant_count." in stderr
    [record_path] = (output_root / ONE_PDF_PILOT_REVIEW_DIRNAME).rglob("*.json")
    assert str(record_path) in stderr
    assert not (output_root / "one_pdf_pilot").exists()

    record = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["publication_status"] == "blocked"
    assert record["source"]["source_document_id"] == "doc:incomplete"
    assert (
        record["source"]["pdf_sha256"]
        == hashlib.sha256(pilot_input.pdf_path.read_bytes()).hexdigest()
    )
    assert record["missing_metrics"] == ["participant_count"]

    candidates = {row["metric_name"]: row for row in record["unverified_candidates"]}
    # No participant count is invented from the page-number footer ("12").
    assert {name: row["normalized_value"] for name, row in candidates.items()} == pytest.approx(
        {
            "funded_ratio": 0.80,
            "aal_usd": 612_345_000_000.0,
            "ava_usd": 489_876_000_000.0,
            "discount_rate": 0.0675,
            "employer_contribution_rate": 0.142,
            "employee_contribution_rate": 0.075,
        }
    )
    for row in candidates.values():
        assert row["verification_status"] == "unverified"
        assert row["evidence_refs"]
        assert all(ref.startswith("p.1#") for ref in row["evidence_refs"])

    [missing_row] = [
        row for row in record["review_queue_rows"] if row["metric_name"] == "participant_count"
    ]
    assert missing_row["state"] == "new"
    assert missing_row["priority"] == "high"
    assert missing_row["evidence_refs"] == []
    assert any(
        finding["code"] == "required_metric_missing"
        and finding["metric_name"] == "participant_count"
        for finding in record["warnings"]["validation_findings"]
    )
    assert any("participant_count" in flag for flag in record["warnings"]["actionable_flags"])


def _run_incomplete_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    lines: list[str],
) -> dict[str, Any]:
    """Run the CLI on a PDF that must be blocked, and return its one review record."""
    pdf_path = tmp_path / "incomplete.pdf"
    pdf_path.write_bytes(_build_winansi_pdf(lines))
    output_root = tmp_path / "outputs"
    argv = ["one-pdf-pilot", "--pdf-path", str(pdf_path), "--output-root", str(output_root)]
    argv += ["--run-id", "incomplete", "--plan-id", "CA-PERS", "--plan-period", "FY2024"]
    argv += ["--effective-date", "2024-06-30", "--ingestion-date", "2026-03-03"]
    argv += ["--parser-backend", "legacy"]
    monkeypatch.setattr("sys.argv", argv)

    assert one_pdf_pilot_cli.main() == 1

    stderr = capsys.readouterr().err
    assert "Unable to parse required funded metrics" in stderr
    # The review record is the only file: no manifest and no promoted rows.
    [record_path] = [path for path in output_root.rglob("*") if path.is_file()]
    assert record_path.is_relative_to(output_root / ONE_PDF_PILOT_REVIEW_DIRNAME)
    assert str(record_path) in stderr
    record: dict[str, Any] = json.loads(record_path.read_text(encoding="utf-8"))
    assert record["publication_status"] == "blocked"
    return record


def test_incomplete_parse_retains_rows_whose_year_headers_were_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    record = _run_incomplete_cli(
        tmp_path,
        monkeypatch,
        capsys,
        [
            "Metric  2024  2023",
            "Funding Status",
            "Funded ratio  80.0%  78.0%",
            "Actuarial accrued liability  $612,345  $600,000",
            "Actuarial value of assets  $489,876  $468,000",
            "Discount rate  6.75%  7.00%",
            "Employer contribution rate  14.2%  14.0%",
            "Employee contribution rate  7.5%  7.4%",
        ],
    )
    warning = "value columns match the prior table width but have no year headers"
    located = {
        "funded_ratio",
        "aal_usd",
        "ava_usd",
        "discount_rate",
        "employer_contribution_rate",
        "employee_contribution_rate",
    }

    assert record["unverified_candidates"] == []
    evidence = record["missing_metric_evidence"]
    assert set(evidence) == {*located, "participant_count"}
    for metric in located:
        assert evidence[metric] == {
            "status": "ambiguous_without_value",
            "stage_names": ["table_primary", "text_fallback"],
            "evidence_refs": ["p.1#table"],
        }
    assert evidence["participant_count"] == {
        "status": "not_found_in_any_stage",
        "stage_names": [],
        "evidence_refs": [],
    }
    assert {
        finding["metric_name"]
        for finding in record["warnings"]["validation_findings"]
        if finding["message"] == warning and finding["evidence_refs"] == ["p.1#table"]
    } == located
    assert {
        "label": "Funded ratio",
        "excerpt": "Funded ratio 80.0% 78.0%",
        "evidence_ref": "p.1#table",
        "warning": warning,
    } in record["stages"][0]["ambiguous_rows"]
    # One queue row per metric, under the real plan and period, pointing at the located page.
    queue = record["review_queue_rows"]
    assert {(row["plan_id"], row["plan_period"]) for row in queue} == {("CA-PERS", "FY2024")}
    assert sorted((row["metric_name"], row["evidence_refs"]) for row in queue) == sorted(
        [(metric, ["p.1#table"]) for metric in located] + [("participant_count", [])]
    )


@pytest.mark.parametrize("prose_funded_ratio", [None, "79.0%"])
def test_incomplete_parse_retains_candidates_from_every_stage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    prose_funded_ratio: str | None,
) -> None:
    lines = [
        "Actuarial accrued liability  $612,345",
        "Actuarial value of assets  $489,876",
        "Employer contribution rate  14.2%",
        "Active participants (excl. DROP members)   325,000",
        "The discount rate was 6.75%.",
    ]
    if prose_funded_ratio is None:
        # The employee rate is absent, so one metric really is missing from every stage.
        lines.append("Funded ratio  80.0%")
    else:
        lines += ["Employee contribution rate  7.5%", "Funded ratio (excl. DROP)  80.0%"]
        lines.append(f"The funded ratio was {prose_funded_ratio}.")
    record = _run_incomplete_cli(tmp_path, monkeypatch, capsys, lines)

    # The gate still reports the selected table stage as incomplete.
    assert record["parser"]["stage_name"] == "table_primary"
    assert "discount_rate" in record["missing_metrics"]
    candidates = {
        (row["stage_name"], row["metric_name"]): row for row in record["unverified_candidates"]
    }
    prose_rate = candidates["text_fallback", "discount_rate"]
    assert prose_rate["normalized_value"] == pytest.approx(0.0675)
    assert prose_rate["evidence_refs"] == ["p.1#text"]
    assert prose_rate["verification_status"] == "unverified"
    assert prose_rate["from_selected_stage"] is False
    table_count = candidates["table_primary", "participant_count"]
    assert table_count["normalized_value"] == 325_000
    assert table_count["from_selected_stage"] is True

    evidence = record["missing_metric_evidence"]
    assert evidence["discount_rate"] == {
        "status": "candidate_in_other_stage",
        "stage_names": ["text_fallback"],
        "evidence_refs": ["p.1#text"],
    }
    queue = record["review_queue_rows"]
    discount_rows = [row for row in queue if row["metric_name"] == "discount_rate"]
    assert discount_rows
    assert all(row["evidence_refs"] == ["p.1#text"] for row in discount_rows)
    findings = record["warnings"]["validation_findings"]
    missing = {f["metric_name"] for f in findings if f["code"] == "required_metric_missing"}
    conflicts = [f for f in findings if f["code"] == "extract_diagnostic:stage_value_conflict"]
    if prose_funded_ratio is None:
        assert evidence["employee_contribution_rate"]["status"] == "not_found_in_any_stage"
        assert missing == {"employee_contribution_rate"}
        assert conflicts == []
    else:
        assert missing == set()
        [conflict] = conflicts
        assert conflict["metric_name"] == "funded_ratio"
        assert conflict["evidence_refs"] == ["p.1#table", "p.1#text"]
        assert "table_primary=0.8 " in conflict["message"]
        assert "text_fallback=0.79 " in conflict["message"]
        assert any(
            row["metric_name"] == "funded_ratio" and row["priority"] == "high" for row in queue
        )


def test_incomplete_parse_reports_review_record_save_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    pilot_input = _blank_participant_count_input(tmp_path)
    output_root = tmp_path / "outputs"
    argv = ["one-pdf-pilot", "--output-root", str(output_root), "--run-id", "incomplete"]
    for field in (
        "pdf_path",
        "plan_id",
        "plan_period",
        "effective_date",
        "ingestion_date",
        "source_document_id",
        "parser_backend",
    ):
        argv += [f"--{field.replace('_', '-')}", str(getattr(pilot_input, field))]
    monkeypatch.setattr("sys.argv", argv)

    def deny_write(path: Path, payload: object) -> None:
        raise PermissionError("review record write denied")

    monkeypatch.setattr(pilot_module, "_write_json", deny_write)

    assert one_pdf_pilot_cli.main() == 1

    stderr = capsys.readouterr().err
    assert "Missing metrics: participant_count." in stderr
    assert "Unable to save the incomplete parse review record: review record write denied" in stderr
    assert "saved for review" not in stderr
    assert not (output_root / "one_pdf_pilot").exists()


def test_incomplete_attempt_does_not_change_queried_facts_or_reach_consumers(
    tmp_path: Path,
) -> None:
    output_root = tmp_path / "outputs"
    complete_pdf = tmp_path / "complete.pdf"
    complete_pdf.write_bytes(_build_pypdf_split_actuarial_pdf("325,000"))
    incomplete_input = _blank_participant_count_input(tmp_path)
    run_one_pdf_pilot(
        pilot_input=replace(
            incomplete_input, pdf_path=complete_pdf, source_document_id="doc:complete"
        ),
        output_root=output_root,
        run_id="complete",
    )
    before = load_query_data_snapshot(output_root)
    assert "participant_count" in {row.metric_name for row in before.metric_history_rows}
    run_tree = output_root / "one_pdf_pilot"
    files_before = {path: path.read_bytes() for path in run_tree.rglob("*") if path.is_file()}

    with pytest.raises(ValueError, match="Unable to parse required funded metrics"):
        run_one_pdf_pilot(
            pilot_input=incomplete_input, output_root=output_root, run_id="incomplete"
        )

    assert load_query_data_snapshot(output_root) == before
    assert files_before == {
        path: path.read_bytes() for path in run_tree.rglob("*") if path.is_file()
    }

    review_root = output_root / ONE_PDF_PILOT_REVIEW_DIRNAME
    review_dir = review_root / "incomplete"
    assert [path.name.startswith("review_record-") for path in review_dir.iterdir()] == [True]
    builder_path = Path(__file__).resolve().parents[2] / "scripts/web/build_workspace_bundle.py"
    builder_spec = importlib.util.spec_from_file_location("build_workspace_bundle", builder_path)
    assert builder_spec is not None and builder_spec.loader is not None
    bundle_builder = importlib.util.module_from_spec(builder_spec)
    builder_spec.loader.exec_module(bundle_builder)
    for directory in (review_root, review_dir):
        with pytest.raises(ValueError, match="run manifest not found"):
            bundle_builder.build_workspace_bundle(directory)
        with pytest.raises(FileNotFoundError, match="run_manifest.json"):
            build_quant_workspace(directory)


@pytest.mark.parametrize("absolute", [False, True])
def test_incomplete_attempt_rejects_run_id_outside_review_root(
    tmp_path: Path, absolute: bool
) -> None:
    output_root = tmp_path / "outputs"
    complete_run = output_root / "one_pdf_pilot" / "complete"
    complete_run.mkdir(parents=True)
    (complete_run / "run_manifest.json").write_text("{}", encoding="utf-8")
    run_id = str(complete_run) if absolute else "../one_pdf_pilot/complete"

    with pytest.raises(ValueError, match="participant_count.*Review record not saved"):
        run_one_pdf_pilot(
            pilot_input=_blank_participant_count_input(tmp_path),
            output_root=output_root,
            run_id=run_id,
        )

    assert [path.name for path in output_root.rglob("*") if path.is_file()] == ["run_manifest.json"]


def test_one_pdf_pilot_default_source_document_id_is_content_stable(
    tmp_path: Path,
) -> None:
    payload = "\n".join(
        (
            "Funded Ratio: 78.4%",
            "AAL: $640 million",
            "AVA: $501.8 million",
            "Discount Rate: 6.8%",
            "Employer Contribution Rate: 12.4%",
            "Employee Contribution Rate: 7.5%",
            "Participant Count: 325000",
        )
    )
    first_pdf = tmp_path / "a" / "pilot.pdf"
    second_pdf = tmp_path / "b" / "renamed.pdf"
    first_pdf.parent.mkdir(parents=True, exist_ok=True)
    second_pdf.parent.mkdir(parents=True, exist_ok=True)
    _write_pdf_like_text(first_pdf, payload)
    _write_pdf_like_text(second_pdf, payload)

    first = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=first_pdf,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
        ),
        output_root=tmp_path / "outputs",
        run_id="pilot-first",
    )
    second = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=second_pdf,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
        ),
        output_root=tmp_path / "outputs",
        run_id="pilot-second",
    )

    first_manifest = json.loads(Path(first["run_manifest_json"]).read_text(encoding="utf-8"))
    second_manifest = json.loads(Path(second["run_manifest_json"]).read_text(encoding="utf-8"))

    assert (
        first_manifest["input"]["source_document_id"]
        == second_manifest["input"]["source_document_id"]
    )


def test_one_pdf_pilot_default_run_id_is_input_stable(tmp_path: Path) -> None:
    pdf_path = tmp_path / "pilot.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Funded Ratio: 78.4%",
                "AAL: $640 million",
                "AVA: $501.8 million",
                "Discount Rate: 6.8%",
                "Employer Contribution Rate: 12.4%",
                "Employee Contribution Rate: 7.5%",
                "Participant Count: 325000",
            )
        ),
    )

    first = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
        ),
        output_root=tmp_path / "outputs",
    )
    second = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
        ),
        output_root=tmp_path / "outputs",
    )

    assert first["run_id"] == second["run_id"]
    assert first["run_manifest_json"] == second["run_manifest_json"]


@pytest.mark.parametrize(
    ("initial_authority", "replay_authority"),
    [
        (None, None),
        (None, "official"),
        ("official", None),
        ("official", "official-mirror"),
    ],
)
@pytest.mark.parametrize(
    ("initial_review_outcome", "replay_review_outcome"),
    [
        pytest.param(
            (True, ("manual_review_needed",)),
            (True, ("manual_review_needed",)),
            id="escalation-retained",
        ),
        pytest.param(
            (False, ()),
            (True, ("manual_review_needed",)),
            id="escalation-added",
        ),
        pytest.param(
            (True, ("manual_review_needed",)),
            (False, ()),
            id="escalation-cleared",
        ),
        pytest.param(
            (False, ("native_text:missing_text",)),
            (False, ("table_assist:low_confidence",)),
            id="flags-replaced-without-escalation",
        ),
    ],
)
def test_one_pdf_pilot_skipped_rerun_reuses_persisted_workspace_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    initial_authority: SourceAuthorityTier | None,
    replay_authority: SourceAuthorityTier | None,
    initial_review_outcome: tuple[bool, tuple[str, ...]],
    replay_review_outcome: tuple[bool, tuple[str, ...]],
) -> None:
    original_parser = pilot_module.parse_pdf_to_funded_input
    review_outcome = initial_review_outcome

    def parser_with_review_outcome(payload):
        escalation_required, actionable_flags = review_outcome
        return replace(
            original_parser(payload),
            escalation_required=escalation_required,
            actionable_flags=actionable_flags,
        )

    monkeypatch.setattr(pilot_module, "parse_pdf_to_funded_input", parser_with_review_outcome)
    pdf_path = tmp_path / "pilot.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Funded Ratio: 78.4%",
                "AAL: $640 million",
                "AVA: $501.8 million",
                "Discount Rate: 6.8%",
                "Employer Contribution Rate: 12.4%",
                "Employee Contribution Rate: 7.5%",
                "Participant Count: 325000",
            )
        ),
    )
    pilot_input = OnePdfPilotInput(
        pdf_path=pdf_path,
        plan_id="CA-PERS",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        source_authority_tier=initial_authority,
    )
    output_root = tmp_path / "outputs"

    first = run_one_pdf_pilot(
        pilot_input=pilot_input,
        output_root=output_root,
        run_id="pilot-skipped-rerun",
    )
    # Read before the replay overwrites these same artifact paths.
    first_bundle = json.loads(Path(first["workspace_bundle_json"]).read_text(encoding="utf-8"))
    first_manifest = json.loads(Path(first["run_manifest_json"]).read_text(encoding="utf-8"))
    assert first_bundle["datasets"]
    first_rows = first_bundle["datasets"][0]["rows"]
    assert first_rows
    initial_context = {
        "escalation_required": initial_review_outcome[0],
        "actionable_flags": list(initial_review_outcome[1]),
        "source_authority_status": "declared" if initial_authority is not None else "unknown",
        "source_authority_tier": initial_authority,
    }
    assert first_manifest["review_context"] == initial_context
    assert all(row["review_context"] == initial_context for row in first_rows)
    first_snapshot = load_query_data_snapshot(output_root)
    expected_row_ids = {(row["provenance"]["source_document"], row["metric"]) for row in first_rows}
    assert {
        (row.source_document_id, row.metric_name) for row in first_snapshot.metric_history_rows
    } == expected_row_ids
    for row in first_snapshot.metric_history_rows:
        assert row.review_context.to_dict() == initial_context
    prior_state_payload = json.loads(
        Path(first["orchestration_state_json"]).read_text(encoding="utf-8")
    )
    prior_state = DocumentOrchestrationState(
        artifact_records=tuple(
            RawArtifactRecord(**row) for row in prior_state_payload["artifact_records"]
        ),
        processed_artifact_ids=tuple(prior_state_payload["processed_artifact_ids"]),
        published_fact_ids=tuple(prior_state_payload["published_fact_ids"]),
    )

    review_outcome = replay_review_outcome
    second = run_one_pdf_pilot(
        pilot_input=replace(pilot_input, source_authority_tier=replay_authority),
        output_root=output_root,
        run_id="pilot-skipped-rerun",
        state=prior_state,
    )

    second_bundle = json.loads(Path(second["workspace_bundle_json"]).read_text(encoding="utf-8"))
    # Preserve the base assertion here for the deliberate-break diff check.
    assert first_bundle["datasets"]
    second_manifest = json.loads(Path(second["run_manifest_json"]).read_text(encoding="utf-8"))
    ledger = json.loads(Path(second["orchestration_ledger_json"]).read_text(encoding="utf-8"))
    assert any(outcome["status"] == "skipped" for outcome in ledger["document_outcomes"])
    replay_context = {
        **initial_context,
        "escalation_required": replay_review_outcome[0],
        "actionable_flags": list(replay_review_outcome[1]),
        "source_authority_status": "declared" if replay_authority is not None else "unknown",
        "source_authority_tier": replay_authority,
    }
    assert second_manifest["input"]["source_authority_tier"] == replay_authority
    assert second_manifest["review_context"] == replay_context
    second_snapshot = load_query_data_snapshot(output_root)
    assert {
        (row.source_document_id, row.metric_name) for row in second_snapshot.metric_history_rows
    } == expected_row_ids
    for row in second_snapshot.metric_history_rows:
        assert row.review_context.to_dict() == replay_context
    for first_row, second_row in zip(
        first_snapshot.metric_history_rows, second_snapshot.metric_history_rows, strict=True
    ):
        assert replace(second_row, review_context=first_row.review_context) == first_row
    for row in first_rows:
        row["review_context"] = replay_context
    assert second_bundle == first_bundle
    expected_doc_id = first_bundle["datasets"][0]["rows"][0]["provenance"]["source_document"]
    for row in second_bundle["datasets"][0]["rows"]:
        assert row["provenance"]["source_locator"].startswith("sources/")
        assert (
            Path(second["run_manifest_json"]).parent / row["provenance"]["source_locator"]
        ).read_bytes() == pdf_path.read_bytes()

    override_input = OnePdfPilotInput(
        pdf_path=pdf_path,
        plan_id="CA-PERS",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        source_document_id="override-doc-id",
        source_authority_tier=replay_authority,
    )
    third = run_one_pdf_pilot(
        pilot_input=override_input,
        output_root=output_root,
        run_id="pilot-skipped-rerun",
        state=prior_state,
    )
    third_bundle = json.loads(Path(third["workspace_bundle_json"]).read_text(encoding="utf-8"))
    third_manifest = json.loads(Path(third["run_manifest_json"]).read_text(encoding="utf-8"))
    assert third_bundle == first_bundle
    assert third_manifest["input"]["source_document_id"] == expected_doc_id
    for row in third_bundle["datasets"][0]["rows"]:
        assert row["provenance"]["source_document"] == expected_doc_id
        assert row["provenance"]["source_locator"].startswith("sources/")
        assert (
            Path(third["run_manifest_json"]).parent / row["provenance"]["source_locator"]
        ).read_bytes() == pdf_path.read_bytes()

    legacy_manifest = json.loads(Path(third["run_manifest_json"]).read_text(encoding="utf-8"))
    legacy_manifest.pop("source_locators", None)
    legacy_manifest["input"].pop("source_locator", None)
    legacy_manifest["artifact_files"].pop("source_pdf", None)
    Path(third["run_manifest_json"]).write_text(json.dumps(legacy_manifest), encoding="utf-8")
    fourth = run_one_pdf_pilot(
        pilot_input=override_input,
        output_root=output_root,
        run_id="pilot-skipped-rerun",
        state=prior_state,
    )
    fourth_bundle = json.loads(Path(fourth["workspace_bundle_json"]).read_text(encoding="utf-8"))
    assert fourth_bundle == first_bundle

    Path(third["run_manifest_json"]).write_text("{corrupt-json", encoding="utf-8")
    with pytest.raises(ValueError, match="Failed to read prior run manifest"):
        run_one_pdf_pilot(
            pilot_input=override_input,
            output_root=output_root,
            run_id="pilot-skipped-rerun",
            state=prior_state,
        )


def test_one_pdf_input_contract_includes_required_path_env_and_metadata_fields() -> None:
    contract = one_pdf_pilot_input_contract()
    assert contract["required_input_fields"] == (
        "pdf_path",
        "plan_id",
        "plan_period",
        "effective_date",
        "ingestion_date",
    )
    assert contract["path_fields"] == ("pdf_path",)
    assert contract["optional_metadata_fields"] == (
        "source_url",
        "source_document_id",
        "fetched_at",
        "mime_type",
        "default_money_unit_scale",
        "source_authority_tier",
    )

    env_var_by_field = contract["env_var_by_field"]
    assert isinstance(env_var_by_field, dict)
    assert env_var_by_field["pdf_path"] == "ONE_PDF_PILOT_PDF_PATH"
    assert env_var_by_field["plan_id"] == "ONE_PDF_PILOT_PLAN_ID"
    assert env_var_by_field["plan_period"] == "ONE_PDF_PILOT_PLAN_PERIOD"
    assert env_var_by_field["effective_date"] == "ONE_PDF_PILOT_EFFECTIVE_DATE"
    assert env_var_by_field["ingestion_date"] == "ONE_PDF_PILOT_INGESTION_DATE"
    assert env_var_by_field["source_url"] == "ONE_PDF_PILOT_SOURCE_URL"
    assert env_var_by_field["source_document_id"] == "ONE_PDF_PILOT_SOURCE_DOCUMENT_ID"
    assert env_var_by_field["fetched_at"] == "ONE_PDF_PILOT_FETCHED_AT"
    assert env_var_by_field["source_authority_tier"] == "ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER"


def test_resolve_one_pdf_pilot_input_uses_env_fallback(tmp_path: Path) -> None:
    pdf_path = tmp_path / "pilot.pdf"
    _write_pdf_like_text(pdf_path, "Funded Ratio: 78.4%")
    env = {
        "ONE_PDF_PILOT_PDF_PATH": str(pdf_path),
        "ONE_PDF_PILOT_PLAN_ID": "CA-PERS",
        "ONE_PDF_PILOT_PLAN_PERIOD": "FY2024",
        "ONE_PDF_PILOT_EFFECTIVE_DATE": "2024-06-30",
        "ONE_PDF_PILOT_INGESTION_DATE": "2026-03-03",
        "ONE_PDF_PILOT_SOURCE_URL": "https://example.org/ca-2024.pdf",
        "ONE_PDF_PILOT_DEFAULT_MONEY_UNIT_SCALE": "million_usd",
        "ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER": " official-mirror ",
    }
    resolved = resolve_one_pdf_pilot_input(
        pdf_path=None,
        plan_id=None,
        plan_period=None,
        effective_date=None,
        ingestion_date=None,
        env=env,
    )

    assert resolved.pdf_path == pdf_path
    assert resolved.plan_id == "CA-PERS"
    assert resolved.plan_period == "FY2024"
    assert resolved.source_url == "https://example.org/ca-2024.pdf"
    assert resolved.default_money_unit_scale == "million_usd"
    assert resolved.source_authority_tier == "official-mirror"


def test_resolve_one_pdf_pilot_input_prefers_cli_values_over_env(tmp_path: Path) -> None:
    cli_pdf_path = tmp_path / "cli.pdf"
    env_pdf_path = tmp_path / "env.pdf"
    _write_pdf_like_text(cli_pdf_path, "Funded Ratio: 78.4%")
    _write_pdf_like_text(env_pdf_path, "Funded Ratio: 78.4%")
    env = {
        "ONE_PDF_PILOT_PDF_PATH": str(env_pdf_path),
        "ONE_PDF_PILOT_PLAN_ID": "ENV",
        "ONE_PDF_PILOT_PLAN_PERIOD": "ENV",
        "ONE_PDF_PILOT_EFFECTIVE_DATE": "2023-06-30",
        "ONE_PDF_PILOT_INGESTION_DATE": "2026-01-01",
        "ONE_PDF_PILOT_DEFAULT_MONEY_UNIT_SCALE": "usd",
        "ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER": "official",
    }
    resolved = resolve_one_pdf_pilot_input(
        pdf_path=cli_pdf_path,
        plan_id="CLI",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        default_money_unit_scale="thousand_usd",
        source_authority_tier=" high-confidence-third-party ",
        env=env,
    )

    assert resolved.pdf_path == cli_pdf_path
    assert resolved.plan_id == "CLI"
    assert resolved.plan_period == "FY2024"
    assert resolved.default_money_unit_scale == "thousand_usd"
    assert resolved.source_authority_tier == "high-confidence-third-party"


@pytest.mark.parametrize(
    "authority_tier", ["unverified-blog", "OFFICIAL", "", " ", False, 1, [], {}]
)
def test_one_pdf_input_rejects_invalid_declared_authority(
    tmp_path: Path, authority_tier: object
) -> None:
    inputs = {
        "pdf_path": tmp_path / "pilot.pdf",
        "plan_id": "CA-PERS",
        "plan_period": "FY2024",
        "effective_date": "2024-06-30",
        "ingestion_date": "2026-03-03",
    }
    with pytest.raises(ValueError, match="source_authority_tier"):
        OnePdfPilotInput(**inputs, source_authority_tier=authority_tier)

    # An explicitly invalid value must not silently fall back to valid environment metadata.
    with pytest.raises(ValueError, match="source_authority_tier"):
        resolve_one_pdf_pilot_input(
            **inputs,
            source_authority_tier=authority_tier,
            env={"ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER": "official"},
        )


def test_resolve_runtime_options_uses_contract_defaults_and_env() -> None:
    output_root, run_id = resolve_one_pdf_pilot_runtime_options(
        output_root=None,
        run_id=None,
        env={
            "ONE_PDF_PILOT_OUTPUT_ROOT": "pilot-outputs",
            "ONE_PDF_PILOT_RUN_ID": "pilot-run-id",
        },
    )

    assert output_root == Path("pilot-outputs")
    assert run_id == "pilot-run-id"


def test_skipped_pilot_replay_preserves_disclosed_financial_flows(tmp_path, monkeypatch):
    from dataclasses import replace

    import pension_data.ops.one_pdf_pilot as pilot_module
    from pension_data.api.artifact_data import load_query_data_snapshot
    from pension_data.query.saved_views.service import execute_funding_trend_view

    original_parser = pilot_module.parse_pdf_to_funded_input

    def disclosed_parser(payload):
        result = original_parser(payload)
        assert result.raw is not None
        flow_rows = tuple(
            {"label": label, "value": value, "evidence_ref": "p.1#flows"}
            for label, value in [
                ("Employer Contributions", "$100 million"),
                ("Employee Contributions", "$20 million"),
                ("Benefit Payments", "$-30 million"),
                ("Refunds", "$-5 million"),
            ]
        )
        return replace(
            result, raw=replace(result.raw, table_rows=(*result.raw.table_rows, *flow_rows))
        )

    monkeypatch.setattr(pilot_module, "parse_pdf_to_funded_input", disclosed_parser)
    fixture = Path(__file__).resolve().parents[1] / "golden/one_pdf_pilot/fixture_synthetic.pdf"
    pilot_input = OnePdfPilotInput(
        pdf_path=fixture,
        plan_id="FLOW",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-01-01",
    )
    root = tmp_path / "outputs"
    first = run_one_pdf_pilot(pilot_input=pilot_input, output_root=root, run_id="replay-flows")
    manifest = json.loads(Path(first["run_manifest_json"]).read_text())
    flow_run_root = Path(first["run_manifest_json"]).parent
    flow_path = _resolve_declared_artifact_path(
        flow_run_root, manifest["artifact_files"]["financial_flow_rows_json"]
    )
    before = json.loads(flow_path.read_text())
    assert len(before) == 1 and before[0]["net_external_cash_flow_usd"] == 85_000_000
    state_payload = json.loads(Path(first["orchestration_state_json"]).read_text())
    state = DocumentOrchestrationState(
        artifact_records=tuple(
            RawArtifactRecord(**row) for row in state_payload["artifact_records"]
        ),
        processed_artifact_ids=tuple(state_payload["processed_artifact_ids"]),
        published_fact_ids=tuple(state_payload["published_fact_ids"]),
    )
    second = run_one_pdf_pilot(
        pilot_input=pilot_input, output_root=root, run_id="replay-flows", state=state
    )
    ledger = json.loads(Path(second["orchestration_ledger_json"]).read_text())
    assert any(row["status"] == "skipped" for row in ledger["document_outcomes"])
    assert json.loads(flow_path.read_text()) == before
    trend = execute_funding_trend_view(list(load_query_data_snapshot(root).funding_trend_inputs))
    assert len(trend) == 1 and trend[0].net_external_cash_flow_usd == 85_000_000


def test_escalation_and_declared_authority_survive_to_bundle_and_api(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi.testclient import TestClient

    from pension_data.api.app import create_app
    from pension_data.api.artifact_data import load_query_data_snapshot
    from pension_data.api.auth import SCOPE_QUERY, APIKeyStore

    builder_path = (
        Path(__file__).resolve().parents[2] / "scripts" / "web" / "build_workspace_bundle.py"
    )
    builder_spec = importlib.util.spec_from_file_location("build_workspace_bundle", builder_path)
    assert builder_spec is not None and builder_spec.loader is not None
    bundle_builder = importlib.util.module_from_spec(builder_spec)
    builder_spec.loader.exec_module(bundle_builder)

    pdf_path = tmp_path / "pilot.pdf"
    _write_pdf_like_text(
        pdf_path,
        "\n".join(
            (
                "Funded Ratio: 78.4%",
                "AAL: $640 million",
                "AVA: $501.8 million",
                "Discount Rate: 6.8%",
                "Employer Contribution Rate: 12.4%",
                "Employee Contribution Rate: 7.5%",
                "Participant Count: 325000",
            )
        ),
    )

    original_parser = pilot_module.parse_pdf_to_funded_input
    parser_overrides: dict[str, tuple[bool, tuple[str, ...]]] = {
        "doc:ca-pers:fy2024:unknown-auth": (
            True,
            ("doc_lineage_unreadable_pages:1", "manual_review_needed"),
        ),
        "doc:ca-pers:fy2025:third-party": (
            True,
            ("low_confidence_stage:table_assist",),
        ),
        "doc:ca-pers:fy2023:legacy": (False, ()),
    }

    def escalated_parser(payload):
        result = original_parser(payload)
        escalation_required, flags = parser_overrides[payload.source_document_id]
        return replace(
            result,
            escalation_required=escalation_required,
            actionable_flags=flags,
        )

    monkeypatch.setattr(pilot_module, "parse_pdf_to_funded_input", escalated_parser)
    output_root = tmp_path / "outputs"

    # 1. Simultaneous parser escalation + unresolved/unknown authority (HTTPS URL must not infer authority).
    run_unknown = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
            source_url="https://www.calpers.ca.gov/docs/fy2024.pdf",
            source_document_id="doc:ca-pers:fy2024:unknown-auth",
        ),
        output_root=output_root,
        run_id="run-escalated-unknown-authority",
    )
    expected_unknown_context = {
        "actionable_flags": ["doc_lineage_unreadable_pages:1", "manual_review_needed"],
        "escalation_required": True,
        "source_authority_status": "unknown",
        "source_authority_tier": None,
    }
    manifest_unknown = json.loads(
        Path(run_unknown["run_manifest_json"]).read_text(encoding="utf-8")
    )
    assert manifest_unknown["input"].get("source_authority_tier") is None
    assert manifest_unknown.get("review_context") == expected_unknown_context

    direct_unknown_bundle = json.loads(
        Path(run_unknown["workspace_bundle_json"]).read_text(encoding="utf-8")
    )
    rebuilt_unknown_bundle = bundle_builder.build_workspace_bundle(
        Path(run_unknown["run_manifest_json"]).parent
    )
    assert direct_unknown_bundle["datasets"][0]["rows"]
    assert rebuilt_unknown_bundle == direct_unknown_bundle
    assert (
        [row.get("review_context") for row in direct_unknown_bundle["datasets"][0]["rows"]],
        [row.get("review_context") for row in rebuilt_unknown_bundle["datasets"][0]["rows"]],
    ) == (
        [expected_unknown_context] * len(direct_unknown_bundle["datasets"][0]["rows"]),
        [expected_unknown_context] * len(rebuilt_unknown_bundle["datasets"][0]["rows"]),
    )

    with pytest.raises(ValueError, match="source_authority_tier must be one of"):
        OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
            source_authority_tier="unverified-blog",  # type: ignore[arg-type]
        )

    with pytest.raises(ValueError, match="source_authority_tier must be one of"):
        resolve_one_pdf_pilot_input(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-03-03",
            env={"ONE_PDF_PILOT_SOURCE_AUTHORITY_TIER": "unofficial"},
        )

    # 2. Simultaneous parser escalation + declared source authority tier.
    run_declared = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2025",
            effective_date="2025-06-30",
            ingestion_date="2026-03-04",
            source_document_id="doc:ca-pers:fy2025:third-party",
            source_authority_tier="high-confidence-third-party",
        ),
        output_root=output_root,
        run_id="run-escalated-declared-authority",
    )
    expected_declared_context = {
        "actionable_flags": ["low_confidence_stage:table_assist"],
        "escalation_required": True,
        "source_authority_status": "declared",
        "source_authority_tier": "high-confidence-third-party",
    }
    manifest_declared = json.loads(
        Path(run_declared["run_manifest_json"]).read_text(encoding="utf-8")
    )
    assert manifest_declared["input"]["source_authority_tier"] == "high-confidence-third-party"
    assert manifest_declared["review_context"] == expected_declared_context

    direct_declared_bundle = json.loads(
        Path(run_declared["workspace_bundle_json"]).read_text(encoding="utf-8")
    )
    rebuilt_declared_bundle = bundle_builder.build_workspace_bundle(
        Path(run_declared["run_manifest_json"]).parent
    )
    assert direct_declared_bundle["datasets"][0]["rows"]
    assert rebuilt_declared_bundle == direct_declared_bundle
    assert (
        [row["review_context"] for row in direct_declared_bundle["datasets"][0]["rows"]],
        [row["review_context"] for row in rebuilt_declared_bundle["datasets"][0]["rows"]],
    ) == (
        [expected_declared_context] * len(direct_declared_bundle["datasets"][0]["rows"]),
        [expected_declared_context] * len(rebuilt_declared_bundle["datasets"][0]["rows"]),
    )

    # 3. Legacy artifact without persisted review_context or declared authority gets explicit unknowns.
    run_legacy = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-PERS",
            plan_period="FY2023",
            effective_date="2023-06-30",
            ingestion_date="2026-03-02",
            source_document_id="doc:ca-pers:fy2023:legacy",
        ),
        output_root=output_root,
        run_id="run-legacy-unknowns",
    )
    legacy_manifest_path = Path(run_legacy["run_manifest_json"])
    legacy_manifest = json.loads(legacy_manifest_path.read_text(encoding="utf-8"))
    legacy_manifest.pop("review_context", None)
    legacy_manifest["input"].pop("source_authority_tier", None)
    legacy_manifest_path.write_text(json.dumps(legacy_manifest, indent=2), encoding="utf-8")

    expected_legacy_context = {
        "actionable_flags": [],
        "escalation_required": None,
        "source_authority_status": "unknown",
        "source_authority_tier": None,
    }
    rebuilt_legacy_bundle = bundle_builder.build_workspace_bundle(legacy_manifest_path.parent)
    assert rebuilt_legacy_bundle["datasets"][0]["rows"]
    assert [row["review_context"] for row in rebuilt_legacy_bundle["datasets"][0]["rows"]] == [
        expected_legacy_context
    ] * len(rebuilt_legacy_bundle["datasets"][0]["rows"])

    # 4. Multi-run API snapshot and HTTP endpoint preserve each run/document's review_context.
    snapshot = load_query_data_snapshot(output_root)
    expected_by_doc = {
        "doc:ca-pers:fy2024:unknown-auth": expected_unknown_context,
        "doc:ca-pers:fy2025:third-party": expected_declared_context,
        "doc:ca-pers:fy2023:legacy": expected_legacy_context,
    }
    observed_snapshot_contexts = {
        row.source_document_id: row.review_context.to_dict() for row in snapshot.metric_history_rows
    }
    assert observed_snapshot_contexts == expected_by_doc
    for row in snapshot.metric_history_rows:
        assert row.review_context.to_dict() == expected_by_doc[row.source_document_id]

    monkeypatch.setenv("PENSION_DATA_DATA_ZONE", "proprietary")
    monkeypatch.setenv("PENSION_DATA_QUERY_ARTIFACT_ROOT", str(output_root))
    store = APIKeyStore()
    secret, _ = store.create_key(scopes=(SCOPE_QUERY,), label="pilot-review-context")
    client = TestClient(create_app(key_store=store))
    response = client.get(
        "/api/metric-history/CA-PERS",
        headers={"Authorization": f"Bearer {secret}"},
    )
    assert response.status_code == 200
    api_rows = response.json()["rows"]
    expected_metric_identities = {
        (row["provenance"]["source_document"], row["metric"])
        for bundle in (direct_unknown_bundle, direct_declared_bundle, rebuilt_legacy_bundle)
        for row in bundle["datasets"][0]["rows"]
    }
    assert {
        (row.source_document_id, row.metric_name) for row in snapshot.metric_history_rows
    } == expected_metric_identities
    assert {
        (row["source_document_id"], row["metric_name"]) for row in api_rows
    } == expected_metric_identities
    assert {row["source_document_id"] for row in api_rows} == set(expected_by_doc)
    for row in api_rows:
        assert row["review_context"] == expected_by_doc[row["source_document_id"]]


def test_one_pdf_pilot_extracts_okfprs_manager_positions_from_pdf_bytes(tmp_path: Path) -> None:
    """Real PDF-in test: OKFPRS 2024 ACFR yields manager positions with page evidence."""
    okfprs_pdf = (
        Path(__file__).resolve().parents[1]
        / "fixtures"
        / "public_corpus"
        / "okfprs"
        / "2024-Combined-ACFR-OKFF.pdf"
    )
    assert okfprs_pdf.is_file()

    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=okfprs_pdf,
            plan_id="OKFPRS",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-01-01",
        ),
        output_root=tmp_path / "outputs",
        run_id="okfprs-manager-positions",
    )

    relationships = json.loads(
        Path(result["staging_manager_fund_vehicle_relationships_json"]).read_text(encoding="utf-8")
    )
    # Printed page -83- (0-based page index 84, PDF page 85) lists 62 portfolio rows.
    assert len(relationships) == 62
    for row in relationships:
        assert row["evidence_refs"] == ["p.85#table"]

    rel_by_name = {row["manager_name"]: row for row in relationships}
    assert len(rel_by_name) == 62

    core_metrics = json.loads(Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8"))
    holding_rows = [
        row
        for row in core_metrics
        if row["metric_family"] == "holding" and row["metric_name"] == "market_value"
    ]
    assert len(holding_rows) == 62
    holding_by_name = {row["manager_name"]: row for row in holding_rows}

    # Spot-check three printed rows from OKFPRS page -83- (PDF page 85, Fair Value in 000s):
    # - WCM Investment Management: Equity, 187,958 ($187,958,000)
    # - Garcia Hamilton & Associates: Fixed Income, 54,860 ($54,860,000)
    # - Ardian Early Secondary Fund  VI (double space preserved verbatim): Other Assets, 33,551
    spot_checks = (
        ("WCM Investment Management", 187_958.0, 187_958_000.0),
        ("Garcia Hamilton & Associates", 54_860.0, 54_860_000.0),
        ("Ardian Early Secondary Fund  VI", 33_551.0, 33_551_000.0),
    )
    for printed_name, expected_reported, expected_usd in spot_checks:
        assert printed_name in rel_by_name, f"missing manager relationship: {printed_name!r}"
        assert rel_by_name[printed_name]["evidence_refs"] == ["p.85#table"]
        assert holding_by_name[printed_name]["as_reported_value"] == expected_reported
        assert holding_by_name[printed_name]["as_reported_unit"] == "thousand_usd"
        assert holding_by_name[printed_name]["normalized_value"] == expected_usd
        assert holding_by_name[printed_name]["normalized_unit"] == "usd"
        assert holding_by_name[printed_name]["evidence_refs"] == ["p.85#table"]

    # Zero-value dash row ("-$") is preserved with 0.0 reported and normalized value.
    assert holding_by_name["Chautauqua Capital Management"]["as_reported_value"] == 0.0
    assert holding_by_name["Chautauqua Capital Management"]["normalized_value"] == 0.0

    # Exact printed total on page -83- is $3,712,750 (000s) = $3,712,750,000.
    assert sum(row["as_reported_value"] for row in holding_rows) == 3_712_750.0
    assert sum(row["normalized_value"] for row in holding_rows) == 3_712_750_000.0


def _build_multipage_winansi_pdf(pages: list[list[str]]) -> bytes:
    writer = PdfWriter()
    for lines in pages:
        page = writer.add_blank_page(width=612, height=792)
        page[NameObject("/Resources")] = DictionaryObject(
            {
                NameObject("/Font"): DictionaryObject(
                    {
                        NameObject("/F1"): DictionaryObject(
                            {
                                NameObject("/Type"): NameObject("/Font"),
                                NameObject("/Subtype"): NameObject("/Type1"),
                                NameObject("/BaseFont"): NameObject("/Helvetica"),
                                NameObject("/Encoding"): NameObject("/WinAnsiEncoding"),
                            }
                        )
                    }
                )
            }
        )
        ops = ["BT /F1 12 Tf"]
        for index, line in enumerate(lines):
            escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            ops.append(f"1 0 0 1 60 {730 - 20 * index} Tm ({escaped}) Tj")
        ops.append("ET")
        stream = DecodedStreamObject()
        stream.set_data("\n".join(ops).encode("cp1252"))
        page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def test_one_pdf_pilot_discovers_manager_table_on_non_hardcoded_page(tmp_path: Path) -> None:
    pdf_path = tmp_path / "multipage.pdf"
    pdf_path.write_bytes(
        _build_multipage_winansi_pdf(
            [
                [
                    "Funded Ratio: 78.4%",
                    "AAL: $640 million",
                    "AVA: $501.8 million",
                    "Discount Rate: 6.8%",
                    "Employer Contribution Rate: 12.4%",
                    "Employee Contribution Rate: 7.5%",
                    "Participant Count: 325000",
                ],
                [
                    "Portfolio by Investment Type and Manager",
                    "Fair Value (in millions)",
                    "  Alpha  Capital Partners Equity 42 60.0% 30.0%",
                    "  Beta Fixed Advisors Fixed Income - 0.0% 0.0%",
                ],
                [
                    "Appendix notes with no manager table.",
                ],
            ]
        )
    )

    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="SYNTH-MP",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-01-01",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "outputs",
        run_id="multipage-manager-discovery",
    )

    relationships = json.loads(
        Path(result["staging_manager_fund_vehicle_relationships_json"]).read_text(encoding="utf-8")
    )
    assert len(relationships) == 2
    rel_by_name = {row["manager_name"]: row for row in relationships}
    assert set(rel_by_name) == {"Alpha  Capital Partners", "Beta Fixed Advisors"}
    assert rel_by_name["Alpha  Capital Partners"]["evidence_refs"] == ["p.2#table"]
    assert rel_by_name["Beta Fixed Advisors"]["evidence_refs"] == ["p.2#table"]

    core_metrics = json.loads(Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8"))
    holdings = {
        row["manager_name"]: row
        for row in core_metrics
        if row["metric_family"] == "holding" and row["metric_name"] == "market_value"
    }
    assert holdings["Alpha  Capital Partners"]["as_reported_value"] == 42.0
    assert holdings["Alpha  Capital Partners"]["as_reported_unit"] == "million_usd"
    assert holdings["Alpha  Capital Partners"]["normalized_value"] == 42_000_000.0
    assert holdings["Alpha  Capital Partners"]["normalized_unit"] == "usd"
    assert holdings["Beta Fixed Advisors"]["as_reported_value"] == 0.0
    assert holdings["Beta Fixed Advisors"]["normalized_value"] == 0.0
    assert any(row["metric_name"] == "funded_ratio" for row in core_metrics)


def test_one_pdf_pilot_preserves_non_usd_currency_on_manager_table(tmp_path: Path) -> None:
    pdf_path = tmp_path / "canadian_managers.pdf"
    pdf_path.write_bytes(
        _build_multipage_winansi_pdf(
            [
                [
                    "Portfolio by Investment Type and Manager",
                    "Fair Value (in thousands of Canadian dollars)",
                    "  Maple Leaf Equity Partners Equity 12,500 100.0% 100.0%",
                ],
            ]
        )
    )

    result = run_one_pdf_pilot(
        pilot_input=OnePdfPilotInput(
            pdf_path=pdf_path,
            plan_id="CA-ONT",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-01-01",
        ),
        output_root=tmp_path / "outputs",
        run_id="canadian-manager-table",
    )

    core_metrics = json.loads(Path(result["staging_core_metrics_json"]).read_text(encoding="utf-8"))
    holding = next(
        row
        for row in core_metrics
        if row["metric_family"] == "holding" and row["manager_name"] == "Maple Leaf Equity Partners"
    )
    assert holding["as_reported_value"] == 12_500.0
    assert holding["as_reported_unit"] == "thousand_cad"
    assert holding["normalized_value"] == 12_500_000.0
    assert holding["normalized_unit"] == "cad"
    assert holding["evidence_refs"] == ["p.1#table"]

    coverage = json.loads(Path(result["coverage_summary_json"]).read_text(encoding="utf-8"))
    assert coverage["has_required_funded_metrics"] is False
    assert coverage["escalation_required"] is True
    assert "funded_ratio" in coverage["missing_required_metrics"]


def test_manager_table_detects_money_scale_after_spurious_row_like_line(tmp_path: Path) -> None:
    pdf_bytes = _build_multipage_winansi_pdf(
        [
            [
                "  Spurious Equity 1 100.0% 100.0%",
                "Fair Value (in thousands of U.S. dollars)",
                "  Real Manager Equity 187,958 50.0% 50.0%",
            ],
        ]
    )
    from pension_data.interop.manager_table import extract_manager_rows_from_bytes

    rows = extract_manager_rows_from_bytes(pdf_bytes, 0)
    real_row = next(row for row in rows if row.name == "Real Manager")
    assert real_row.fair_value == 187_958.0
    assert real_row.fair_value_unit == "thousand_usd"
