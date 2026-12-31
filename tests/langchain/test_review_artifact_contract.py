"""Contract tests for the first static UI/LangChain review artifact."""

from __future__ import annotations

import importlib.util
import json
import tempfile
from dataclasses import fields
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from pension_data.extract.persistence import (
    build_extraction_persistence_artifacts,
    write_extraction_persistence_artifacts,
)
from pension_data.langchain import review_artifact_cli as artifact_cli
from pension_data.langchain.findings_compare import CompareMetadata
from pension_data.langchain.findings_explain import ExplainMetadata
from pension_data.langchain.findings_export import FindingsExportArtifact
from pension_data.langchain.review_artifact import (
    REVIEWABLE_FINDINGS_ARTIFACT_PATH,
    REVIEWABLE_FINDINGS_SCHEMA_PATH,
    ReviewableFindingsArtifactError,
    build_extraction_quality_dashboard_artifact,
    minimal_findings_json_schema,
    reviewable_findings_schema,
    validate_reviewable_findings_artifact,
    write_reviewable_findings_artifact,
)
from pension_data.ops.foundation import run_foundation_fixture_pipeline

REPO_ROOT = Path(__file__).resolve().parents[2]


def _valid_artifact() -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as tmp_dir:
        contract_path, readiness_path = _write_real_sources(Path(tmp_dir))
        return build_extraction_quality_dashboard_artifact(
            generated_at="2026-05-10T03:20:00Z",
            artifact_date="2026-05-10",
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


def test_schema_file_matches_python_contract() -> None:
    schema_path = REPO_ROOT / REVIEWABLE_FINDINGS_SCHEMA_PATH
    schema = json.loads(schema_path.read_text())

    assert schema == reviewable_findings_schema()
    assert schema["artifact_path"] == REVIEWABLE_FINDINGS_ARTIFACT_PATH
    assert schema["slice"]["first_slice"] == "extraction_quality_dashboard"
    assert "confidence" in schema["findings"]["required_filter_fields"]
    assert schema["minimal_findings_json_schema"] == minimal_findings_json_schema()


def test_minimal_findings_schema_includes_ui_and_explainer_required_fields() -> None:
    minimal_schema = minimal_findings_json_schema()
    required_fields = set(minimal_schema["required_fields"])
    assert {
        "finding_id",
        "entity",
        "period",
        "metric_family",
        "confidence",
        "provenance_refs",
        "citations",
    } <= required_fields


def test_cli_defaults_to_the_selected_first_artifact_slice() -> None:
    with patch("sys.argv", ["build_reviewable_findings_artifact.py"]):
        args = artifact_cli.parse_args()
    assert args.slice == "extraction_quality_dashboard"


def test_cli_rejects_unknown_slice_value() -> None:
    with (
        pytest.raises(SystemExit),
        patch(
            "sys.argv",
            ["build_reviewable_findings_artifact.py", "--slice", "funding_trend"],
        ),
    ):
        artifact_cli.parse_args()


def test_langchain_required_output_fields_are_non_empty_and_exposed() -> None:
    required_output_fields = reviewable_findings_schema()["langchain_actions"][
        "required_output_fields"
    ]
    assert required_output_fields
    assert set(required_output_fields) == {
        "request_id",
        "generated_at",
        "summary",
        "citations",
        "artifact_path",
    }

    metadata_fields = {field.name for field in fields(ExplainMetadata)} | {
        field.name for field in fields(CompareMetadata)
    }
    export_fields = {field.name for field in fields(FindingsExportArtifact)}
    exposed_fields = metadata_fields | export_fields | {"summary", "citations"}

    assert set(required_output_fields) <= exposed_fields


@pytest.mark.parametrize(
    "recorded_output_path",
    [
        REPO_ROOT / "tests/langchain/recorded_outputs/findings_funded_ratio_explain.json",
        REPO_ROOT / "tests/langchain/recorded_outputs/findings_period_compare.json",
    ],
)
def test_langchain_required_output_fields_are_non_empty_in_recorded_outputs(
    recorded_output_path: Path,
) -> None:
    required_output_fields = reviewable_findings_schema()["langchain_actions"][
        "required_output_fields"
    ]
    payload = json.loads(recorded_output_path.read_text(encoding="utf-8"))

    for field in required_output_fields:
        assert field in payload
        value = payload[field]
        if field == "citations":
            assert isinstance(value, list)
            assert value
            assert all(isinstance(citation, str) and citation.strip() for citation in value)
            continue
        assert isinstance(value, str)
        assert value.strip()


def test_valid_artifact_includes_static_ui_and_langchain_contract_fields() -> None:
    artifact = _valid_artifact()

    validate_reviewable_findings_artifact(artifact)


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("source_artifact_ids", "source_artifact_ids"),
        ("findings", "findings"),
        ("langchain_actions", "langchain_actions"),
    ],
)
def test_artifact_requires_publishing_and_interaction_fields(field: str, message: str) -> None:
    artifact = _valid_artifact()
    artifact.pop(field)

    with pytest.raises(ReviewableFindingsArtifactError, match=message):
        validate_reviewable_findings_artifact(artifact)


def test_artifact_rejects_uncited_or_low_quality_finding_rows() -> None:
    artifact = _valid_artifact()
    artifact["findings"][0]["citations"] = []

    with pytest.raises(ReviewableFindingsArtifactError, match="citations"):
        validate_reviewable_findings_artifact(artifact)

    artifact = _valid_artifact()
    artifact["findings"][0]["confidence"] = 1.2

    with pytest.raises(ReviewableFindingsArtifactError, match="confidence"):
        validate_reviewable_findings_artifact(artifact)


def test_artifact_rejects_wrong_slice_id_for_published_path() -> None:
    artifact = _valid_artifact()
    artifact["slice"]["slice_id"] = "allocation_peer_compare"

    with pytest.raises(ReviewableFindingsArtifactError, match="slice_id"):
        validate_reviewable_findings_artifact(artifact)


def test_artifact_rejects_boolean_confidence_values() -> None:
    artifact = _valid_artifact()
    artifact["findings"][0]["confidence"] = True

    with pytest.raises(ReviewableFindingsArtifactError, match="confidence"):
        validate_reviewable_findings_artifact(artifact)


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        (
            lambda action: action.pop("question"),
            "question",
        ),
        (
            lambda action: action.__setitem__("question", ""),
            "question",
        ),
        (
            lambda action: action.pop("finding_ids"),
            "finding_ids",
        ),
        (
            lambda action: action.__setitem__("finding_ids", []),
            "finding_ids",
        ),
        (
            lambda action: action.__setitem__("finding_ids", ["finding:missing"]),
            "unknown findings",
        ),
    ],
)
def test_artifact_rejects_malformed_langchain_actions(mutation: Any, message: str) -> None:
    artifact = _valid_artifact()
    mutation(artifact["langchain_actions"][0])

    with pytest.raises(ReviewableFindingsArtifactError, match=message):
        validate_reviewable_findings_artifact(artifact)


def test_docs_pin_the_published_artifact_path_and_contract() -> None:
    docs = [
        REPO_ROOT / "docs/UI_LANGCHAIN_OPTIONS.md",
        REPO_ROOT / "docs/LANGCHAIN_FOUNDATIONS.md",
        REPO_ROOT / "docs/contracts/reviewable-findings-artifact-contract.md",
        REPO_ROOT / "docs/data/reviewable-findings/README.md",
    ]
    for path in docs:
        text = path.read_text()
        assert REVIEWABLE_FINDINGS_ARTIFACT_PATH in text
        assert "extraction_quality_dashboard" in text


def test_docs_data_readme_pins_generator_command_and_path() -> None:
    readme_path = REPO_ROOT / "docs/data/reviewable-findings/README.md"
    text = readme_path.read_text(encoding="utf-8")
    assert "uv run reviewable-findings-artifact" in text
    assert REVIEWABLE_FINDINGS_ARTIFACT_PATH in text


def test_published_artifact_path_contains_valid_contract_payload() -> None:
    artifact_path = REPO_ROOT / REVIEWABLE_FINDINGS_ARTIFACT_PATH
    artifact = json.loads(artifact_path.read_text())

    validate_reviewable_findings_artifact(artifact)


def test_published_sample_source_ids_are_emitted_paths(tmp_path: Path) -> None:
    artifact_path = REPO_ROOT / REVIEWABLE_FINDINGS_ARTIFACT_PATH
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    ledger, foundation_paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path,
    )
    assert ledger.status == "success", ledger.failures

    persistence_paths = write_extraction_persistence_artifacts(
        build_extraction_persistence_artifacts(), output_root=tmp_path
    )
    emitted_paths = map(Path, (*foundation_paths.values(), *persistence_paths.values()))
    emitted_ids = {
        path.relative_to(tmp_path).as_posix() for path in emitted_paths if path.is_file()
    }

    missing_ids = set(artifact["source_artifact_ids"]) - emitted_ids
    assert (
        not missing_ids
    ), f"Published sample cites paths the producers did not emit: {missing_ids}"


def test_contract_audit_followup_dispositions_include_github_issue_links() -> None:
    audit_path = REPO_ROOT / "docs/reports/reviewable-findings-contract-audit.md"
    lines = audit_path.read_text(encoding="utf-8").splitlines()
    needs_followup_lines = [line for line in lines if "needs-follow-up-issue" in line]

    for line in needs_followup_lines:
        assert "github.com/" in line, line


def test_generator_includes_required_acceptance_fields() -> None:
    artifact = _valid_artifact()

    finding = artifact["findings"][0]
    assert finding["entity"]
    assert finding["period"]
    assert finding["metric_family"]
    assert finding["confidence"] >= 0
    assert finding["provenance_refs"]


def test_writer_persists_valid_artifact_json(tmp_path: Path) -> None:
    artifact = _valid_artifact()
    output = tmp_path / "reviewable-findings.json"

    written = write_reviewable_findings_artifact(artifact, output_path=output)

    assert written == output
    persisted = json.loads(output.read_text(encoding="utf-8"))
    validate_reviewable_findings_artifact(persisted)


_FIXTURE_FINDING_IDS = frozenset(
    {
        "finding:ca-pers:fy2024:funded-ratio",
        "finding:ca-pers:fy2023:funded-ratio",
    }
)


def _write_real_sources(tmp_path: Path) -> tuple[Path, Path]:
    contract_path = tmp_path / "persistence_contract.json"
    contract_path.write_text(
        json.dumps(
            {
                "staging_core_metrics": ["plan_id", "plan_period", "metric_name"],
                "extraction_warnings": ["plan_id", "plan_period", "warning_code"],
            }
        ),
        encoding="utf-8",
    )
    readiness_path = tmp_path / "source_authority_readiness.csv"
    readiness_path.write_text(
        "plan_id,plan_period,cohort,system_type,official_resolution_state,"
        "source_authority_tier,mismatch_reason,extraction_blocker_reason,"
        "is_extraction_ready,readiness_state\n"
        "OR-PERS,FY2024,west,public,resolved,tier_1,,,true,ready\n"
        "NY-CTRS,FY2024,east,public,unresolved,tier_2,missing_acfr,"
        "annual_report_unavailable,false,blocked\n",
        encoding="utf-8",
    )
    return contract_path, readiness_path


def test_build_without_source_paths_raises_before_fixture_fallback() -> None:
    with pytest.raises(ReviewableFindingsArtifactError, match="must be provided"):
        build_extraction_quality_dashboard_artifact()


def test_build_from_sources_derives_findings_from_real_data(tmp_path: Path) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)

    artifact = build_extraction_quality_dashboard_artifact(
        generated_at="2026-05-13T20:00:00Z",
        artifact_date="2026-05-13",
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_path,
    )

    validate_reviewable_findings_artifact(artifact)
    assert artifact["source_artifact_ids"] == [
        contract_path.as_posix(),
        readiness_path.as_posix(),
    ]
    finding_ids = {finding["finding_id"] for finding in artifact["findings"]}
    assert finding_ids.isdisjoint(_FIXTURE_FINDING_IDS)
    assert "finding:OR-PERS:FY2024:extraction-readiness" in finding_ids
    blocked = next(finding for finding in artifact["findings"] if finding["entity"] == "NY-CTRS")
    assert blocked["value"] == 0.0
    assert blocked["severity"] == "warning"
    assert artifact["total_candidate_findings"] == 2
    assert artifact["truncated"] is False


@pytest.mark.parametrize(
    ("contract_arg", "readiness_arg"),
    [
        ("/nonexistent/path.json", "/nonexistent/readiness.csv"),
        ("/nonexistent/path.json", None),
        (None, "/nonexistent/readiness.csv"),
    ],
)
def test_build_from_sources_raises_when_source_artifacts_missing(
    contract_arg: str | None, readiness_arg: str | None
) -> None:
    with pytest.raises(ReviewableFindingsArtifactError):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_arg,
            readiness_csv_path=readiness_arg,
        )


def test_build_from_sources_raises_on_malformed_persistence_contract(tmp_path: Path) -> None:
    contract_path = tmp_path / "persistence_contract.json"
    contract_path.write_text("not-json", encoding="utf-8")
    readiness_path = tmp_path / "readiness.csv"
    readiness_path.write_text("plan_id,plan_period\nOR-PERS,FY2024\n", encoding="utf-8")

    with pytest.raises(ReviewableFindingsArtifactError, match="failed to parse"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


def test_build_from_sources_raises_when_contract_omits_required_columns(
    tmp_path: Path,
) -> None:
    contract_path = tmp_path / "persistence_contract.json"
    contract_path.write_text(
        json.dumps({"staging_core_metrics": ["plan_id", "metric_name"]}),
        encoding="utf-8",
    )
    readiness_path = tmp_path / "readiness.csv"
    readiness_path.write_text(
        "plan_id,plan_period,is_extraction_ready\nOR-PERS,FY2024,true\n",
        encoding="utf-8",
    )

    with pytest.raises(ReviewableFindingsArtifactError, match="plan_period"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


def test_build_from_sources_skips_compare_action_for_single_finding(tmp_path: Path) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    readiness_path.write_text(
        "plan_id,plan_period,cohort,system_type,official_resolution_state,"
        "source_authority_tier,mismatch_reason,extraction_blocker_reason,"
        "is_extraction_ready,readiness_state\n"
        "OR-PERS,FY2024,west,public,resolved,tier_1,,,true,ready\n",
        encoding="utf-8",
    )

    artifact = build_extraction_quality_dashboard_artifact(
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_path,
    )

    validate_reviewable_findings_artifact(artifact)
    assert [action["action"] for action in artifact["langchain_actions"]] == ["explain"]


def test_build_from_sources_marks_and_warns_when_findings_are_truncated(
    tmp_path: Path,
) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    rows = [
        "plan_id,plan_period,cohort,system_type,official_resolution_state,"
        "source_authority_tier,mismatch_reason,extraction_blocker_reason,"
        "is_extraction_ready,readiness_state"
    ]
    rows.extend(
        f"PLAN-{index},FY2024,west,public,resolved,tier_1,,,true,ready" for index in range(30)
    )
    readiness_path.write_text("\n".join(rows) + "\n", encoding="utf-8")

    with pytest.warns(RuntimeWarning, match="truncated"):
        artifact = build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )

    validate_reviewable_findings_artifact(artifact)
    assert artifact["total_candidate_findings"] == 30
    assert artifact["truncated"] is True
    assert len(artifact["findings"]) == 25


def test_build_from_sources_raises_when_readiness_csv_has_no_usable_rows(tmp_path: Path) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    readiness_path = tmp_path / "empty_readiness.csv"
    readiness_path.write_text(
        "plan_id,plan_period,is_extraction_ready\n,,\n",
        encoding="utf-8",
    )

    with pytest.raises(ReviewableFindingsArtifactError, match="no rows"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


_MULTI_SOURCE_HEADER = (
    "plan_id,plan_period,cohort,system_type,official_resolution_state,"
    "source_authority_tier,mismatch_reason,extraction_blocker_reason,"
    "is_extraction_ready,readiness_state"
)
_MULTI_SOURCE_ROWS = (
    "CA-PERS,FY2024,state,public,available_official,official,,,true,ready",
    "CA-PERS,FY2024,state,public,available_non_official_only,"
    "high-confidence-third-party,non_official_only,non_official_only,false,blocked_source",
    "CA-PERS,FY2023,state,public,available_official,official,stale_period,"
    "stale_period,false,blocked_quality",
    "TX-ERS,FY2024,state,public,available_non_official_only,"
    "high-confidence-third-party,non_official_only,non_official_only,false,blocked_source",
)


def _build_from_rows(tmp_path: Path, rows: tuple[str, ...]) -> dict[str, Any]:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    readiness_path.write_text("\n".join((_MULTI_SOURCE_HEADER, *rows)) + "\n", encoding="utf-8")
    return build_extraction_quality_dashboard_artifact(
        generated_at="2026-11-17T00:00:00Z",
        artifact_date="2026-11-17",
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_path,
    )


def test_multi_source_plan_period_findings_are_unambiguous(tmp_path: Path) -> None:
    forward = _build_from_rows(tmp_path, _MULTI_SOURCE_ROWS)
    reversed_rows = _build_from_rows(tmp_path, tuple(reversed(_MULTI_SOURCE_ROWS)))

    validate_reviewable_findings_artifact(forward)
    assert forward == reversed_rows

    finding_ids = [finding["finding_id"] for finding in forward["findings"]]
    assert finding_ids == [
        "finding:CA-PERS:FY2023:extraction-readiness",
        "finding:CA-PERS:FY2024:extraction-readiness",
        "finding:TX-ERS:FY2024:extraction-readiness",
    ]
    assert forward["total_candidate_findings"] == 3

    findings_by_id = {finding["finding_id"]: finding for finding in forward["findings"]}
    readiness_ref = forward["source_artifact_ids"][1]

    ca_2023 = findings_by_id["finding:CA-PERS:FY2023:extraction-readiness"]
    assert ca_2023["value"] == 0.0
    assert ca_2023["severity"] == "warning"
    assert ca_2023["provenance_refs"] == [
        f"{readiness_ref}#CA-PERS:FY2023",
        f"{readiness_ref}#CA-PERS:FY2023:source_authority_tier=official"
        ":readiness_state=blocked_quality:extraction_blocker_reason=stale_period",
    ]

    ca_2024 = findings_by_id["finding:CA-PERS:FY2024:extraction-readiness"]
    assert ca_2024["value"] == 1.0
    assert ca_2024["severity"] == "info"
    assert ca_2024["provenance_refs"] == [
        f"{readiness_ref}#CA-PERS:FY2024",
        f"{readiness_ref}#CA-PERS:FY2024:source_authority_tier=high-confidence-third-party"
        ":readiness_state=blocked_source:extraction_blocker_reason=non_official_only",
        f"{readiness_ref}#CA-PERS:FY2024:source_authority_tier=official"
        ":readiness_state=ready:extraction_blocker_reason=none",
    ]
    assert ca_2024["citations"] == forward["source_artifact_ids"]

    tx_2024 = findings_by_id["finding:TX-ERS:FY2024:extraction-readiness"]
    assert tx_2024["value"] == 0.0
    assert tx_2024["severity"] == "warning"
    assert any("non_official_only" in ref for ref in tx_2024["provenance_refs"])

    compare = next(a for a in forward["langchain_actions"] if a["action"] == "compare")
    assert len(set(compare["finding_ids"])) == 2

    duplicate_ids = json.loads(json.dumps(forward))
    duplicate_ids["findings"].append(dict(duplicate_ids["findings"][0]))
    with pytest.raises(ReviewableFindingsArtifactError, match="duplicates"):
        validate_reviewable_findings_artifact(duplicate_ids)

    duplicate_compare = json.loads(json.dumps(forward))
    for action in duplicate_compare["langchain_actions"]:
        if action["action"] == "compare":
            action["finding_ids"] = [finding_ids[0], finding_ids[0]]
    with pytest.raises(ReviewableFindingsArtifactError, match="two distinct findings"):
        validate_reviewable_findings_artifact(duplicate_compare)


def test_multi_source_plan_period_without_official_ready_source_is_warning(
    tmp_path: Path,
) -> None:
    artifact = _build_from_rows(
        tmp_path,
        (
            "CA-PERS,FY2024,state,public,not_found,high-confidence-third-party,,"
            "official_source_unresolved,false,blocked_source",
            "CA-PERS,FY2024,state,public,available_official,official,stale_period,"
            "stale_period,false,blocked_quality",
        ),
    )

    validate_reviewable_findings_artifact(artifact)
    assert len(artifact["findings"]) == 1
    finding = artifact["findings"][0]
    assert finding["finding_id"] == "finding:CA-PERS:FY2024:extraction-readiness"
    assert finding["value"] == 0.0
    assert finding["severity"] == "warning"
    assert any("official_source_unresolved" in ref for ref in finding["provenance_refs"])
    assert any("stale_period" in ref for ref in finding["provenance_refs"])
    assert [action["action"] for action in artifact["langchain_actions"]] == ["explain"]


@pytest.mark.parametrize(
    ("row_suffix", "blocker_token"),
    [
        (
            "not_found,high-confidence-third-party,,official_source_unresolved,true,blocked_source",
            "official_source_unresolved",
        ),
        (
            "available_official,official,wrong_plan,wrong_plan,true,blocked_quality",
            "wrong_plan",
        ),
        (
            "available_official,official,stale_period,stale_period,true,blocked_quality",
            "stale_period",
        ),
        (
            "available_non_official_only,high-confidence-third-party,non_official_only,"
            "non_official_only,true,blocked_source",
            "non_official_only",
        ),
    ],
    ids=["blocked_source", "wrong_plan", "stale_period", "non_official_only"],
)
def test_standalone_readiness_csv_rejects_contradictory_ready_flags(
    tmp_path: Path,
    row_suffix: str,
    blocker_token: str,
) -> None:
    row = f"CA-PERS,FY2024,state,public,{row_suffix}"
    with pytest.warns(RuntimeWarning, match="CA-PERS FY2024"):
        artifact = _build_from_rows(tmp_path, (row,))
    finding = artifact["findings"][0]
    assert finding["value"] == 0.0
    assert finding["severity"] == "warning"
    assert any(blocker_token in ref for ref in finding["provenance_refs"])


def test_standalone_readiness_csv_official_resolution_alone_contradicts_ready_flag(
    tmp_path: Path,
) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    readiness_path.write_text(
        "plan_id,plan_period,is_extraction_ready,official_resolution_state\n"
        "TX-ERS,FY2024,true,available_non_official_only\n",
        encoding="utf-8",
    )
    with pytest.warns(RuntimeWarning, match="non_official_only"):
        artifact = build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )
    finding = artifact["findings"][0]
    assert finding["value"] == 0.0
    assert finding["severity"] == "warning"


def test_standalone_readiness_csv_third_party_tier_contradicts_ready_flag(
    tmp_path: Path,
) -> None:
    with pytest.warns(RuntimeWarning, match="authority_resolution_mismatch"):
        artifact = _build_from_rows(
            tmp_path,
            (
                "CA-PERS,FY2024,state,public,available_official,"
                "high-confidence-third-party,,,true,ready",
            ),
        )
    finding = artifact["findings"][0]
    assert finding["value"] == 0.0
    assert finding["severity"] == "warning"


def test_standalone_readiness_csv_legacy_three_column_rows_still_accept_ready(
    tmp_path: Path,
) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    readiness_path.write_text(
        "plan_id,plan_period,is_extraction_ready\nOR-PERS,FY2024,true\n",
        encoding="utf-8",
    )
    artifact = build_extraction_quality_dashboard_artifact(
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_path,
    )
    finding = artifact["findings"][0]
    assert finding["value"] == 1.0
    assert finding["severity"] == "info"


def test_validator_rejects_duplicate_finding_ids() -> None:
    artifact = _valid_artifact()
    artifact["findings"][1]["finding_id"] = artifact["findings"][0]["finding_id"]
    for action in artifact["langchain_actions"]:
        action["finding_ids"] = [artifact["findings"][0]["finding_id"]]

    with pytest.raises(ReviewableFindingsArtifactError, match="duplicates"):
        validate_reviewable_findings_artifact(artifact)


def test_validator_rejects_compare_without_two_distinct_findings() -> None:
    artifact = _valid_artifact()
    compare = next(a for a in artifact["langchain_actions"] if a["action"] == "compare")
    compare["finding_ids"] = [compare["finding_ids"][0]] * 2

    with pytest.raises(ReviewableFindingsArtifactError, match="two distinct findings"):
        validate_reviewable_findings_artifact(artifact)


def test_build_accepts_foundation_readiness_when_run_binding_matches_latest_ledger(
    tmp_path: Path,
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    ledger, paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path / "foundation_out",
        run_id="artifact-binding-success",
    )
    assert ledger.status == "success"
    readiness_path = Path(paths["readiness_rows_csv"])

    artifact = build_extraction_quality_dashboard_artifact(
        persistence_contract_path=contract_path,
        readiness_csv_path=readiness_path,
    )
    validate_reviewable_findings_artifact(artifact)


def test_build_rejects_stale_readiness_when_latest_foundation_run_failed(tmp_path: Path) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    ledger, paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path / "foundation_out",
        run_id="artifact-binding-success",
    )
    assert ledger.status == "success"
    readiness_path = Path(paths["readiness_rows_csv"])
    ledger_path = Path(paths["latest_run_ledger_json"])
    failed_payload = json.loads(ledger_path.read_text(encoding="utf-8"))
    failed_payload["status"] = "failed"
    failed_payload["run_id"] = "artifact-binding-failed-rerun"
    ledger_path.write_text(json.dumps(failed_payload, indent=2, sort_keys=True) + "\n")

    with pytest.raises(ReviewableFindingsArtifactError, match="refusing readiness"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


@pytest.mark.parametrize(
    ("problem", "message"),
    [
        ("missing binding", "no run binding"),
        ("missing ledger", "foundation run ledger not found"),
        ("different successful run", "does not match foundation latest run 'newer-success'"),
    ],
)
def test_build_rejects_invalid_foundation_run_evidence(
    tmp_path: Path, problem: str, message: str
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    ledger, paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path / "foundation_out",
        run_id="artifact-binding-missing-sidecar",
    )
    assert ledger.status == "success"
    readiness_path = Path(paths["readiness_rows_csv"])
    ledger_path = Path(paths["latest_run_ledger_json"])
    if problem == "missing binding":
        Path(paths["readiness_rows_run_binding_json"]).unlink()
    elif problem == "missing ledger":
        ledger_path.unlink()
    else:
        payload = json.loads(ledger_path.read_text(encoding="utf-8"))
        payload["run_id"] = "newer-success"
        ledger_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ReviewableFindingsArtifactError, match=message):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


def test_cli_accepts_explicit_legacy_readiness_and_requires_an_explicit_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    contract_path, readiness_path = _write_real_sources(tmp_path)
    output_path = tmp_path / "dashboard.json"
    argv = [
        "reviewable-findings-artifact",
        "--persistence-contract",
        str(contract_path),
        "--readiness-csv",
        str(readiness_path),
        "--output",
        str(output_path),
    ]
    monkeypatch.setattr("sys.argv", argv)
    assert artifact_cli.main() == 0
    validate_reviewable_findings_artifact(json.loads(output_path.read_text(encoding="utf-8")))
    output_path.unlink()

    missing_ledger = tmp_path / "missing-ledger.json"
    monkeypatch.setattr("sys.argv", [*argv, "--foundation-latest-run-ledger", str(missing_ledger)])
    assert artifact_cli.main() == 1
    assert f"foundation run ledger not found: {missing_ledger}" in capsys.readouterr().err
    assert not output_path.exists()


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("rewrite csv", "digest"),
        ("missing digest", "readiness_rows_csv_sha256"),
        ("wrong digest", "digest"),
    ],
)
def test_build_rejects_rewritten_readiness_csv_or_invalid_binding_digest(
    tmp_path: Path, mutation: str, message: str
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    ledger, paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path / "foundation_out",
        run_id="artifact-binding-digest-check",
    )
    assert ledger.status == "success"
    readiness_path = Path(paths["readiness_rows_csv"])
    binding_path = Path(paths["readiness_rows_run_binding_json"])

    if mutation == "rewrite csv":
        readiness_path.write_text(
            "plan_id,plan_period,is_extraction_ready\nOR-PERS,FY2024,true\n",
            encoding="utf-8",
        )
    else:
        payload = json.loads(binding_path.read_text(encoding="utf-8"))
        if mutation == "missing digest":
            payload.pop("readiness_rows_csv_sha256", None)
        else:
            payload["readiness_rows_csv_sha256"] = "0" * 64
        binding_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ReviewableFindingsArtifactError, match=message) as exc_info:
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )
    assert str(binding_path) in str(exc_info.value)


@pytest.mark.parametrize("target", ["ledger", "binding"])
def test_build_and_cli_reject_invalid_utf8_in_ledger_or_binding_with_path(
    tmp_path: Path,
    target: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    ledger, paths = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=tmp_path / "foundation_out",
        run_id=f"artifact-binding-utf8-{target}",
    )
    assert ledger.status == "success"
    readiness_path = Path(paths["readiness_rows_csv"])
    corrupted_path = Path(
        paths["latest_run_ledger_json" if target == "ledger" else "readiness_rows_run_binding_json"]
    )
    corrupted_path.write_bytes(b"\xff\xfe\x80")

    with pytest.raises(ReviewableFindingsArtifactError) as exc_info:
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )
    assert str(corrupted_path) in str(exc_info.value)

    output_path = tmp_path / "should-not-exist.json"
    monkeypatch.setattr(
        "sys.argv",
        [
            "reviewable-findings-artifact",
            "--persistence-contract",
            str(contract_path),
            "--readiness-csv",
            str(readiness_path),
            "--output",
            str(output_path),
        ],
    )
    assert artifact_cli.main() == 1
    stderr = capsys.readouterr().err
    assert "ReviewableFindingsArtifactError" in stderr
    assert str(corrupted_path) in stderr
    assert not output_path.exists()


def test_binding_write_failure_records_failed_coverage_run_and_blocks_dashboard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    foundation_out = tmp_path / "foundation_out"
    fixture_path = REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json"

    first_ledger, first_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=foundation_out,
        run_id="artifact-binding-before-write-failure",
    )
    assert first_ledger.status == "success"
    history_path = Path(first_paths["run_ledger_jsonl"])
    prior_history = history_path.read_text(encoding="utf-8").splitlines()

    def _fail_binding(**kwargs: Any) -> Path:
        raise OSError("disk full writing readiness binding")

    monkeypatch.setattr("pension_data.ops.foundation.publish_readiness_run_binding", _fail_binding)

    failed_ledger, failed_paths = run_foundation_fixture_pipeline(
        fixture_path=fixture_path,
        output_root=foundation_out,
        run_id="artifact-binding-write-failure",
    )
    assert failed_ledger.status == "failed"
    assert any(
        failure.stage == "coverage" and "disk full writing readiness binding" in failure.message
        for failure in failed_ledger.failures
    )
    assert history_path.read_text(encoding="utf-8").splitlines()[:-1] == prior_history
    assert "readiness_rows_run_binding_json" not in failed_paths

    with pytest.raises(ReviewableFindingsArtifactError, match="artifact-binding-write-failure"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=foundation_out / "coverage" / "readiness_rows.csv",
        )


def test_symlinked_standard_readiness_csv_cannot_bypass_ledger_validation(
    tmp_path: Path,
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    foundation_out = tmp_path / "foundation_out"
    coverage_dir = foundation_out / "coverage"
    coverage_dir.mkdir(parents=True)
    shared_csv = tmp_path / "shared" / "readiness.csv"
    shared_csv.parent.mkdir(parents=True)
    shared_csv.write_text("", encoding="utf-8")
    symlinked_csv = coverage_dir / "readiness_rows.csv"
    symlinked_csv.symlink_to(shared_csv)

    success_ledger, _ = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT / "tests/e2e/foundation/fixtures/foundation_fixture_success.json",
        output_root=foundation_out,
        run_id="symlink-success-run",
    )
    assert success_ledger.status == "success"
    artifact = build_extraction_quality_dashboard_artifact(
        persistence_contract_path=contract_path,
        readiness_csv_path=symlinked_csv,
    )
    validate_reviewable_findings_artifact(artifact)

    failed_ledger, _ = run_foundation_fixture_pipeline(
        fixture_path=REPO_ROOT
        / "tests/e2e/foundation/fixtures/foundation_fixture_robots_failure.json",
        output_root=foundation_out,
        run_id="symlink-failed-run",
    )
    assert failed_ledger.status == "failed"

    with pytest.raises(ReviewableFindingsArtifactError, match="symlink-failed-run"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=symlinked_csv,
        )


def test_interrupted_run_reusing_run_id_cannot_bind_to_prior_success_ledger(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    contract_path, _ = _write_real_sources(tmp_path)
    foundation_out = tmp_path / "foundation_out"
    fixture_dir = REPO_ROOT / "tests/e2e/foundation/fixtures"
    success_fixture = fixture_dir / "foundation_fixture_success.json"

    first_ledger, first_paths = run_foundation_fixture_pipeline(
        fixture_path=success_fixture,
        output_root=foundation_out,
        run_id="reused-run-id",
    )
    assert first_ledger.status == "success"
    readiness_path = Path(first_paths["readiness_rows_csv"])
    first_csv_bytes = readiness_path.read_bytes()

    modified_payload = json.loads(success_fixture.read_text(encoding="utf-8"))
    modified_payload["discovered_records"] = [modified_payload["discovered_records"][0]]
    modified_payload["ingestion_items"] = [
        item
        for item in modified_payload["ingestion_items"]
        if item["source_url"] == modified_payload["discovered_records"][0]["source_url"]
    ]
    modified_fixture = tmp_path / "modified_fixture.json"
    modified_fixture.write_text(json.dumps(modified_payload), encoding="utf-8")
    (tmp_path / "registry_seed.csv").write_text(
        (fixture_dir / "registry_seed.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (tmp_path / "source_map.csv").write_text(
        (fixture_dir / "source_map.csv").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    def _interrupt_before_ledger(*args: Any, **kwargs: Any) -> dict[str, str]:
        raise RuntimeError("simulated interruption before write_run_ledger")

    monkeypatch.setattr("pension_data.ops.foundation.write_run_ledger", _interrupt_before_ledger)

    with pytest.raises(RuntimeError, match="simulated interruption"):
        run_foundation_fixture_pipeline(
            fixture_path=modified_fixture,
            output_root=foundation_out,
            run_id="reused-run-id",
        )

    assert readiness_path.read_bytes() != first_csv_bytes

    with pytest.raises(ReviewableFindingsArtifactError, match="execution_id"):
        build_extraction_quality_dashboard_artifact(
            persistence_contract_path=contract_path,
            readiness_csv_path=readiness_path,
        )


def _load_findings_workspace_adapter():
    adapter_path = REPO_ROOT / "scripts" / "web" / "findings_workspace_adapter.py"
    spec = importlib.util.spec_from_file_location("findings_workspace_adapter", adapter_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_published_extraction_quality_dashboard_converts_to_workspace_bundle() -> None:
    adapter = _load_findings_workspace_adapter()
    artifact_path = REPO_ROOT / REVIEWABLE_FINDINGS_ARTIFACT_PATH
    bundle = adapter.load_findings_workspace_bundle(artifact_path, data_origin="fixture")
    assert bundle["contractVersion"]
    assert bundle["data_origin"] == "fixture"
    finding = json.loads(artifact_path.read_text(encoding="utf-8"))["findings"][0]
    row = bundle["datasets"][0]["rows"][0]
    assert row["finding_id"] == finding["finding_id"]
    assert row["plan_period"] == finding["period"]
    assert row["provenance"]["source_document"]
    assert row["provenance"]["evidence_refs"]
