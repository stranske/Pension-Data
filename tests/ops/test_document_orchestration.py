"""Smoke tests for end-to-end document orchestration workflow."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import cast
from unittest.mock import patch

import pytest

import pension_data.ops.document_orchestration as document_orchestration_module
from pension_data.extract.actuarial.metrics import (
    TABLE_ROW_AMBIGUITY_KEY,
    RawFundedActuarialInput,
)
from pension_data.ingest.artifacts import RawArtifactRecord
from pension_data.ops.document_orchestration import (
    DocumentOrchestrationLedger,
    DocumentOrchestrationState,
    JobItemValidationError,
    OrchestrationStageMetric,
    SourceDocumentJobItem,
    run_document_orchestration,
)

# Pytest -k expression for the #1147 verification slice (or use -m none_discovery_regression).
NONE_DISCOVERY_REGRESSION_PYTEST_K = (
    "none_required or null_date or null_source or null_identity or "
    "null_required_fields or rejects_none or validate_job_items_on_main or "
    "coercion_contract or deliberate_break_pre_1146 or recorded_merged_fix_outcome or "
    "recorded_e2e_none_date"
)


def _validate_job_items_pre_1146_str_coercion(
    items: Sequence[SourceDocumentJobItem],
) -> tuple[list[SourceDocumentJobItem], list[JobItemValidationError]]:
    """Pre-#1146 discovery validation (str(None) => non-empty); tests only."""
    validated: list[SourceDocumentJobItem] = []
    errors: list[JobItemValidationError] = []
    for index, item in enumerate(items):
        missing_field: str | None = None
        for field_name in document_orchestration_module._JOB_ITEM_REQUIRED_FIELDS:
            value = str(getattr(item, field_name)).strip()
            if not value:
                missing_field = field_name
                break
        if missing_field is not None:
            errors.append(
                JobItemValidationError(
                    index=index,
                    document_key=document_orchestration_module._validation_document_key(item),
                    field=missing_field,
                )
            )
            continue
        validated.append(item)
    return validated, errors


def _artifact_rows(artifacts: dict[str, object], key: str) -> list[object]:
    value = artifacts[key]
    assert isinstance(value, list)
    return value


def _artifact_payload(artifacts: dict[str, object]) -> dict[str, list[object]]:
    keys = (
        "published_rows",
        "review_queue_rows",
        "financial_flow_rows",
        "risk_exposure_rows",
        "consultant_entity_rows",
        "consultant_engagement_rows",
        "consultant_recommendation_rows",
        "consultant_attribution_rows",
        "lifecycle_event_rows",
        "manager_relationship_rows",
        "extraction_warning_rows",
        "component_coverage_reports",
    )
    return {key: _artifact_rows(artifacts, key) for key in keys}


def _job(
    *,
    source_url: str,
    fetched_at: str,
    source_document_id: str,
    content: bytes,
) -> SourceDocumentJobItem:
    return SourceDocumentJobItem(
        plan_id="CA-PERS",
        plan_period="FY2024",
        source_url=source_url,
        fetched_at=fetched_at,
        mime_type="application/pdf",
        content_bytes=content,
        source_document_id=source_document_id,
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        default_money_unit_scale="million_usd",
    )


def _parser(item: SourceDocumentJobItem, _artifact: object) -> RawFundedActuarialInput:
    marker = item.content_bytes.decode("utf-8", errors="ignore")
    funded_ratio = "79.2%" if "rev2" in marker else "78.4%"
    text_blocks = (
        "consultant:Mercer|Investment consultant",
        "recommendation:Mercer|asset allocation|raise private credit|adopted",
        "attribution:Mercer|asset allocation|board approved in Q4|explicit",
    )
    table_rows = (
        {"label": "Funded Ratio", "value": funded_ratio, "evidence_ref": "p.40"},
        {"label": "AAL", "value": "$640 million", "evidence_ref": "p.40"},
        {"label": "AVA", "value": "$501.8 million", "evidence_ref": "p.40"},
        {"label": "Discount Rate", "value": "6.8%", "evidence_ref": "p.41"},
        {"label": "Employer Contribution Rate", "value": "12.4%", "evidence_ref": "p.41"},
        {"label": "Employee Contribution Rate", "value": "7.5%", "evidence_ref": "p.41"},
        {"label": "Participant Count", "value": "325000", "evidence_ref": "p.42"},
        {"label": "Beginning AUM", "value": "$480 million", "evidence_ref": "p.55"},
        {"label": "Ending AUM", "value": "$501 million", "evidence_ref": "p.55"},
        {"label": "Employer Contributions", "value": "$18 million", "evidence_ref": "p.55"},
        {"label": "Employee Contributions", "value": "$9 million", "evidence_ref": "p.55"},
        {"label": "Benefit Payments", "value": "$-5 million", "evidence_ref": "p.55"},
        {"label": "Refunds", "value": "$-1 million", "evidence_ref": "p.55"},
        {"label": "allocation:Public Equity", "value": "45%", "evidence_ref": "p.61"},
        {"label": "allocation:Private Equity", "value": "25%", "evidence_ref": "p.61"},
        {"label": "fee:Mercer:management_fee:rate", "value": "0.55%", "evidence_ref": "p.62"},
        {
            "label": "fee:Mercer:management_fee:amount",
            "value": "$2.4 million",
            "evidence_ref": "p.62",
        },
        {
            "label": "risk:derivatives:swaps:policy_limit",
            "value": "$45 million",
            "evidence_ref": "p.70",
        },
        {
            "label": "risk:derivatives:swaps:realized_exposure",
            "value": "$21 million",
            "evidence_ref": "p.70",
        },
        {
            "label": "risk:securities_lending:core:policy_limit",
            "value": "$30 million",
            "evidence_ref": "p.71",
        },
        {
            "label": "risk:securities_lending:core:realized_exposure",
            "value": "$12 million",
            "evidence_ref": "p.71",
        },
        {
            "label": "position:Alpha Capital:Fund I:market_value",
            "value": "$33 million",
            "evidence_ref": "p.88",
        },
        {
            "label": "position:Alpha Capital:Fund I:commitment",
            "value": "$40 million",
            "evidence_ref": "p.88",
        },
        {
            "label": "position:Alpha Capital:Fund I:unfunded",
            "value": "$7 million",
            "evidence_ref": "p.88",
        },
    )
    return RawFundedActuarialInput(
        source_document_id=item.source_document_id,
        source_url=item.source_url,
        effective_date=item.effective_date,
        ingestion_date=item.ingestion_date,
        default_money_unit_scale=item.default_money_unit_scale,
        text_blocks=text_blocks,
        table_rows=table_rows,
    )


def test_one_document_run_is_reproducible_and_idempotent() -> None:
    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )

    first_ledger, first_state, first_artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-1",
        max_retries_per_stage=1,
    )
    second_ledger, second_state, second_artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=first_state,
        run_id="run-2",
        max_retries_per_stage=1,
    )

    assert first_ledger.status == "success"
    assert first_ledger.document_outcomes[0].status == "processed"
    assert first_ledger.document_outcomes[0].promoted_fact_count > 0
    assert len(_artifact_rows(first_artifacts, "published_rows")) > 0
    assert len(_artifact_rows(first_artifacts, "financial_flow_rows")) == 1
    assert len(_artifact_rows(first_artifacts, "risk_exposure_rows")) >= 2
    assert len(_artifact_rows(first_artifacts, "consultant_engagement_rows")) == 1
    assert len(_artifact_rows(first_artifacts, "lifecycle_event_rows")) >= 1
    domain_metrics = {
        (metric.stage, metric.domain)
        for metric in first_ledger.stage_metrics
        if metric.domain is not None
    }
    for domain in (
        "funded_actuarial",
        "financial_flow",
        "allocation_fee",
        "risk_exposure",
        "consultant",
        "manager_position",
    ):
        assert ("parse_extract", domain) in domain_metrics
        assert ("validation", domain) in domain_metrics
        assert ("publish", domain) in domain_metrics
    assert len(_artifact_rows(first_artifacts, "component_coverage_reports")) == 1
    first_report = _artifact_rows(first_artifacts, "component_coverage_reports")[0][
        "component_coverage_report"
    ]
    assert first_report["is_valid"] is True
    assert first_report["expected_component_count"] == 19
    assert first_ledger.failures == ()

    assert second_ledger.status == "success"
    assert second_ledger.document_outcomes[0].status == "skipped"
    assert _artifact_rows(second_artifacts, "published_rows") == []
    assert _artifact_payload(second_artifacts) == {
        "published_rows": [],
        "review_queue_rows": [],
        "financial_flow_rows": [],
        "risk_exposure_rows": [],
        "consultant_entity_rows": [],
        "consultant_engagement_rows": [],
        "consultant_recommendation_rows": [],
        "consultant_attribution_rows": [],
        "lifecycle_event_rows": [],
        "manager_relationship_rows": [],
        "extraction_warning_rows": [],
        "component_coverage_reports": [],
    }
    assert second_state.published_fact_ids == first_state.published_fact_ids


def _published_fact_ids(artifacts: dict[str, object]) -> list[str]:
    rows = _artifact_rows(artifacts, "published_rows")
    return sorted(str(row["fact_id"]) for row in rows)


def test_validate_job_items_partitions_valid_and_invalid_without_raising() -> None:
    """Contract validation must collect every rejection; raising aborts unaffected items."""
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    missing_source_id = replace(
        valid,
        source_url="https://example.org/ca-2024-other.pdf",
        fetched_at="2026-03-04T00:00:00Z",
        source_document_id="",
        content_bytes=b"doc-other",
    )
    missing_plan_id = replace(
        valid,
        source_url="https://example.org/ca-2024-third.pdf",
        fetched_at="2026-03-05T00:00:00Z",
        plan_id="",
        content_bytes=b"doc-third",
    )

    valid_items, errors = document_orchestration_module._validate_job_items(
        [valid, missing_source_id, missing_plan_id]
    )

    assert [item.source_document_id for item in valid_items] == [valid.source_document_id]
    assert len(errors) == 2
    assert errors[0].index == 1
    assert errors[0].field == "source_document_id"
    assert errors[0].document_key == ("CA-PERS|FY2024|https://example.org/ca-2024-other.pdf")
    assert errors[1].index == 2
    assert errors[1].field == "plan_id"
    assert errors[1].document_key is None

    all_invalid_items, all_invalid_errors = document_orchestration_module._validate_job_items(
        [missing_source_id, missing_plan_id]
    )
    assert all_invalid_items == []
    assert len(all_invalid_errors) == 2


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", document_orchestration_module._JOB_ITEM_REQUIRED_FIELDS)
def test_validate_job_items_rejects_none_required_string_fields(field: str) -> None:
    """Discovery must treat absent values as missing, not str(None) => \"None\" (#1143)."""
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    overrides: dict[str, object] = {field: cast(str, None)}
    if field != "source_url":
        overrides["source_url"] = f"https://example.org/ca-2024-none-{field}.pdf"
    invalid = replace(valid, **overrides)

    valid_items, errors = document_orchestration_module._validate_job_items([invalid])

    assert valid_items == []
    assert len(errors) == 1
    assert errors[0].index == 0
    assert errors[0].field == field


@pytest.mark.none_discovery_regression
def test_none_required_fields_reject_not_str_coercion_contract() -> None:
    """Guard for #1147: pre-#1146 used str(None) => \"None\", which is non-empty (#1143)."""
    item = replace(
        _job(
            source_url="https://example.org/ca-2024-none-coercion.pdf",
            fetched_at="2026-03-09T00:00:00Z",
            source_document_id="doc:ca:2024:none-coercion",
            content=b"doc-none-coercion",
        ),
        effective_date=cast(str, None),
    )
    coerced = str(item.effective_date).strip()
    assert coerced == "None"

    valid_items, errors = document_orchestration_module._validate_job_items([item])
    assert valid_items == []
    assert len(errors) == 1
    assert errors[0].field == "effective_date"


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", document_orchestration_module._JOB_ITEM_REQUIRED_FIELDS)
def test_deliberate_break_pre_1146_coercion_would_accept_none(field: str) -> None:
    """Recorded fail-before-fix: pre-#1146 validation treated str(None) as present."""
    overrides: dict[str, object] = {field: cast(str, None)}
    if field != "source_url":
        overrides["source_url"] = f"https://example.org/ca-2024-deliberate-break-{field}.pdf"
    item = replace(
        _job(
            source_url="https://example.org/ca-2024-deliberate-break.pdf",
            fetched_at="2026-03-10T00:00:00Z",
            source_document_id=f"doc:ca:2024:deliberate-break-{field}",
            content=f"doc-deliberate-break-{field}".encode(),
        ),
        **overrides,
    )
    legacy_valid, legacy_errors = _validate_job_items_pre_1146_str_coercion([item])
    current_valid, current_errors = document_orchestration_module._validate_job_items([item])

    assert legacy_valid == [item]
    assert legacy_errors == []
    assert current_valid == []
    assert len(current_errors) == 1
    assert current_errors[0].field == field


@pytest.mark.parametrize("valid_first", [True, False])
def test_mixed_batch_passes_only_valid_items_to_raw_artifact_ingestion(
    valid_first: bool,
) -> None:
    """ingest_raw_artifacts_with_ids should not see contract-rejected job items."""
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    invalid = replace(
        valid,
        source_url="https://example.org/ca-2024-other.pdf",
        fetched_at="2026-03-04T00:00:00Z",
        source_document_id="",
        content_bytes=b"doc-other",
    )
    batch = [valid, invalid] if valid_first else [invalid, valid]
    ingestion_input_urls: list[str] = []
    original_ingest = document_orchestration_module.ingest_raw_artifacts_with_ids

    def record_ingestion_inputs(**kwargs: object) -> object:
        inputs = kwargs["inputs"]
        assert isinstance(inputs, list)
        ingestion_input_urls.extend(row.source_url for row in inputs)
        return original_ingest(**kwargs)

    with patch.object(
        document_orchestration_module,
        "ingest_raw_artifacts_with_ids",
        side_effect=record_ingestion_inputs,
    ):
        run_document_orchestration(
            documents=batch,
            parser=_parser,
            state=DocumentOrchestrationState(),
            run_id="run-ingest-spy",
            max_retries_per_stage=1,
        )

    assert ingestion_input_urls == [valid.source_url]


@pytest.mark.parametrize("valid_first", [True, False])
def test_mixed_batch_continues_valid_items_when_one_has_blank_source_document_id(
    valid_first: bool,
) -> None:
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    invalid = replace(
        valid,
        source_url="https://example.org/ca-2024-other.pdf",
        fetched_at="2026-03-04T00:00:00Z",
        source_document_id="",
        content_bytes=b"doc-other",
    )
    batch = [valid, invalid] if valid_first else [invalid, valid]

    solo_ledger, solo_state, solo_artifacts = run_document_orchestration(
        documents=[valid],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-solo",
        max_retries_per_stage=1,
    )
    assert solo_ledger.status == "success"
    solo_fact_ids = _published_fact_ids(solo_artifacts)

    mixed_ledger, mixed_state, mixed_artifacts = run_document_orchestration(
        documents=batch,
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-mixed",
        max_retries_per_stage=1,
    )

    assert mixed_ledger.status == "failed"
    assert len(solo_fact_ids) == 14
    assert _artifact_rows(mixed_artifacts, "published_rows") == _artifact_rows(
        solo_artifacts, "published_rows"
    )
    assert _published_fact_ids(mixed_artifacts) == solo_fact_ids
    assert mixed_state.processed_artifact_ids == solo_state.processed_artifact_ids
    assert mixed_state.published_fact_ids == solo_state.published_fact_ids

    discovery = next(m for m in mixed_ledger.stage_metrics if m.stage == "discovery")
    assert discovery.error_count == 1
    discovery_failures = [f for f in mixed_ledger.failures if f.stage == "discovery"]
    assert len(discovery_failures) == 1
    invalid_index = 1 if valid_first else 0
    assert discovery_failures[0].message == (
        f"index={invalid_index} missing required field: source_document_id"
    )
    assert discovery_failures[0].document_key == (
        "CA-PERS|FY2024|https://example.org/ca-2024-other.pdf"
    )

    retry_ledger, retry_state, retry_artifacts = run_document_orchestration(
        documents=[valid],
        parser=_parser,
        state=mixed_state,
        run_id="run-mixed-replay",
        max_retries_per_stage=1,
    )
    assert retry_ledger.status == "success"
    assert len(retry_ledger.document_outcomes) == 1
    assert retry_ledger.document_outcomes[0].status == "skipped"
    assert retry_state == mixed_state
    assert retry_state.published_fact_ids == mixed_state.published_fact_ids
    assert _artifact_payload(retry_artifacts) == {
        "published_rows": [],
        "review_queue_rows": [],
        "financial_flow_rows": [],
        "risk_exposure_rows": [],
        "consultant_entity_rows": [],
        "consultant_engagement_rows": [],
        "consultant_recommendation_rows": [],
        "consultant_attribution_rows": [],
        "lifecycle_event_rows": [],
        "manager_relationship_rows": [],
        "extraction_warning_rows": [],
        "component_coverage_reports": [],
    }
    assert _published_fact_ids(retry_artifacts) == []


@pytest.mark.none_discovery_regression
def test_mixed_batch_rejects_null_required_fields_without_coercion() -> None:
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    null_source_id = replace(
        valid,
        source_url="https://example.org/ca-2024-other.pdf",
        fetched_at="2026-03-04T00:00:00Z",
        source_document_id=cast(str, None),
        content_bytes=b"doc-other",
    )
    null_plan_id = replace(
        valid,
        source_url="https://example.org/ca-2024-third.pdf",
        fetched_at="2026-03-05T00:00:00Z",
        plan_id=cast(str, None),
        content_bytes=b"doc-third",
    )

    solo_ledger, solo_state, solo_artifacts = run_document_orchestration(
        documents=[valid],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-null-solo",
        max_retries_per_stage=1,
    )
    assert solo_ledger.status == "success"
    solo_fact_ids = _published_fact_ids(solo_artifacts)
    assert len(solo_fact_ids) == 14

    mixed_ledger, mixed_state, mixed_artifacts = run_document_orchestration(
        documents=[null_source_id, valid, null_plan_id],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-null-mixed",
        max_retries_per_stage=1,
    )

    assert mixed_ledger.status == "failed"
    discovery = next(m for m in mixed_ledger.stage_metrics if m.stage == "discovery")
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 2
    discovery_failures = [f for f in mixed_ledger.failures if f.stage == "discovery"]
    assert len(discovery_failures) == 2
    assert discovery_failures[0].message == "index=0 missing required field: source_document_id"
    assert discovery_failures[0].document_key == (
        "CA-PERS|FY2024|https://example.org/ca-2024-other.pdf"
    )
    assert discovery_failures[1].message == "index=2 missing required field: plan_id"
    assert discovery_failures[1].document_key is None
    assert _artifact_rows(mixed_artifacts, "published_rows") == _artifact_rows(
        solo_artifacts, "published_rows"
    )
    assert _published_fact_ids(mixed_artifacts) == solo_fact_ids
    assert mixed_state.published_fact_ids == solo_state.published_fact_ids
    assert mixed_state.artifact_records == solo_state.artifact_records


def _discovery_metric(ledger: DocumentOrchestrationLedger) -> OrchestrationStageMetric:
    return next(metric for metric in ledger.stage_metrics if metric.stage == "discovery")


def _solo_valid_baseline() -> (
    tuple[DocumentOrchestrationLedger, DocumentOrchestrationState, dict[str, object]]
):
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    ledger, state, artifacts = run_document_orchestration(
        documents=[valid],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-null-baseline",
        max_retries_per_stage=1,
    )
    assert ledger.status == "success"
    return ledger, state, artifacts


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("effective_date", "ingestion_date"))
def test_null_date_required_fields_fail_discovery_without_state_or_publish_side_effects(
    field: str,
) -> None:
    """Regression for #1143/#1146: str(None) used to coerce to a non-empty string at discovery."""
    before = _solo_valid_baseline()[1]
    invalid = replace(
        _job(
            source_url="https://example.org/ca-2024-bad-dates.pdf",
            fetched_at="2026-03-06T00:00:00Z",
            source_document_id="doc:ca:2024:bad-dates",
            content=b"doc-bad-dates",
        ),
        **{field: cast(str, None)},
    )
    ledger, after, artifacts = run_document_orchestration(
        documents=[invalid],
        parser=_parser,
        state=before,
        run_id=f"run-null-{field}",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert ledger.failures[0].stage == "discovery"
    assert field in ledger.failures[0].message
    assert after.artifact_records == before.artifact_records
    assert after.published_fact_ids == before.published_fact_ids
    assert artifacts.get("published_rows", []) == []


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("mime_type", "fetched_at"))
def test_null_metadata_required_fields_fail_discovery_without_state_or_publish_side_effects(
    field: str,
) -> None:
    """#1147: every required string field must fail discovery when set to None."""
    before = _solo_valid_baseline()[1]
    invalid = replace(
        _job(
            source_url="https://example.org/ca-2024-bad-metadata.pdf",
            fetched_at="2026-03-12T00:00:00Z",
            source_document_id="doc:ca:2024:bad-metadata",
            content=b"doc-bad-metadata",
        ),
        **{field: cast(str, None)},
    )
    ledger, after, artifacts = run_document_orchestration(
        documents=[invalid],
        parser=_parser,
        state=before,
        run_id=f"run-null-{field}",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert ledger.failures[0].stage == "discovery"
    assert field in ledger.failures[0].message
    assert after.artifact_records == before.artifact_records
    assert after.published_fact_ids == before.published_fact_ids
    assert artifacts.get("published_rows", []) == []


@pytest.mark.none_discovery_regression
def test_null_source_document_id_leaves_artifact_records_unchanged() -> None:
    before = DocumentOrchestrationState()
    invalid = replace(
        _job(
            source_url="https://example.org/ca-2024-null-id.pdf",
            fetched_at="2026-03-07T00:00:00Z",
            source_document_id="doc:ca:2024:null-id",
            content=b"doc-null-id",
        ),
        source_document_id=cast(str, None),
    )
    ledger, after, artifacts = run_document_orchestration(
        documents=[invalid],
        parser=_parser,
        state=before,
        run_id="run-null-source-document-id",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert ledger.failures[0].stage == "discovery"
    assert "source_document_id" in ledger.failures[0].message
    assert after.artifact_records == before.artifact_records
    assert after.published_fact_ids == before.published_fact_ids
    assert artifacts == {}
    assert artifacts.get("published_rows", []) == []


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("plan_id", "plan_period", "source_url"))
def test_null_identity_required_fields_fail_discovery_without_state_or_publish_side_effects(
    field: str,
) -> None:
    """#1147: identity fields with None must fail discovery without mutating orchestration state."""
    before = DocumentOrchestrationState()
    overrides: dict[str, object] = {
        "fetched_at": "2026-03-13T00:00:00Z",
        "source_document_id": f"doc:ca:2024:null-identity-{field}",
        "content_bytes": f"doc-null-identity-{field}".encode(),
        field: cast(str, None),
    }
    if field != "source_url":
        overrides["source_url"] = f"https://example.org/ca-2024-null-identity-{field}.pdf"
    invalid = replace(
        _job(
            source_url="https://example.org/ca-2024-null-identity.pdf",
            fetched_at="2026-03-12T00:00:00Z",
            source_document_id="doc:ca:2024:null-identity",
            content=b"doc-null-identity",
        ),
        **overrides,
    )
    ledger, after, artifacts = run_document_orchestration(
        documents=[invalid],
        parser=_parser,
        state=before,
        run_id=f"run-null-identity-{field}",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert ledger.failures[0].stage == "discovery"
    assert field in ledger.failures[0].message
    assert after.artifact_records == before.artifact_records
    assert after.published_fact_ids == before.published_fact_ids
    assert artifacts == {}
    assert artifacts.get("published_rows", []) == []


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("effective_date", "ingestion_date"))
def test_recorded_e2e_none_date_fail_before_fix_pass_after(field: str) -> None:
    """Recorded #1147 outcome: pre-#1146 discovery treated None as present; main rejects it."""
    invalid = replace(
        _job(
            source_url=f"https://example.org/ca-2024-recorded-e2e-{field}.pdf",
            fetched_at="2026-03-13T00:00:00Z",
            source_document_id=f"doc:ca:2024:recorded-e2e-{field}",
            content=f"doc-recorded-e2e-{field}".encode(),
        ),
        **{field: cast(str, None)},
    )
    with patch.object(
        document_orchestration_module,
        "_validate_job_items",
        _validate_job_items_pre_1146_str_coercion,
    ):
        legacy_ledger, _, _ = run_document_orchestration(
            documents=[invalid],
            parser=_parser,
            state=DocumentOrchestrationState(),
            run_id=f"run-recorded-legacy-discovery-{field}",
            max_retries_per_stage=1,
        )
    assert _discovery_metric(legacy_ledger).status == "ok"

    before = DocumentOrchestrationState()
    ledger, after, artifacts = run_document_orchestration(
        documents=[invalid],
        parser=_parser,
        state=before,
        run_id=f"run-recorded-main-discovery-{field}",
        max_retries_per_stage=1,
    )
    discovery = _discovery_metric(ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert after.artifact_records == before.artifact_records
    assert after.published_fact_ids == before.published_fact_ids
    assert artifacts == {}
    assert artifacts.get("published_rows", []) == []


@pytest.mark.none_discovery_regression
def test_recorded_merged_fix_outcome_none_discovery_regression_slice() -> None:
    """#1147: merged #1146 guard; slice proves fail-before (legacy helper) vs pass-after (main)."""
    field = "effective_date"
    item = replace(
        _job(
            source_url="https://example.org/ca-2024-recorded-outcome.pdf",
            fetched_at="2026-03-11T00:00:00Z",
            source_document_id="doc:ca:2024:recorded-outcome",
            content=b"doc-recorded-outcome",
        ),
        effective_date=cast(str, None),
    )
    legacy_valid, legacy_errors = _validate_job_items_pre_1146_str_coercion([item])
    current_valid, current_errors = document_orchestration_module._validate_job_items([item])
    assert legacy_valid == [item] and legacy_errors == []
    assert current_valid == [] and current_errors[0].field == field


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("effective_date", "ingestion_date"))
def test_null_date_required_field_does_not_block_valid_documents_in_batch(
    field: str,
) -> None:
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    invalid = replace(
        valid,
        source_url=f"https://example.org/ca-2024-null-{field}.pdf",
        fetched_at="2026-03-08T00:00:00Z",
        source_document_id=f"doc:ca:2024:null-{field}",
        content_bytes=f"doc-null-{field}".encode(),
        **{field: cast(str, None)},
    )
    _, solo_state, solo_artifacts = _solo_valid_baseline()
    solo_fact_ids = _published_fact_ids(solo_artifacts)

    mixed_ledger, mixed_state, mixed_artifacts = run_document_orchestration(
        documents=[invalid, valid],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id=f"run-null-mixed-date-{field}",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(mixed_ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert mixed_ledger.failures[0].stage == "discovery"
    assert field in mixed_ledger.failures[0].message
    assert _artifact_rows(mixed_artifacts, "published_rows") == _artifact_rows(
        solo_artifacts, "published_rows"
    )
    assert _published_fact_ids(mixed_artifacts) == solo_fact_ids
    assert mixed_state.published_fact_ids == solo_state.published_fact_ids
    assert mixed_state.artifact_records == solo_state.artifact_records


@pytest.mark.none_discovery_regression
@pytest.mark.parametrize("field", ("plan_id", "plan_period", "source_url"))
def test_null_identity_required_field_does_not_block_valid_documents_in_batch(
    field: str,
) -> None:
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    invalid_overrides: dict[str, object] = {
        "fetched_at": "2026-03-08T00:00:00Z",
        "source_document_id": f"doc:ca:2024:null-{field}",
        "content_bytes": f"doc-null-{field}".encode(),
        field: cast(str, None),
    }
    if field != "source_url":
        invalid_overrides["source_url"] = f"https://example.org/ca-2024-null-{field}.pdf"
    invalid = replace(valid, **invalid_overrides)
    _, solo_state, solo_artifacts = _solo_valid_baseline()
    solo_fact_ids = _published_fact_ids(solo_artifacts)

    mixed_ledger, mixed_state, mixed_artifacts = run_document_orchestration(
        documents=[invalid, valid],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id=f"run-null-mixed-{field}",
        max_retries_per_stage=1,
    )

    discovery = _discovery_metric(mixed_ledger)
    assert discovery.status != "ok"
    assert discovery.status == "error"
    assert discovery.error_count == 1
    assert mixed_ledger.failures[0].stage == "discovery"
    assert field in mixed_ledger.failures[0].message
    assert _artifact_rows(mixed_artifacts, "published_rows") == _artifact_rows(
        solo_artifacts, "published_rows"
    )
    assert _published_fact_ids(mixed_artifacts) == solo_fact_ids
    assert mixed_state.published_fact_ids == solo_state.published_fact_ids
    assert mixed_state.artifact_records == solo_state.artifact_records


def test_all_invalid_batch_fails_at_discovery_without_publishing() -> None:
    """All-invalid input keeps the early-return path with no ingestion side effects."""
    valid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    missing_source_id = replace(
        valid,
        source_url="https://example.org/ca-2024-other.pdf",
        fetched_at="2026-03-04T00:00:00Z",
        source_document_id="",
        content_bytes=b"doc-other",
    )
    missing_plan_id = replace(
        valid,
        source_url="https://example.org/ca-2024-third.pdf",
        fetched_at="2026-03-05T00:00:00Z",
        plan_id="",
        content_bytes=b"doc-third",
    )
    initial_state = DocumentOrchestrationState()

    ledger, after_state, artifacts = run_document_orchestration(
        documents=[missing_source_id, missing_plan_id],
        parser=_parser,
        state=initial_state,
        run_id="run-all-invalid",
        max_retries_per_stage=1,
    )

    assert ledger.status == "failed"
    assert ledger.document_outcomes == ()
    assert artifacts == {}
    assert after_state == initial_state
    assert len(ledger.failures) == 2
    discovery = next(m for m in ledger.stage_metrics if m.stage == "discovery")
    assert discovery.status == "error"
    assert discovery.error_count == 2
    assert discovery.record_count == 0


def test_consultant_engagement_orchestration_import_selects_staging_row(tmp_path: Path) -> None:
    from pension_data.db.consultant_engagement_import import (
        import_consultant_engagements_from_run,
        load_consultant_engagement_staging_rows,
    )
    from pension_data.db.staging_persistence import stable_consultant_engagement_id
    from pension_data.db.strategy import connect_database, resolve_database_config

    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    run_id = "run-consultant-import"
    _ledger, _state, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id=run_id,
        max_retries_per_stage=1,
        output_root=tmp_path,
    )
    artifact_row = _artifact_rows(artifacts, "consultant_engagement_rows")[0]
    assert isinstance(artifact_row, dict)
    assert artifact_row["consultant_name"] == "Mercer"
    assert artifact_row["role_description"] == "Investment consultant"
    assert isinstance(artifact_row.get("consultant_canonical_id"), str)
    assert artifact_row["consultant_canonical_id"].strip()

    run_dir = tmp_path / "document_orchestration" / run_id
    staging_rows = load_consultant_engagement_staging_rows(run_dir)
    assert len(staging_rows) == 1
    staging_row = staging_rows[0]
    assert staging_row["engagement_id"] == stable_consultant_engagement_id(
        plan_id="CA-PERS",
        plan_period="FY2024",
        consultant_canonical_id=str(artifact_row["consultant_canonical_id"]),
        source_document_id="doc:ca:2024:v1",
    )
    assert staging_row["benchmark_version"] == "v1"

    database_url = f"sqlite:///{tmp_path / 'staging.sqlite'}"
    assert import_consultant_engagements_from_run(run_dir, database_url=database_url) == 1
    assert import_consultant_engagements_from_run(run_dir, database_url=database_url) == 0

    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        stored = connection.execute(
            """
            SELECT plan_id, plan_period, consultant_name, role_description,
                   relationship_completeness, source_document_id, effective_date,
                   ingestion_date, benchmark_version
            FROM staging_consultant_engagements
            WHERE engagement_id = ?
            """,
            (staging_row["engagement_id"],),
        ).fetchone()
    finally:
        connection.close()

    assert stored == (
        "CA-PERS",
        "FY2024",
        "Mercer",
        "Investment consultant",
        "complete",
        "doc:ca:2024:v1",
        "2024-06-30",
        "2026-03-03",
        "v1",
    )


def test_consultant_engagements_keep_each_document_provenance_for_shared_plan_period(
    tmp_path: Path,
) -> None:
    from pension_data.db.consultant_engagement_import import (
        import_consultant_engagements_from_run,
    )
    from pension_data.db.strategy import connect_database, resolve_database_config

    document_a = _job(
        source_url="https://example.org/ca-2024-a.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:a",
        content=b"doc-a",
    )
    document_b = replace(
        _job(
            source_url="https://example.org/ca-2024-b.pdf",
            fetched_at="2026-03-04T00:00:00Z",
            source_document_id="doc:ca:2024:b",
            content=b"doc-b",
        ),
        effective_date="2024-07-31",
        ingestion_date="2026-03-04",
    )
    run_id = "run-consultant-two-documents"
    run_document_orchestration(
        documents=[document_a, document_b],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id=run_id,
        max_retries_per_stage=1,
        output_root=tmp_path,
    )
    run_dir = tmp_path / "document_orchestration" / run_id
    engagement_rows = json.loads(
        (run_dir / "consultant_engagement_rows.json").read_text(encoding="utf-8")
    )
    assert len(engagement_rows) == 2
    expected_engagement_provenance = {
        (
            "doc:ca:2024:a",
            "2024-06-30",
            "2026-03-03",
            "v1",
        ),
        (
            "doc:ca:2024:b",
            "2024-07-31",
            "2026-03-04",
            "v1",
        ),
    }
    emitted = {
        (
            row["source_document_id"],
            row["effective_date"],
            row["ingestion_date"],
            row["benchmark_version"],
        )
        for row in engagement_rows
    }
    assert emitted == expected_engagement_provenance

    database_url = f"sqlite:///{tmp_path / 'staging.sqlite'}"
    assert import_consultant_engagements_from_run(run_dir, database_url=database_url) == 2
    assert import_consultant_engagements_from_run(run_dir, database_url=database_url) == 0

    connection = connect_database(resolve_database_config(database_url=database_url))
    try:
        stored = connection.execute("""
            SELECT consultant_name, source_document_id, effective_date,
                   ingestion_date, benchmark_version
            FROM staging_consultant_engagements
            ORDER BY source_document_id
            """).fetchall()
    finally:
        connection.close()

    assert stored == [
        ("Mercer", "doc:ca:2024:a", "2024-06-30", "2026-03-03", "v1"),
        ("Mercer", "doc:ca:2024:b", "2024-07-31", "2026-03-04", "v1"),
    ]


def test_document_order_does_not_change_orchestration_outputs() -> None:
    first_doc = _job(
        source_url="https://example.org/ca-a-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:a:2024:v1",
        content=b"doc-a-v1",
    )
    second_doc = _job(
        source_url="https://example.org/ca-b-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:b:2024:v1",
        content=b"doc-b-v1",
    )

    forward_ledger, forward_state, forward_artifacts = run_document_orchestration(
        documents=[first_doc, second_doc],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-forward",
    )
    reverse_ledger, reverse_state, reverse_artifacts = run_document_orchestration(
        documents=[second_doc, first_doc],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-reverse",
    )

    assert forward_ledger.status == "success"
    assert reverse_ledger.status == "success"
    assert forward_state == reverse_state
    assert _artifact_payload(forward_artifacts) == _artifact_payload(reverse_artifacts)

    assert tuple(
        (
            outcome.plan_id,
            outcome.plan_period,
            outcome.source_url,
            outcome.status,
            outcome.promoted_fact_count,
            outcome.review_queue_count,
            outcome.notes,
        )
        for outcome in forward_ledger.document_outcomes
    ) == tuple(
        (
            outcome.plan_id,
            outcome.plan_period,
            outcome.source_url,
            outcome.status,
            outcome.promoted_fact_count,
            outcome.review_queue_count,
            outcome.notes,
        )
        for outcome in reverse_ledger.document_outcomes
    )
    assert tuple(
        (
            metric.stage,
            metric.domain,
            metric.status,
            metric.record_count,
            metric.error_count,
            metric.attempt_count,
            metric.notes,
        )
        for metric in forward_ledger.stage_metrics
    ) == tuple(
        (
            metric.stage,
            metric.domain,
            metric.status,
            metric.record_count,
            metric.error_count,
            metric.attempt_count,
            metric.notes,
        )
        for metric in reverse_ledger.stage_metrics
    )


def test_domain_failure_is_isolated_and_other_domains_still_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )

    def _raise_risk(*_args: object, **_kwargs: object) -> tuple[list[object], list[object]]:
        raise RuntimeError("risk extraction unavailable")

    monkeypatch.setattr(
        document_orchestration_module,
        "extract_risk_exposure_observations",
        _raise_risk,
    )

    ledger, state, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-risk-failure",
    )

    outcome = ledger.document_outcomes[0]
    assert outcome.status == "processed"
    assert "risk_exposure" in outcome.notes
    assert len(_artifact_rows(artifacts, "financial_flow_rows")) == 1
    assert len(_artifact_rows(artifacts, "consultant_engagement_rows")) == 1
    assert any("domain=risk_exposure" in failure.message for failure in ledger.failures)
    assert state.processed_artifact_ids == ()


def test_component_coverage_validation_failure_blocks_promotion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pension_data.coverage.component_completeness import (
        build_component_datasets as base_build_component_datasets,
    )

    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )

    def _drop_required_component(
        *args: object, **kwargs: object
    ) -> dict[str, list[dict[str, object]]]:
        datasets = base_build_component_datasets(*args, **kwargs)
        datasets.pop("metric_observation", None)
        return datasets

    monkeypatch.setattr(
        document_orchestration_module,
        "build_component_datasets",
        _drop_required_component,
    )

    ledger, state, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-coverage-failure",
    )

    assert ledger.status == "failed"
    outcome = ledger.document_outcomes[0]
    assert outcome.status == "failed"
    assert outcome.promoted_fact_count == 0
    assert "schema component coverage report failed" in outcome.notes
    assert _artifact_rows(artifacts, "published_rows") == []
    assert state.processed_artifact_ids == ()
    coverage_report = _artifact_rows(artifacts, "component_coverage_reports")[0][
        "component_coverage_report"
    ]
    assert coverage_report["is_valid"] is False
    assert "metric_observation" in coverage_report["missing_components"]
    assert any(failure.stage == "validation" for failure in ledger.failures)
    assert any(
        "schema component coverage validation failed" in failure.message
        for failure in ledger.failures
    )


def test_revised_document_reprocesses_with_lineage_preserved() -> None:
    first_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    second_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-05T00:00:00Z",
        source_document_id="doc:ca:2024:v2",
        content=b"doc-rev2",
    )

    _first_ledger, first_state, _first_artifacts = run_document_orchestration(
        documents=[first_doc],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="run-1",
    )
    second_ledger, second_state, second_artifacts = run_document_orchestration(
        documents=[second_doc],
        parser=_parser,
        state=first_state,
        run_id="run-2",
    )

    outcome = second_ledger.document_outcomes[0]
    assert second_ledger.status == "success"
    assert outcome.status == "processed"
    assert outcome.supersedes_artifact_id is not None
    assert "reprocessed revised artifact" in outcome.notes
    assert len(second_state.processed_artifact_ids) == 2
    assert len(_artifact_rows(second_artifacts, "published_rows")) > 0
    second_coverage_report = _artifact_rows(second_artifacts, "component_coverage_reports")[0][
        "component_coverage_report"
    ]
    assert second_coverage_report["is_valid"]


def test_small_batch_run_records_actionable_stage_failure_diagnostics() -> None:
    first_doc = _job(
        source_url="https://example.org/ca-good.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:good",
        content=b"good",
    )
    second_doc = _job(
        source_url="https://example.org/ca-bad.pdf",
        fetched_at="2026-03-03T00:00:01Z",
        source_document_id="doc:ca:bad",
        content=b"bad",
    )

    def _flaky_parser(item: SourceDocumentJobItem, artifact: object) -> RawFundedActuarialInput:
        if item.source_url.endswith("ca-bad.pdf"):
            raise RuntimeError("synthetic parser failure for smoke test")
        return _parser(item, artifact)

    ledger, state, artifacts = run_document_orchestration(
        documents=[first_doc, second_doc],
        parser=_flaky_parser,
        state=DocumentOrchestrationState(),
        run_id="run-batch",
        max_retries_per_stage=0,
    )

    statuses = {item.source_url: item.status for item in ledger.document_outcomes}
    assert ledger.status == "failed"
    assert statuses["https://example.org/ca-good.pdf"] == "processed"
    assert statuses["https://example.org/ca-bad.pdf"] == "failed"
    assert any(failure.stage == "parse_extract" for failure in ledger.failures)
    assert any("RuntimeError" in failure.message for failure in ledger.failures)
    assert len(state.processed_artifact_ids) == 1
    assert len(_artifact_rows(artifacts, "published_rows")) > 0
    assert len(_artifact_rows(artifacts, "component_coverage_reports")) == 1


def _parser_with_value(label, value):
    from dataclasses import replace

    def parser(item, artifact):
        raw = _parser(item, artifact)
        return replace(
            raw,
            table_rows=tuple(
                {**row, "value": value} if row["label"] == label else row for row in raw.table_rows
            ),
        )

    return parser


def _assert_negative_metric_blocks_publication(label, value, metric_name, tmp_path):
    import json

    from pension_data.db.models.funded_actuarial import FUNDED_ACTUARIAL_REQUIRED_METRICS

    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    parser = _parser_with_value(label, value)
    extracted, diagnostics = document_orchestration_module.extract_funded_and_actuarial_metrics(
        plan_id=document.plan_id, plan_period=document.plan_period, raw=parser(document, None)
    )
    assert {row.metric_name for row in extracted} == set(FUNDED_ACTUARIAL_REQUIRED_METRICS)
    assert not diagnostics
    assert next(row.normalized_value for row in extracted if row.metric_name == metric_name) < 0

    ledger, state, artifacts = run_document_orchestration(
        documents=[document],
        parser=parser,
        state=DocumentOrchestrationState(),
        run_id="invalid-numeric",
        output_root=tmp_path,
    )
    rows = _artifact_rows(artifacts, "published_rows")
    assert not [row for row in rows if row["metric_name"] in FUNDED_ACTUARIAL_REQUIRED_METRICS]
    assert rows and set(state.published_fact_ids) == {row["fact_id"] for row in rows}
    assert not state.processed_artifact_ids
    assert ledger.status == "failed"
    assert len(ledger.failures) == 1
    failure = ledger.failures[0]
    assert failure.stage == "validation"
    assert "domain=funded_actuarial numeric_out_of_range:" in failure.message
    assert metric_name in failure.message
    assert "publish blocked" in failure.message
    funded_metrics = {
        metric.stage: metric
        for metric in ledger.stage_metrics
        if metric.domain == "funded_actuarial"
    }
    assert funded_metrics["parse_extract"].record_count == len(FUNDED_ACTUARIAL_REQUIRED_METRICS)
    assert funded_metrics["parse_extract"].error_count == 0
    for stage in ("validation", "publish"):
        assert funded_metrics[stage].status == "error"
        assert funded_metrics[stage].error_count == 1
    assert funded_metrics["publish"].record_count == 0
    review = _artifact_rows(artifacts, "review_queue_rows")
    matching = [
        row
        for row in review
        if any(
            finding["code"] == "numeric_out_of_range"
            for finding in row.get("validation_findings", [])
        )
    ]
    assert len(matching) == 1
    assert matching[0]["priority"] == "high"
    assert matching[0]["metric_name"] == metric_name
    assert len({row["queue_id"] for row in review}) == len(review)
    assert all(
        f["runbook_path"].startswith("docs/runbooks/parser-output-validation-failure.md")
        for row in matching
        for f in row["validation_findings"]
    )
    assert _artifact_rows(artifacts, "financial_flow_rows")
    assert _artifact_rows(artifacts, "risk_exposure_rows")
    run_dir = tmp_path / "document_orchestration" / "invalid-numeric"
    assert json.loads((run_dir / "review_queue_rows.json").read_text()) == review
    assert json.loads((run_dir / "published_rows.json").read_text()) == rows
    persisted_state = json.loads((run_dir / "state.json").read_text())
    assert set(persisted_state["published_fact_ids"]) == {row["fact_id"] for row in rows}
    assert persisted_state["processed_artifact_ids"] == []

    corrected_ledger, corrected_state, corrected_artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=state,
        run_id="corrected-numeric",
        output_root=tmp_path,
    )
    corrected_rows = _artifact_rows(corrected_artifacts, "published_rows")
    assert corrected_ledger.status == "success"
    assert not corrected_ledger.failures
    corrected_values = [
        row["normalized_value"] for row in corrected_rows if row["metric_name"] == metric_name
    ]
    assert len(corrected_values) == 1
    assert corrected_values[0] > 0
    assert len(corrected_state.processed_artifact_ids) == 1
    corrected_persisted = json.loads(
        (tmp_path / "document_orchestration" / "corrected-numeric" / "state.json").read_text()
    )
    assert corrected_persisted["processed_artifact_ids"] == sorted(
        corrected_state.processed_artifact_ids
    )


def test_negative_aal_blocks_publication(tmp_path):
    _assert_negative_metric_blocks_publication("AAL", "$-640 million", "aal_usd", tmp_path)


def test_negative_participant_count_blocks_publication(tmp_path):
    _assert_negative_metric_blocks_publication(
        "Participant Count", "-5", "participant_count", tmp_path
    )


def test_negative_ava_blocks_publication(tmp_path):
    _assert_negative_metric_blocks_publication("AVA", "$-501.8 million", "ava_usd", tmp_path)


def test_validator_exception_blocks_only_funded_publication(monkeypatch):
    from pension_data.db.models.funded_actuarial import FUNDED_ACTUARIAL_REQUIRED_METRICS

    def broken_validator(**kwargs):
        raise RuntimeError("synthetic validator exception")

    monkeypatch.setattr(document_orchestration_module, "validate_parser_outputs", broken_validator)
    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    ledger, state, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="validator-exception",
    )
    assert ledger.status == "failed"
    assert any(
        failure.stage == "validation"
        and "validator_exception: RuntimeError: synthetic validator exception" in failure.message
        for failure in ledger.failures
    )
    rows = _artifact_rows(artifacts, "published_rows")
    assert rows and not [
        row for row in rows if row["metric_name"] in FUNDED_ACTUARIAL_REQUIRED_METRICS
    ]
    assert set(state.published_fact_ids) == {row["fact_id"] for row in rows}
    assert not state.processed_artifact_ids
    assert _artifact_rows(artifacts, "financial_flow_rows")
    assert _artifact_rows(artifacts, "risk_exposure_rows")


def test_valid_low_confidence_funded_rows_publish_and_route_to_review(monkeypatch):
    from dataclasses import replace

    original = document_orchestration_module.extract_funded_and_actuarial_metrics

    def low_confidence(**kwargs):
        rows, diagnostics = original(**kwargs)
        return [
            replace(row, confidence=0.60) if row.metric_name == "discount_rate" else row
            for row in rows
        ], diagnostics

    monkeypatch.setattr(
        document_orchestration_module, "extract_funded_and_actuarial_metrics", low_confidence
    )
    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    ledger, _, artifacts = run_document_orchestration(
        documents=[document], parser=_parser, state=DocumentOrchestrationState(), run_id="valid-low"
    )
    assert ledger.status == "success"
    assert any(
        row["metric_name"] == "discount_rate" for row in _artifact_rows(artifacts, "published_rows")
    )
    assert any(
        row["metric_name"] == "discount_rate" and row["priority"] == "high"
        for row in _artifact_rows(artifacts, "review_queue_rows")
    )
    assert not ledger.failures


@pytest.mark.parametrize("rate_rows_last", [False, True])
def test_cash_flow_uses_monetary_rows_independent_of_rate_order(rate_rows_last) -> None:
    document = _job(
        source_url="https://example.org/money.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:money",
        content=b"money",
    )

    def parser(item, artifact):
        raw = _parser(item, artifact)
        if rate_rows_last:
            rates = tuple(row for row in raw.table_rows if "Contribution Rate" in row["label"])
            amounts = tuple(row for row in raw.table_rows if row not in rates)
            raw = replace(raw, table_rows=amounts + rates)
        return raw

    ledger, _, artifacts = run_document_orchestration(
        documents=[document], parser=parser, run_id="money-rows"
    )
    assert ledger.status == "success"
    flow = _artifact_rows(artifacts, "financial_flow_rows")[0]
    assert flow["employer_contributions_usd"] == 18_000_000.0
    assert flow["employee_contributions_usd"] == 9_000_000.0
    assert flow["net_external_cash_flow_usd"] == 21_000_000.0
    assert flow["evidence_refs"] == ["p.55"]
    funded = {row["metric_name"]: row for row in _artifact_rows(artifacts, "published_rows")}
    assert funded["employer_contribution_rate"]["as_reported_value"] == 12.4
    assert funded["employer_contribution_rate"]["normalized_value"] == pytest.approx(0.124)
    assert funded["employee_contribution_rate"]["as_reported_value"] == 7.5
    assert funded["employee_contribution_rate"]["normalized_value"] == pytest.approx(0.075)


@pytest.mark.parametrize(
    ("label", "value"),
    [
        ("Employer Contribution Rate", "12.4%"),
        ("Employer Contribution Rate", "12.4"),
        ("Employer Contributions", "12.4%"),
        ("Employer Contributions", "12.4 percent"),
        ("Employer Contributions (% of payroll)", "12.4"),
        ("Employer Contributions", "124 basis points"),
    ],
)
def test_rate_only_cash_flow_keeps_missing_amount_and_warning(label, value) -> None:
    document = _job(
        source_url="https://example.org/rate.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:rate",
        content=b"rate",
    )

    def parser(item, artifact):
        raw = _parser(item, artifact)
        # Keep all actuarial metrics and other disclosed flows; only the employer
        # dollar amount is absent. Its rate must not fill that monetary slot.
        rows = tuple(
            row for row in raw.table_rows if "employer contribution" not in row["label"].lower()
        )
        return replace(
            raw, table_rows=rows + ({"label": label, "value": value, "evidence_ref": "p.rate"},)
        )

    _, _, artifacts = run_document_orchestration(
        documents=[document], parser=parser, run_id="rate-only"
    )
    flow = _artifact_rows(artifacts, "financial_flow_rows")[0]
    assert flow["employer_contributions_usd"] is None
    assert "p.rate" not in flow["evidence_refs"]
    assert flow["disclosure_level"] == "partial"
    assert any(
        row["metric_name"] == "financial_flow:partial_disclosure"
        for row in _artifact_rows(artifacts, "review_queue_rows")
    )


@pytest.mark.parametrize("invalid_value", ["not disclosed", "12.4%", "12.4 pct"])
def test_invalid_cash_flow_candidate_does_not_hide_later_money_row(invalid_value) -> None:
    raw = RawFundedActuarialInput(
        source_document_id="doc:selection",
        source_url="https://example.org/selection.pdf",
        effective_date="2024-06-30",
        ingestion_date="2026-03-03",
        default_money_unit_scale="million_usd",
        text_blocks=(),
        table_rows=(
            {
                "label": "Employer Contributions",
                "value": invalid_value,
                "evidence_ref": "p.invalid",
            },
            {"label": "Employer Contributions", "value": "$18 million", "evidence_ref": "p.55"},
        ),
    )
    flow = document_orchestration_module._build_financial_flow_input(raw=raw)
    assert flow.employer_contributions == 18.0
    assert flow.evidence_refs == ("p.55",)


@pytest.mark.parametrize(
    ("first_fetch", "second_fetch"),
    [
        ("2026-03-03T00:00:00Z", "2026-03-05T00:00:00Z"),
        ("2026-03-03T01:30:00+02:00", "2026-03-03T00:00:00Z"),
        ("2026-03-03T00:00:00Z", "2026-03-03T00:00:00.1Z"),
    ],
    ids=["different-days", "mixed-offsets", "fractional-seconds"],
)
def test_weekly_review_bind_each_same_batch_pension_revision_to_the_artifact_for_its_bytes(
    tmp_path: Path,
    first_fetch: str,
    second_fetch: str,
) -> None:
    url = "https://example.org/ca-2024.pdf"
    first_doc = _job(
        source_url=url,
        fetched_at=first_fetch,
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    second_doc = _job(
        source_url=url,
        fetched_at=second_fetch,
        source_document_id="doc:ca:2024:v2",
        content=b"doc-rev2",
    )
    seen: dict[str, str] = {}

    def recording_parser(
        item: SourceDocumentJobItem, artifact: RawArtifactRecord
    ) -> RawFundedActuarialInput:
        seen[item.source_document_id] = artifact.checksum_sha256
        return _parser(item, artifact)

    batch = [second_doc, first_doc]
    ledger, state, _ = run_document_orchestration(
        documents=batch,
        parser=recording_parser,
        state=DocumentOrchestrationState(),
        run_id="run-1",
        output_root=tmp_path,
    )

    digests = {
        "doc:ca:2024:v1": hashlib.sha256(b"doc-v1").hexdigest(),
        "doc:ca:2024:v2": hashlib.sha256(b"doc-rev2").hexdigest(),
    }
    run_dir = tmp_path / "document_orchestration" / "run-1"
    persisted_state = json.loads((run_dir / "state.json").read_text(encoding="utf-8"))
    by_digest = {row["checksum_sha256"]: row for row in persisted_state["artifact_records"]}
    first_art = by_digest[digests[first_doc.source_document_id]]
    second_art = by_digest[digests[second_doc.source_document_id]]
    artifact_ids_by_doc = {
        first_doc.source_document_id: first_art["artifact_id"],
        second_doc.source_document_id: second_art["artifact_id"],
    }
    artifact_ids = [artifact_ids_by_doc[doc_id] for doc_id in seen]

    assert ledger.status == "success"
    assert seen == digests
    assert [o.status for o in ledger.document_outcomes] == ["processed", "processed"]
    assert [o.artifact_id for o in ledger.document_outcomes] == artifact_ids
    assert len(persisted_state["artifact_records"]) == 2
    assert first_art["is_active"] is False
    assert first_art["superseded_by_artifact_id"] == second_art["artifact_id"]
    assert second_art["is_active"] is True
    assert second_art["supersedes_artifact_id"] == first_art["artifact_id"]
    assert set(state.processed_artifact_ids) == set(artifact_ids)

    published_path = run_dir / "published_rows.json"
    published = json.loads(published_path.read_text(encoding="utf-8"))
    digest_by_artifact_id = {row["artifact_id"]: digest for digest, row in by_digest.items()}
    assert {
        (row["source_document_id"], digest_by_artifact_id[row["artifact_id"]]) for row in published
    } == set(digests.items())
    assert {
        row["source_document_id"]: row["normalized_value"]
        for row in published
        if row["metric_name"] == "funded_ratio"
    } == {
        first_doc.source_document_id: pytest.approx(0.784),
        second_doc.source_document_id: pytest.approx(0.792),
    }
    assert set(state.published_fact_ids) == {row["fact_id"] for row in published}

    seen.clear()
    retry_ledger, retry_state, retry_artifacts = run_document_orchestration(
        documents=batch,
        parser=recording_parser,
        state=state,
        run_id="run-2",
        output_root=tmp_path,
    )
    assert retry_ledger.status == "success"
    assert [o.status for o in retry_ledger.document_outcomes] == ["skipped", "skipped"]
    assert [o.artifact_id for o in retry_ledger.document_outcomes] == artifact_ids
    assert seen == {}
    assert retry_state == state
    assert _artifact_rows(retry_artifacts, "published_rows") == []
    retry_dir = run_dir.parent / "run-2"
    assert json.loads((retry_dir / "state.json").read_text(encoding="utf-8")) == persisted_state
    assert json.loads((retry_dir / "published_rows.json").read_text(encoding="utf-8")) == []
    assert json.loads(published_path.read_text(encoding="utf-8")) == published


def test_same_batch_retry_recovers_failed_earlier_revision() -> None:
    first_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    second_doc = replace(
        first_doc,
        fetched_at="2026-03-05T00:00:00Z",
        source_document_id="doc:ca:2024:v2",
        content_bytes=b"doc-rev2",
    )
    batch = [first_doc, second_doc]

    def failing_parser(
        item: SourceDocumentJobItem, artifact: RawArtifactRecord
    ) -> RawFundedActuarialInput:
        if item.source_document_id == first_doc.source_document_id:
            raise RuntimeError("earlier revision temporarily unavailable")
        return _parser(item, artifact)

    ledger, state, artifacts = run_document_orchestration(
        documents=batch, parser=failing_parser, max_retries_per_stage=0
    )

    assert ledger.status == "failed"
    first_art, second_art = sorted(state.artifact_records, key=lambda row: row.fetched_at)
    assert [(outcome.artifact_id, outcome.status) for outcome in ledger.document_outcomes] == [
        (first_art.artifact_id, "failed"),
        (second_art.artifact_id, "processed"),
    ]
    assert state.processed_artifact_ids == (second_art.artifact_id,)

    retry_ledger, retry_state, retry_artifacts = run_document_orchestration(
        documents=batch, parser=_parser, state=state
    )

    assert retry_ledger.status == "success"
    assert [
        (outcome.artifact_id, outcome.status) for outcome in retry_ledger.document_outcomes
    ] == [
        (first_art.artifact_id, "processed"),
        (second_art.artifact_id, "skipped"),
    ]
    assert retry_state.artifact_records == state.artifact_records
    assert set(retry_state.processed_artifact_ids) == {
        first_art.artifact_id,
        second_art.artifact_id,
    }
    for doc, artifact, output in (
        (second_doc, second_art, artifacts),
        (first_doc, first_art, retry_artifacts),
    ):
        rows = _artifact_rows(output, "published_rows")
        assert {(row["source_document_id"], row["artifact_id"]) for row in rows} == {
            (doc.source_document_id, artifact.artifact_id)
        }
        assert artifact.checksum_sha256 == hashlib.sha256(doc.content_bytes).hexdigest()
    assert set(state.published_fact_ids) < set(retry_state.published_fact_ids)


def test_late_fetch_in_mixed_batch_records_rejection_and_retry_stays_idempotent() -> None:
    newer_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-05T00:00:00Z",
        source_document_id="doc:ca:2024:v2",
        content=b"doc-rev2",
    )
    _, initial_state, _ = run_document_orchestration(documents=[newer_doc], parser=_parser)

    late_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-02T08:00:00-08:00",
        source_document_id="doc:ca:2024:v1-late",
        content=b"doc-v1",
    )
    other_plan_doc = SourceDocumentJobItem(
        plan_id="NJ-PERS",
        plan_period="FY2024",
        source_url="https://example.org/nj-2024.pdf",
        fetched_at="2026-03-05T12:00:00Z",
        mime_type="application/pdf",
        content_bytes=b"nj-plan-doc",
        source_document_id="doc:nj:2024:v1",
        effective_date="2024-06-30",
        ingestion_date="2026-03-05",
        default_money_unit_scale="million_usd",
    )
    batch = [late_doc, other_plan_doc]
    ledger, state, artifacts = run_document_orchestration(
        documents=batch, parser=_parser, state=initial_state
    )
    late_outcome, other_outcome = ledger.document_outcomes
    assert ledger.status == "failed"
    assert late_outcome.status == "failed"
    assert late_outcome.artifact_id is None
    assert late_outcome.notes == "ingestion rejected document"
    assert other_outcome.status == "processed"
    assert len(state.artifact_records) == 3
    ca_active = [
        row for row in state.artifact_records if row.is_active and row.plan_id == "CA-PERS"
    ]
    assert len(ca_active) == 1
    assert hashlib.sha256(newer_doc.content_bytes).hexdigest() == ca_active[0].checksum_sha256

    retry_ledger, retry_state, retry_artifacts = run_document_orchestration(
        documents=batch, parser=_parser, state=state
    )
    assert retry_state == state
    assert [outcome.status for outcome in retry_ledger.document_outcomes] == ["failed", "skipped"]
    assert _artifact_rows(retry_artifacts, "published_rows") == []


def test_same_batch_retry_preserves_revisions_when_first_file_was_already_seen() -> None:
    first_doc = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-02T00:00:00Z",
        source_document_id="doc:ca:2024:v1",
        content=b"doc-v1",
    )
    _, initial_state, _ = run_document_orchestration(documents=[first_doc], parser=_parser)
    batch = [
        replace(first_doc, fetched_at="2026-03-03T00:00:00Z"),
        replace(
            first_doc,
            fetched_at="2026-03-05T00:00:00Z",
            source_document_id="doc:ca:2024:v2",
            content_bytes=b"doc-rev2",
        ),
    ]
    ledger, state, _ = run_document_orchestration(
        documents=batch, parser=_parser, state=initial_state
    )
    assert [outcome.status for outcome in ledger.document_outcomes] == ["skipped", "processed"]
    assert len(state.artifact_records) == 2

    retry_ledger, retry_state, retry_artifacts = run_document_orchestration(
        documents=batch, parser=_parser, state=state
    )
    assert retry_state == state
    assert [outcome.status for outcome in retry_ledger.document_outcomes] == ["skipped", "skipped"]
    assert [outcome.artifact_id for outcome in retry_ledger.document_outcomes] == [
        outcome.artifact_id for outcome in ledger.document_outcomes
    ]
    assert _artifact_rows(retry_artifacts, "published_rows") == []

    # The same bytes fetched again after v2 represent a new revision.
    reverted = replace(
        first_doc, fetched_at="2026-03-06T00:00:00Z", source_document_id="doc:ca:2024:v3"
    )
    revert_ledger, _, _ = run_document_orchestration(
        documents=[reverted], parser=_parser, state=retry_state
    )
    assert revert_ledger.document_outcomes[0].status == "processed"
    assert (
        revert_ledger.document_outcomes[0].supersedes_artifact_id
        == ledger.document_outcomes[1].artifact_id
    )


def test_rejected_revision_cannot_claim_the_valid_revision_artifact() -> None:
    invalid = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00",  # Ingestion requires a timezone.
        source_document_id="doc:ca:2024:invalid",
        content=b"doc-v1",
    )
    valid = replace(
        invalid,
        fetched_at="2026-03-05T00:00:00Z",
        source_document_id="doc:ca:2024:v2",
        content_bytes=b"doc-rev2",
    )

    ledger, state, artifacts = run_document_orchestration(
        documents=[invalid, valid], parser=_parser
    )

    rejected, processed = ledger.document_outcomes
    assert ledger.status == "failed"
    assert rejected.status == "failed"
    assert rejected.artifact_id is None
    assert processed.status == "processed"
    assert state.processed_artifact_ids == (state.artifact_records[0].artifact_id,)
    published = _artifact_rows(artifacts, "published_rows")
    assert {row["source_document_id"] for row in published} == {valid.source_document_id}


def test_manager_table_rows_coexist_with_prefixed_positions_and_preserve_names() -> None:
    from pension_data.interop.manager_table import ManagerRow

    document = _job(
        source_url="https://example.org/ca-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:mixed-managers",
        content=b"doc-mixed-managers",
    )

    def _parser_with_manager_rows(
        item: SourceDocumentJobItem, artifact: object
    ) -> RawFundedActuarialInput:
        base = _parser(item, artifact)
        return replace(
            base,
            manager_rows=(
                ManagerRow(
                    name="Ardian Early Secondary Fund  VI",
                    asset_class="Other Assets",
                    page=84,
                    fair_value=33_551.0,
                    fair_value_unit="thousand_usd",
                ),
            ),
        )

    ledger, _, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser_with_manager_rows,
        state=DocumentOrchestrationState(),
        run_id="run-mixed-managers",
    )

    assert ledger.status == "success"
    relationships = cast(
        list[dict[str, object]], _artifact_rows(artifacts, "manager_relationship_rows")
    )
    by_name = {str(row["manager_name"]): row for row in relationships}
    assert "Alpha Capital" in by_name
    assert "Ardian Early Secondary Fund  VI" in by_name
    assert by_name["Ardian Early Secondary Fund  VI"]["evidence_refs"] == ["p.85#table"]

    published = cast(list[dict[str, object]], _artifact_rows(artifacts, "published_rows"))
    ardian_holding = next(
        row
        for row in published
        if row.get("metric_family") == "holding"
        and row.get("manager_name") == "Ardian Early Secondary Fund  VI"
    )
    assert ardian_holding["as_reported_value"] == 33_551.0
    assert ardian_holding["as_reported_unit"] == "thousand_usd"
    assert ardian_holding["normalized_value"] == 33_551_000.0
    assert ardian_holding["normalized_unit"] == "usd"
    assert ardian_holding["evidence_refs"] == ["p.85#table"]


def test_manager_table_row_without_unit_skips_silent_normalization() -> None:
    from pension_data.interop.manager_table import ManagerRow

    document = _job(
        source_url="https://example.org/unitless-manager.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:unitless-manager",
        content=b"doc-unitless-manager",
    )

    def _parser_with_unitless_fair_value(
        item: SourceDocumentJobItem, artifact: object
    ) -> RawFundedActuarialInput:
        base = _parser(item, artifact)
        return replace(
            base,
            default_money_unit_scale="usd",
            manager_rows=(
                ManagerRow(
                    name="Mystery Manager",
                    asset_class="Equity",
                    page=0,
                    fair_value=187_958.0,
                    fair_value_unit=None,
                ),
            ),
        )

    ledger, _, artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser_with_unitless_fair_value,
        state=DocumentOrchestrationState(),
        run_id="run-unitless-manager",
    )

    assert ledger.status == "success"
    relationships = cast(
        list[dict[str, object]], _artifact_rows(artifacts, "manager_relationship_rows")
    )
    assert any(row.get("manager_name") == "Mystery Manager" for row in relationships)
    published = cast(list[dict[str, object]], _artifact_rows(artifacts, "published_rows"))
    assert not any(
        row.get("metric_family") == "holding" and row.get("manager_name") == "Mystery Manager"
        for row in published
    )

    warnings = cast(list[dict[str, object]], _artifact_rows(artifacts, "extraction_warning_rows"))
    assert any(
        row.get("code") == "partial_disclosure" and row.get("manager_name") == "Mystery Manager"
        for row in warnings
    )


def test_inconsistent_funded_ratio_routes_metrics_to_high_priority_review_queue(
    tmp_path: Path,
) -> None:
    document = _job(
        source_url="https://example.org/ca-inconsistent-2024.pdf",
        fetched_at="2026-03-03T00:00:00Z",
        source_document_id="doc:ca:2024:inconsistent",
        content=b"doc-inconsistent",
    )

    def _inconsistent_parser(
        item: SourceDocumentJobItem, artifact: object
    ) -> RawFundedActuarialInput:
        base = _parser(item, artifact)
        updated_rows = []
        for row in base.table_rows:
            if row["label"] == "Funded Ratio":
                updated_rows.append({**row, "value": "78%"})
            elif row["label"] == "AAL":
                updated_rows.append({**row, "value": "$640 million"})
            elif row["label"] == "AVA":
                updated_rows.append({**row, "value": "$400 million"})
            else:
                updated_rows.append(row)
        return replace(base, table_rows=tuple(updated_rows))

    ledger, _, artifacts = run_document_orchestration(
        documents=[document],
        parser=_inconsistent_parser,
        state=DocumentOrchestrationState(),
        run_id="inconsistent-funded-ratio",
        output_root=tmp_path,
    )

    assert ledger.status == "success"
    assert not ledger.failures
    published = _artifact_rows(artifacts, "published_rows")
    published_funded = {
        str(row["metric_name"]): row
        for row in published
        if str(row["metric_name"]) in {"aal_usd", "ava_usd", "funded_ratio"}
    }
    assert set(published_funded) == {"aal_usd", "ava_usd", "funded_ratio"}
    assert float(cast(float, published_funded["aal_usd"]["normalized_value"])) == pytest.approx(
        640_000_000.0
    )
    assert float(cast(float, published_funded["ava_usd"]["normalized_value"])) == pytest.approx(
        400_000_000.0
    )
    assert float(
        cast(float, published_funded["funded_ratio"]["normalized_value"])
    ) == pytest.approx(0.78)
    review = _artifact_rows(artifacts, "review_queue_rows")
    funded_review = {
        str(row["metric_name"]): row
        for row in review
        if str(row["metric_name"]) in {"aal_usd", "ava_usd", "funded_ratio"}
    }
    assert set(funded_review) == {"aal_usd", "ava_usd", "funded_ratio"}
    for metric_name in ("aal_usd", "ava_usd", "funded_ratio"):
        queued = funded_review[metric_name]
        assert queued["priority"] == "high"
        findings = cast(list[dict[str, object]], queued.get("validation_findings", []))
        assert any(finding["code"] == "funded_ratio_inconsistent" for finding in findings)
    assert ledger.document_outcomes[0].review_queue_count == len(review)
    validation_stage = next(
        metric
        for metric in ledger.stage_metrics
        if metric.stage == "validation" and metric.domain is None
    )
    assert validation_stage.record_count == len(review)
    run_dir = tmp_path / "document_orchestration" / "inconsistent-funded-ratio"
    assert json.loads((run_dir / "review_queue_rows.json").read_text()) == review

    consistent_ledger, _, consistent_artifacts = run_document_orchestration(
        documents=[document],
        parser=_parser,
        state=DocumentOrchestrationState(),
        run_id="consistent-funded-ratio",
    )
    assert consistent_ledger.status == "success"
    consistent_review = _artifact_rows(consistent_artifacts, "review_queue_rows")
    assert not any(
        str(row["metric_name"]) in {"aal_usd", "ava_usd", "funded_ratio"}
        for row in consistent_review
    )
    assert len(review) == len(consistent_review) + 3


def test_ordinary_funded_review_ids_are_source_document_based_and_stable() -> None:
    """Two sources for one plan period stay distinct, and moved evidence keeps their IDs."""
    source_ids = ("doc:ca:2024:annual-report", "doc:ca:2024:valuation")
    documents = [
        _job(
            source_url=f"https://example.org/{source_id.rsplit(':', 1)[1]}.pdf",
            fetched_at="2026-03-03T00:00:00Z",
            source_document_id=source_id,
            content=source_id.encode(),
        )
        for source_id in source_ids
    ]

    def _review_ids(page: int) -> list[tuple[str, str, str]]:
        def _text_ratio_parser(
            item: SourceDocumentJobItem, artifact: object
        ) -> RawFundedActuarialInput:
            # A text-extracted ratio scores 0.84, which is ordinary medium-priority review.
            base = _parser(item, artifact)
            return replace(
                base,
                text_blocks=("Funded ratio 78.4%",),
                text_block_evidence_refs=(f"p.{page}",),
                table_rows=tuple(row for row in base.table_rows if row["label"] != "Funded Ratio"),
            )

        ledger, _, artifacts = run_document_orchestration(
            documents=documents,
            parser=_text_ratio_parser,
            state=DocumentOrchestrationState(),
            run_id=f"stable-review-ids-p{page}",
        )
        assert ledger.status == "success"
        published_refs = {
            tuple(row["evidence_refs"])
            for row in _artifact_rows(artifacts, "published_rows")
            if row["metric_name"] == "funded_ratio"
        }
        assert published_refs == {(f"p.{page}",)}
        return sorted(
            (str(row["row_id"]), str(row["queue_id"]), str(row["priority"]))
            for row in _artifact_rows(artifacts, "review_queue_rows")
            if row["metric_name"] == "funded_ratio"
        )

    expected = [
        (f"{source_id}:funded_ratio", f"extraction-review:{source_id}:funded_ratio", "medium")
        for source_id in source_ids
    ]
    assert _review_ids(page=12) == expected
    assert _review_ids(page=47) == expected


@pytest.mark.parametrize(
    "ambiguous_refs", [("p.40", "p.47"), ("p.40", "p.40")], ids=["two-pages", "same-page"]
)
@pytest.mark.parametrize(
    "resolved_values", [(), ("78.4%", "79.2%")], ids=["ambiguous-only", "conflicting-values"]
)
def test_one_ambiguity_warning_and_review_row_cover_every_ambiguous_row(
    ambiguous_refs: tuple[str, str], resolved_values: tuple[str, ...]
) -> None:
    """#1262: a review row finds its warning by metric and code, so one warning has all evidence."""
    row_texts = ("Funded ratio 81.0% 77.0%", "Funded ratio (market value) 75.0% 72.0%")
    ambiguity = "value columns match the prior table width but have no year headers"

    def _ambiguous_parser(item: SourceDocumentJobItem, artifact: object) -> RawFundedActuarialInput:
        base = _parser(item, artifact)
        ambiguous_rows = tuple(
            {
                "label": "Funded ratio",
                "value": "",
                "evidence_ref": ref,
                "match_context": text,
                TABLE_ROW_AMBIGUITY_KEY: ambiguity,
            }
            for ref, text in zip(ambiguous_refs, row_texts, strict=True)
        )
        resolved_rows = tuple(
            {"label": "Funded Ratio", "value": value, "evidence_ref": "p.52"}
            for value in resolved_values
        )
        other_rows = tuple(row for row in base.table_rows if row["label"] != "Funded Ratio")
        return replace(base, table_rows=(*ambiguous_rows, *resolved_rows, *other_rows))

    _, _, artifacts = run_document_orchestration(
        documents=[
            _job(
                source_url="https://example.org/ca-ambiguous-2024.pdf",
                fetched_at="2026-03-03T00:00:00Z",
                source_document_id="doc:ca:2024:ambiguous",
                content=b"doc-ambiguous",
            )
        ],
        parser=_ambiguous_parser,
        state=DocumentOrchestrationState(),
        run_id="ambiguous-funded-ratio",
    )

    expected_refs = list(dict.fromkeys((*ambiguous_refs, *("p.52" for _ in resolved_values))))
    warnings = [
        row
        for row in cast(
            list[dict[str, object]], _artifact_rows(artifacts, "extraction_warning_rows")
        )
        if row["code"] == "ambiguous_metric"
    ]
    assert len(warnings) == 1
    assert warnings[0]["metric_name"] == "funded_ratio"
    assert warnings[0]["evidence_refs"] == expected_refs
    for expected_text in (*row_texts, ambiguity):
        assert expected_text in str(warnings[0]["message"])
    if resolved_values:
        assert "0.784, 0.792" in str(warnings[0]["message"])

    review = cast(list[dict[str, object]], _artifact_rows(artifacts, "review_queue_rows"))
    queued = [
        row
        for row in review
        if row["metric_name"] == "funded_actuarial:funded_ratio:ambiguous_metric"
    ]
    assert len(queued) == 1
