"""Integration tests for funded/investment extraction persistence adapters."""

from __future__ import annotations

import json
from dataclasses import fields, replace
from pathlib import Path
from typing import Any, cast

import pytest

from pension_data.extract.actuarial.metrics import (
    RawFundedActuarialInput,
    extract_funded_and_actuarial_metrics,
)
from pension_data.extract.funded.financial_flows import (
    RawFinancialFlowInput,
    extract_plan_financial_flow,
)
from pension_data.extract.governance.consultants import (
    ConsultantMention,
    extract_consultant_records,
)
from pension_data.extract.investment.allocation_fees import (
    AllocationDisclosureInput,
    FeeDisclosureInput,
    extract_asset_allocations,
    extract_fee_observations,
)
from pension_data.extract.investment.manager_positions import (
    ManagerFundDisclosureInput,
    build_manager_fund_positions,
)
from pension_data.extract.investment.risk_disclosures import (
    DerivativesDisclosureInput,
    extract_risk_exposure_observations,
)
from pension_data.extract.persistence import (
    NON_DISCLOSED_MANAGER_NAME,
    SCHEMA_COMPONENT_TABLES,
    PositionPersistenceContext,
    WarningPersistenceContext,
    build_extraction_persistence_artifacts,
    build_schema_component_datasets,
    extraction_persistence_contract,
    persist_extraction_warnings,
    persist_funded_actuarial_metrics,
    write_extraction_persistence_artifacts,
)

FUNDED_FIXTURE_PATH = Path(__file__).parent / "funded" / "fixtures" / "funded_actuarial_golden.json"
INVESTMENT_FIXTURE_PATH = (
    Path(__file__).parent / "investment" / "fixtures" / "allocation_fee_golden.json"
)


def _load_json(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as handle:
        return cast(dict[str, Any], json.load(handle))


def _raw_funded(payload: dict[str, Any]) -> RawFundedActuarialInput:
    return RawFundedActuarialInput(
        source_document_id=payload["source_document_id"],
        source_url=payload["source_url"],
        effective_date=payload["effective_date"],
        ingestion_date=payload["ingestion_date"],
        default_money_unit_scale=payload["default_money_unit_scale"],
        text_blocks=tuple(payload["text_blocks"]),
        table_rows=tuple(payload["table_rows"]),
    )


def _raw_flow(*, employer_contributions: float | None) -> RawFinancialFlowInput:
    return RawFinancialFlowInput(
        source_document_id="doc:1",
        source_url="https://example.gov/a.pdf",
        effective_period="2024-06-30",
        reported_at="2026-01-01",
        unit_scale="million_usd",
        outflows_reported_as_negative=False,
        beginning_aum=None,
        ending_aum=None,
        employer_contributions=employer_contributions,
        employee_contributions=None,
        benefit_payments=None,
        refunds=None,
        evidence_refs=("p.3",) if employer_contributions is not None else (),
    )


def _consultant_mention(name: str) -> ConsultantMention:
    return ConsultantMention(
        consultant_name=name,
        role_description=None,
        confidence=0.86,
        evidence_refs=(),
        source_url="https://example.gov/a.pdf",
    )


def test_persistence_contract_defines_target_tables_and_columns() -> None:
    contract = extraction_persistence_contract()

    assert set(contract) == {
        "staging_core_metrics",
        "staging_manager_fund_vehicle_relationships",
        "extraction_warnings",
        "schema_component_datasets",
    }
    assert "effective_date" in contract["staging_core_metrics"]
    assert "ingestion_date" in contract["staging_core_metrics"]
    assert "source_document_id" in contract["staging_core_metrics"]
    assert "evidence_refs" in contract["staging_core_metrics"]
    assert "relationship_completeness" in contract["staging_manager_fund_vehicle_relationships"]
    assert "known_not_invested" in contract["staging_manager_fund_vehicle_relationships"]
    assert "code" in contract["extraction_warnings"]
    assert "message" in contract["extraction_warnings"]
    assert "component_name" in contract["schema_component_datasets"]
    assert "status" in contract["schema_component_datasets"]


def test_extraction_to_persistence_pipeline_writes_core_rows_relationships_and_warnings(
    tmp_path: Path,
) -> None:
    funded_fixture = _load_json(FUNDED_FIXTURE_PATH)["text_layout_missing_participants"]
    funded_rows, funded_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        raw=_raw_funded(funded_fixture["raw"]),
    )

    investment_fixture = _load_json(INVESTMENT_FIXTURE_PATH)
    allocation_payload = investment_fixture["allocation_table_and_amount_mix"]
    fee_payload = investment_fixture["fee_schedule_partial_and_ambiguous"]
    allocation_rows = extract_asset_allocations(
        plan_id=allocation_payload["plan_id"],
        plan_period=allocation_payload["plan_period"],
        effective_date=allocation_payload["effective_date"],
        ingestion_date=allocation_payload["ingestion_date"],
        source_document_id=allocation_payload["source_document_id"],
        rows=[
            AllocationDisclosureInput(
                category_label=row["category_label"],
                percent_value=row["percent_value"],
                amount_value=row["amount_value"],
                amount_unit=row["amount_unit"],
                evidence_refs=tuple(row["evidence_refs"]),
            )
            for row in allocation_payload["allocation_rows"]
        ],
    )
    fee_rows, investment_warnings = extract_fee_observations(
        plan_id=fee_payload["plan_id"],
        plan_period=fee_payload["plan_period"],
        effective_date=fee_payload["effective_date"],
        ingestion_date=fee_payload["ingestion_date"],
        source_document_id=fee_payload["source_document_id"],
        rows=[
            FeeDisclosureInput(
                manager_name=row["manager_name"],
                fee_type=row["fee_type"],
                rate_value=row["rate_value"],
                amount_value=row["amount_value"],
                amount_unit=row["amount_unit"],
                explicit_not_disclosed=row["explicit_not_disclosed"],
                evidence_refs=tuple(row["evidence_refs"]),
            )
            for row in fee_payload["fee_rows"]
        ],
    )

    manager_positions, manager_warnings = build_manager_fund_positions(
        [
            ManagerFundDisclosureInput(
                plan_id="CA-PERS",
                plan_period="FY2025",
                manager_name="Alpha Capital",
                fund_name="Fund I",
                commitment=110.0,
                unfunded=22.0,
                market_value=95.0,
                confidence=0.94,
                evidence_refs=("p55",),
            ),
            ManagerFundDisclosureInput(
                plan_id="CA-PERS",
                plan_period="FY2025",
                manager_name=None,
                fund_name=None,
                commitment=None,
                unfunded=None,
                market_value=None,
                explicit_not_disclosed=True,
                confidence=0.82,
                evidence_refs=("p60",),
            ),
        ]
    )

    artifacts = build_extraction_persistence_artifacts(
        funded_actuarial_rows=funded_rows,
        funded_actuarial_diagnostics=funded_diagnostics,
        funded_warning_context=WarningPersistenceContext(
            plan_id=funded_fixture["plan_id"],
            plan_period=funded_fixture["plan_period"],
            effective_date=funded_fixture["raw"]["effective_date"],
            ingestion_date=funded_fixture["raw"]["ingestion_date"],
            source_document_id=funded_fixture["raw"]["source_document_id"],
            source_url=funded_fixture["raw"]["source_url"],
        ),
        allocation_rows=allocation_rows,
        fee_rows=fee_rows,
        investment_warnings=investment_warnings,
        manager_position_rows=manager_positions,
        manager_position_warnings=manager_warnings,
        manager_position_context=PositionPersistenceContext(
            effective_date="2025-06-30",
            ingestion_date="2026-01-15",
            source_document_id="doc:ca:2025:manager_positions",
            source_url="https://example.gov/ca-2025-manager-disclosures.pdf",
            benchmark_version="v1",
        ),
        benchmark_version="v1",
    )

    core_rows = artifacts["staging_core_metrics_rows"]
    assert isinstance(core_rows, list)
    assert any(
        row["metric_family"] == "funded"
        and row["metric_name"] == "funded_ratio"
        and row["effective_date"] == "2024-08-31"
        and row["ingestion_date"] == "2025-01-20"
        and row["source_document_id"] == "doc:tx:2024:funded"
        for row in core_rows
    )
    assert any(
        row["metric_family"] == "allocation"
        and row["metric_name"] == "public_equity_weight"
        and row["as_reported_value"] == 42.5
        and row["normalized_value"] == 0.425
        for row in core_rows
    )
    assert any(
        row["metric_family"] == "fee"
        and row["metric_name"] == "management_fee_rate"
        and row["manager_name"] == "Alpha Capital"
        and row["normalized_value"] == 0.015
        for row in core_rows
    )
    assert any(
        row["metric_family"] == "holding"
        and row["metric_name"] == "market_value"
        and row["manager_name"] == "Alpha Capital"
        and row["fund_name"] == "Fund I"
        for row in core_rows
    )

    relationship_rows = artifacts["staging_manager_fund_vehicle_relationship_rows"]
    assert isinstance(relationship_rows, list)
    assert any(
        row["manager_name"] == NON_DISCLOSED_MANAGER_NAME
        and row["relationship_completeness"] == "not_disclosed"
        for row in relationship_rows
    )

    warning_rows = artifacts["extraction_warning_rows"]
    assert isinstance(warning_rows, list)
    warning_codes = {row["code"] for row in warning_rows}
    assert "missing_metric" in warning_codes
    assert "non_disclosure" in warning_codes

    component_datasets = artifacts["schema_component_datasets"]
    assert isinstance(component_datasets, dict)
    assert set(component_datasets) == set(SCHEMA_COMPONENT_TABLES)
    assert component_datasets["metric_observation"][0]["status"] == "present"
    assert component_datasets["plan_financial_flow"][0]["status"] == "not_extracted"
    assert component_datasets["benchmark_definition"][0]["status"] in {
        "partial",
        "not_disclosed",
    }

    output_paths = write_extraction_persistence_artifacts(artifacts, output_root=tmp_path)
    saved_core_rows = json.loads(Path(output_paths["staging_core_metrics_json"]).read_text())
    saved_relationship_rows = json.loads(
        Path(output_paths["staging_manager_fund_vehicle_relationships_json"]).read_text()
    )
    saved_warning_rows = json.loads(Path(output_paths["extraction_warnings_json"]).read_text())
    component_manifest = json.loads(
        Path(output_paths["schema_component_datasets_manifest_json"]).read_text()
    )
    assert saved_core_rows == core_rows
    assert saved_relationship_rows == relationship_rows
    assert saved_warning_rows == warning_rows
    assert set(component_manifest) == set(SCHEMA_COMPONENT_TABLES)
    manifest_root = Path(output_paths["schema_component_datasets_manifest_json"]).parent
    for component_name, component_path in component_manifest.items():
        component_rows = json.loads((manifest_root / component_path).read_text())
        assert isinstance(component_rows, list)
        assert component_rows[0]["component_name"] == component_name


def test_schema_component_datasets_fallback_to_metric_dates_without_warning_context() -> None:
    datasets = build_schema_component_datasets(
        persisted_core_metrics=[
            {
                "plan_id": "CA-PERS",
                "plan_period": "FY2025",
                "effective_date": "2025-06-30",
                "ingestion_date": "2026-01-15",
                "source_document_id": "doc:ca:2025",
                "metric_family": "funded",
                "benchmark_version": "v1",
                "evidence_refs": ["p40"],
            }
        ],
        relationship_rows=[],
        warning_rows=[],
        funded_warning_context=None,
    )

    metric_row = datasets["metric_observation"][0]
    assert metric_row["plan_id"] == "CA-PERS"
    assert metric_row["plan_period"] == "FY2025"
    assert metric_row["effective_date"] == "2025-06-30"
    assert metric_row["ingestion_date"] == "2026-01-15"
    assert metric_row["source_document_id"] == "doc:ca:2025"


@pytest.mark.parametrize("serialized", [False, True])
def test_component_datasets_count_only_disclosed_domain_rows(serialized: bool) -> None:
    flow, _ = extract_plan_financial_flow(
        plan_id="P", plan_period="FY2024", raw=_raw_flow(employer_contributions=100.0)
    )
    empty_flow, _ = extract_plan_financial_flow(
        plan_id="P", plan_period="FY2024", raw=_raw_flow(employer_contributions=None)
    )
    # Only derivatives are disclosed, so the extractor adds a securities-lending placeholder.
    risk_rows, _ = extract_risk_exposure_observations(
        plan_id="P",
        plan_period="FY2024",
        derivatives_disclosures=[
            DerivativesDisclosureInput(
                usage_type="futures",
                policy_limit_value=5.0,
                realized_exposure_value=None,
                value_unit="million_usd",
                as_reported_text="$5 million",
                source_kind="table",
                confidence=0.8,
                evidence_refs=("p.7",),
                source_url="https://example.gov/a.pdf",
            )
        ],
        securities_lending_disclosures=[],
    )
    assert len(risk_rows) == 2
    # A named consultant without recommendations yields a recommendation placeholder.
    consultants = extract_consultant_records(
        plan_id="P",
        plan_period="FY2024",
        consultant_mentions=[_consultant_mention("Callan")],
        recommendation_mentions=[],
        attribution_mentions=[],
    )

    def rows(values: object) -> list[Any]:
        assert isinstance(values, list)
        if not serialized:
            return values
        return [
            {
                field.name: (
                    list(getattr(row, field.name))
                    if field.name == "evidence_refs"
                    else getattr(row, field.name)
                )
                for field in fields(row)
            }
            for row in values
        ]

    datasets = build_schema_component_datasets(
        persisted_core_metrics=[],
        relationship_rows=[],
        warning_rows=[],
        plan_financial_flow_rows=rows([flow, empty_flow]),
        risk_exposure_rows=rows(risk_rows),
        consultant_entities=rows(consultants["consultant_entities"]),
        consultant_engagements=rows(consultants["plan_consultant_engagements"]),
        consultant_recommendations=rows(consultants["consultant_recommendations"]),
        consultant_attributions=rows(consultants["consultant_attribution_observations"]),
    )

    observed = {
        name: (rows_[0]["status"], rows_[0]["row_count"]) for name, rows_ in datasets.items()
    }
    assert observed["plan_financial_flow"] == ("present", 1)
    assert observed["risk_exposure_observation"] == ("present", 1)
    assert observed["consultant_entity"] == ("present", 1)
    assert observed["plan_consultant_engagement"] == ("present", 1)
    assert observed["consultant_recommendation"] == ("not_extracted", 0)
    assert observed["consultant_attribution_observation"] == ("not_extracted", 0)
    assert datasets["plan_financial_flow"][0]["evidence_refs"] == ["p.3"]
    assert datasets["risk_exposure_observation"][0]["evidence_refs"] == ["p.7"]


def test_component_datasets_report_document_non_disclosure_markers() -> None:
    consultants = extract_consultant_records(
        plan_id="P",
        plan_period="FY2024",
        consultant_mentions=[_consultant_mention("Not disclosed")],
        recommendation_mentions=[],
        attribution_mentions=[],
    )
    datasets = build_schema_component_datasets(
        persisted_core_metrics=[],
        relationship_rows=[
            {
                "manager_name": NON_DISCLOSED_MANAGER_NAME,
                "fund_name": None,
                "relationship_completeness": "not_disclosed",
                "known_not_invested": 0,
            }
        ],
        warning_rows=[{"warning_domain": "investment_fee", "code": "non_disclosure"}],
        consultant_entities=consultants["consultant_entities"],  # type: ignore[arg-type]
        consultant_engagements=consultants["plan_consultant_engagements"],  # type: ignore[arg-type]
        consultant_recommendations=consultants["consultant_recommendations"],  # type: ignore[arg-type]
    )

    marked = {name for name, rows in datasets.items() if rows[0]["status"] == "not_disclosed"}
    assert marked == {
        "consultant_entity",
        "plan_consultant_engagement",
        "fee_observation",
        "investment_exposure",
        "manager_entity",
        "fund_vehicle_entity",
        "plan_manager_fund_position",
    }
    assert all(datasets[name][0]["row_count"] == 0 for name in marked)
    assert datasets["consultant_recommendation"][0]["status"] == "not_extracted"


@pytest.mark.parametrize(
    ("name", "expected"), [(None, "not_extracted"), ("Not disclosed", "not_disclosed")]
)
def test_cited_consultant_engagement_needs_a_marker_for_non_disclosure(
    name: str | None, expected: str
) -> None:
    consultants = extract_consultant_records(
        plan_id="P",
        plan_period="FY2024",
        consultant_mentions=[
            ConsultantMention(
                consultant_name=name,
                role_description="General investment consultant",
                confidence=0.86,
                evidence_refs=("p.9",),
                source_url="https://example.gov/a.pdf",
            )
        ],
        recommendation_mentions=[],
        attribution_mentions=[],
    )
    engagements = cast(list[Any], consultants["plan_consultant_engagements"])
    assert [row.evidence_refs for row in engagements] == [("p.9",)]

    datasets = build_schema_component_datasets(
        persisted_core_metrics=[],
        relationship_rows=[],
        warning_rows=[],
        consultant_engagements=engagements,
    )
    row = datasets["plan_consultant_engagement"][0]
    assert (row["status"], row["row_count"]) == (expected, 0)


def test_evidence_reference_counts_refs_supplied_only_by_disclosed_domain_rows() -> None:
    datasets = build_schema_component_datasets(
        persisted_core_metrics=[],
        relationship_rows=[],
        warning_rows=[{"evidence_refs": ["p.40"]}],
        risk_exposure_rows=[
            {"observation_kind": "policy_limit", "value_usd": 5e6, "evidence_refs": ["p.7"]},
            {"observation_kind": "not_disclosed", "value_usd": None, "evidence_refs": ["p.99"]},
        ],
        consultant_attributions=[
            {"observed_outcome": "Adopted", "evidence_refs": ["p.7", "p.8", "p.40"]}
        ],
    )

    row = datasets["evidence_reference"][0]
    assert (row["status"], row["row_count"]) == ("present", 3)
    assert row["evidence_refs"] == ["p.40", "p.7", "p.8"]


def test_component_datasets_count_positions_from_serialized_relationship_rows() -> None:
    datasets = build_schema_component_datasets(
        persisted_core_metrics=[],
        relationship_rows=[
            {
                "manager_name": "Alpha Capital",
                "fund_name": "Fund I",
                "relationship_completeness": "partial",
                "known_not_invested": 0,
            },
            {
                "manager_name": "Beta Partners",
                "fund_name": None,
                "relationship_completeness": "not_disclosed",
                "known_not_invested": 1,
            },
            {
                "manager_name": NON_DISCLOSED_MANAGER_NAME,
                "fund_name": None,
                "relationship_completeness": "not_disclosed",
                "known_not_invested": 0,
            },
        ],
        warning_rows=[],
    )

    assert datasets["plan_manager_fund_position"][0]["row_count"] == 2
    assert datasets["manager_entity"][0]["row_count"] == 2
    assert datasets["fund_vehicle_entity"][0]["row_count"] == 1


def test_persistence_artifacts_are_deterministic_for_input_order() -> None:
    funded_fixture = _load_json(FUNDED_FIXTURE_PATH)["table_layout_complete"]
    funded_rows, funded_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        raw=_raw_funded(funded_fixture["raw"]),
    )
    investment_fixture = _load_json(INVESTMENT_FIXTURE_PATH)
    allocation_payload = investment_fixture["allocation_table_and_amount_mix"]
    fee_payload = investment_fixture["fee_schedule_partial_and_ambiguous"]

    allocation_inputs = [
        AllocationDisclosureInput(
            category_label=row["category_label"],
            percent_value=row["percent_value"],
            amount_value=row["amount_value"],
            amount_unit=row["amount_unit"],
            evidence_refs=tuple(row["evidence_refs"]),
        )
        for row in allocation_payload["allocation_rows"]
    ]
    fee_inputs = [
        FeeDisclosureInput(
            manager_name=row["manager_name"],
            fee_type=row["fee_type"],
            rate_value=row["rate_value"],
            amount_value=row["amount_value"],
            amount_unit=row["amount_unit"],
            explicit_not_disclosed=row["explicit_not_disclosed"],
            evidence_refs=tuple(row["evidence_refs"]),
        )
        for row in fee_payload["fee_rows"]
    ]
    allocation_rows = extract_asset_allocations(
        plan_id=allocation_payload["plan_id"],
        plan_period=allocation_payload["plan_period"],
        effective_date=allocation_payload["effective_date"],
        ingestion_date=allocation_payload["ingestion_date"],
        source_document_id=allocation_payload["source_document_id"],
        rows=allocation_inputs,
    )
    fee_rows, investment_warnings = extract_fee_observations(
        plan_id=fee_payload["plan_id"],
        plan_period=fee_payload["plan_period"],
        effective_date=fee_payload["effective_date"],
        ingestion_date=fee_payload["ingestion_date"],
        source_document_id=fee_payload["source_document_id"],
        rows=fee_inputs,
    )
    manager_positions, manager_warnings = build_manager_fund_positions(
        [
            ManagerFundDisclosureInput(
                plan_id="CA-PERS",
                plan_period="FY2025",
                manager_name="Alpha Capital",
                fund_name="Fund I",
                commitment=110.0,
                unfunded=22.0,
                market_value=95.0,
                confidence=0.94,
                evidence_refs=("p55",),
            ),
            ManagerFundDisclosureInput(
                plan_id="CA-PERS",
                plan_period="FY2025",
                manager_name=None,
                fund_name=None,
                commitment=None,
                unfunded=None,
                market_value=None,
                explicit_not_disclosed=True,
                confidence=0.82,
                evidence_refs=("p60",),
            ),
        ]
    )
    context = PositionPersistenceContext(
        effective_date="2025-06-30",
        ingestion_date="2026-01-15",
        source_document_id="doc:ca:2025:manager_positions",
        source_url="https://example.gov/ca-2025-manager-disclosures.pdf",
        benchmark_version="v1",
    )
    funded_warning_context = WarningPersistenceContext(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        effective_date=funded_fixture["raw"]["effective_date"],
        ingestion_date=funded_fixture["raw"]["ingestion_date"],
        source_document_id=funded_fixture["raw"]["source_document_id"],
        source_url=funded_fixture["raw"]["source_url"],
    )

    first = build_extraction_persistence_artifacts(
        funded_actuarial_rows=funded_rows,
        funded_actuarial_diagnostics=funded_diagnostics,
        funded_warning_context=funded_warning_context,
        allocation_rows=allocation_rows,
        fee_rows=fee_rows,
        investment_warnings=investment_warnings,
        manager_position_rows=manager_positions,
        manager_position_warnings=manager_warnings,
        manager_position_context=context,
        benchmark_version="v1",
    )
    second = build_extraction_persistence_artifacts(
        funded_actuarial_rows=list(reversed(funded_rows)),
        funded_actuarial_diagnostics=list(reversed(funded_diagnostics)),
        funded_warning_context=funded_warning_context,
        allocation_rows=list(reversed(allocation_rows)),
        fee_rows=list(reversed(fee_rows)),
        investment_warnings=list(reversed(investment_warnings)),
        manager_position_rows=list(reversed(manager_positions)),
        manager_position_warnings=list(reversed(manager_warnings)),
        manager_position_context=context,
        benchmark_version="v1",
    )

    assert first == second


def test_persisted_fact_ids_use_normalized_evidence_refs() -> None:
    funded_fixture = _load_json(FUNDED_FIXTURE_PATH)["table_layout_complete"]
    funded_rows, _ = extract_funded_and_actuarial_metrics(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        raw=_raw_funded(funded_fixture["raw"]),
    )
    row = funded_rows[0]

    id_from_whitespace_dupes = persist_funded_actuarial_metrics(
        [replace(row, evidence_refs=(" p14 ", "p14"))],
        benchmark_version="v1",
    )[0]
    id_from_canonical_refs = persist_funded_actuarial_metrics(
        [replace(row, evidence_refs=("p14",))],
        benchmark_version="v1",
    )[0]

    assert id_from_whitespace_dupes["fact_id"] == id_from_canonical_refs["fact_id"]
    assert id_from_whitespace_dupes["evidence_refs"] == ["p14"]


@pytest.mark.parametrize("value", (float("nan"), float("inf"), float("-inf")))
def test_persistence_drops_non_finite_metric_values_and_confidence(value: float) -> None:
    funded_fixture = _load_json(FUNDED_FIXTURE_PATH)["table_layout_complete"]
    funded_rows, _ = extract_funded_and_actuarial_metrics(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        raw=_raw_funded(funded_fixture["raw"]),
    )

    persisted = persist_funded_actuarial_metrics(
        [replace(funded_rows[0], normalized_value=value, confidence=value)],
        benchmark_version="v1",
    )[0]

    assert persisted["normalized_value"] is None
    assert persisted["confidence"] is None


def test_funded_diagnostics_require_warning_context() -> None:
    funded_fixture = _load_json(FUNDED_FIXTURE_PATH)["text_layout_missing_participants"]
    _, funded_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=funded_fixture["plan_id"],
        plan_period=funded_fixture["plan_period"],
        raw=_raw_funded(funded_fixture["raw"]),
    )

    with pytest.raises(ValueError, match="funded_context is required"):
        build_extraction_persistence_artifacts(
            funded_actuarial_diagnostics=funded_diagnostics,
        )


def test_non_usd_currency_diagnostic_persists_to_extraction_warnings() -> None:
    raw = RawFundedActuarialInput(
        source_document_id="doc:ont",
        source_url="",
        effective_date="2024-06-30",
        ingestion_date="2026-12-24",
        default_money_unit_scale="thousand_usd",
        text_blocks=(
            "Amounts in thousands of Canadian dollars. "
            "Actuarial accrued liability was C$900,000.",
        ),
        table_rows=(),
    )
    _, funded_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="ONT",
        plan_period="FY2024",
        raw=raw,
    )
    warning_context = WarningPersistenceContext(
        plan_id="ONT",
        plan_period="FY2024",
        effective_date="2024-06-30",
        ingestion_date="2026-12-24",
        source_document_id="doc:ont",
        source_url="",
    )
    warning_rows = persist_extraction_warnings(
        funded_diagnostics=funded_diagnostics,
        funded_context=warning_context,
    )
    non_usd = [row for row in warning_rows if row["code"] == "non_usd_currency"]
    assert len(non_usd) >= 1
    assert non_usd[0]["metric_name"] == "aal_usd"
    assert non_usd[0]["warning_domain"] == "funded_actuarial"
    assert "CAD" in str(non_usd[0]["message"]).upper()


def test_investment_warnings_use_null_when_temporal_provenance_is_unknown() -> None:
    investment_fixture = _load_json(INVESTMENT_FIXTURE_PATH)
    fee_payload = investment_fixture["fee_schedule_partial_and_ambiguous"]
    _, investment_warnings = extract_fee_observations(
        plan_id=fee_payload["plan_id"],
        plan_period=fee_payload["plan_period"],
        effective_date=fee_payload["effective_date"],
        ingestion_date=fee_payload["ingestion_date"],
        source_document_id=fee_payload["source_document_id"],
        rows=[
            FeeDisclosureInput(
                manager_name=row["manager_name"],
                fee_type=row["fee_type"],
                rate_value=row["rate_value"],
                amount_value=row["amount_value"],
                amount_unit=row["amount_unit"],
                explicit_not_disclosed=row["explicit_not_disclosed"],
                evidence_refs=tuple(row["evidence_refs"]),
            )
            for row in fee_payload["fee_rows"]
        ],
    )

    warning_rows = persist_extraction_warnings(investment_warnings=investment_warnings)
    for row in warning_rows:
        assert row["effective_date"] is None
        assert row["ingestion_date"] is None
        assert row["source_document_id"] is None
        assert row["source_url"] is None
