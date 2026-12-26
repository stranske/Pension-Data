"""Tests for funded/actuarial extraction, normalization, and diagnostics."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pension_data.extract.actuarial.metrics import (
    PARSER_VERSION,
    RawFundedActuarialInput,
    extract_funded_and_actuarial_metrics,
)
from pension_data.extract.funded.status import extract_funded_status_metrics

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "funded_actuarial_golden.json"
REGRESSION_FIXTURE_PATH = (
    Path(__file__).parent / "fixtures" / "funded_actuarial_637_regressions.json"
)


def _load_fixture(path: Path = FIXTURE_PATH) -> dict[str, Any]:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def _raw(payload: dict[str, Any]) -> RawFundedActuarialInput:
    return RawFundedActuarialInput(
        source_document_id=payload["source_document_id"],
        source_url=payload["source_url"],
        effective_date=payload["effective_date"],
        ingestion_date=payload["ingestion_date"],
        default_money_unit_scale=payload["default_money_unit_scale"],
        text_blocks=tuple(payload["text_blocks"]),
        table_rows=tuple(payload["table_rows"]),
    )


def _text_raw(*text_blocks: str) -> RawFundedActuarialInput:
    return RawFundedActuarialInput(
        source_document_id="doc:x",
        source_url="",
        effective_date="2024-06-30",
        ingestion_date="2025-01-05",
        default_money_unit_scale="usd",
        text_blocks=tuple(text_blocks),
        table_rows=(),
    )


def test_alias_with_no_value_does_not_steal_next_sentence_number() -> None:
    # #637: "Funded ratio not disclosed. AAL was $410.5 million." must NOT produce a
    # funded_ratio fact from the AAL figure in the following sentence.
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("Funded ratio not disclosed. AAL was $410.5 million."),
    )
    names = {item.metric_name for item in facts}
    assert "funded_ratio" not in names
    aal = next((item for item in facts if item.metric_name == "aal_usd"), None)
    assert aal is not None and aal.normalized_value == 410_500_000.0


def test_european_number_format_parses_to_correct_magnitude() -> None:
    # #637: European separators ("1.234,56 million") parse to the right magnitude.
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("AAL was 1.234,56 million."),
    )
    aal = next((item for item in facts if item.metric_name == "aal_usd"), None)
    assert aal is not None and aal.normalized_value == 1_234_560_000.0


def test_637_regression_golden_fixtures_cover_boundary_and_locale_cases() -> None:
    """Keep the #637 edge cases in a reviewed fixture consumed by CI."""
    regressions = _load_fixture(REGRESSION_FIXTURE_PATH)

    for fixture_name in (
        "alias_not_disclosed",
        "alias_not_disclosed_same_sentence",
    ):
        alias_case = regressions[fixture_name]
        facts, diagnostics = extract_funded_and_actuarial_metrics(
            plan_id=alias_case["plan_id"],
            plan_period=alias_case["plan_period"],
            raw=_raw(alias_case["raw"]),
        )
        metrics = {item.metric_name: item.normalized_value for item in facts}
        assert alias_case["missing_metric"] not in metrics
        assert metrics == alias_case["expected_present_metrics"]
        assert any(
            diagnostic.metric_name == alias_case["missing_metric"]
            and diagnostic.code == "missing_metric"
            for diagnostic in diagnostics
        )

    european_case = regressions["european_separators"]
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id=european_case["plan_id"],
        plan_period=european_case["plan_period"],
        raw=_raw(european_case["raw"]),
    )
    metrics = {item.metric_name: item.normalized_value for item in facts}
    assert metrics == european_case["expected"]


def test_table_layout_extracts_all_required_metrics_with_confidence() -> None:
    fixture = _load_fixture()["table_layout_complete"]
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=_raw(fixture["raw"]),
    )

    assert diagnostics == []
    assert len(facts) == 7
    metrics = {item.metric_name: item for item in facts}
    assert metrics["funded_ratio"].normalized_value == 0.784
    assert metrics["aal_usd"].normalized_value == 640_000_000.0
    assert metrics["ava_usd"].normalized_value == 501_800_000.0
    assert metrics["discount_rate"].normalized_value == 0.068
    assert metrics["participant_count"].normalized_value == 325_000.0
    assert all(item.confidence >= 0.9 for item in facts)
    assert all(item.extraction_method == "table_lookup" for item in facts)
    assert all(item.parser_version == PARSER_VERSION for item in facts)
    assert all(item.effective_date == "2024-06-30" for item in facts)
    assert all(item.ingestion_date == "2025-01-05" for item in facts)
    assert all(
        bool(item.evidence_refs) and item.evidence_refs[0].startswith("p.") for item in facts
    )


def test_text_layout_emits_missing_metric_warning_for_participant_count() -> None:
    fixture = _load_fixture()["text_layout_missing_participants"]
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=_raw(fixture["raw"]),
    )
    metric_names = {item.metric_name for item in facts}
    assert "participant_count" not in metric_names
    metrics = {item.metric_name: item for item in facts}
    assert metrics["funded_ratio"].normalized_value == 0.812
    assert metrics["aal_usd"].normalized_value == 410_500_000.0
    assert metrics["ava_usd"].normalized_value == 333_700_000.0
    assert metrics["discount_rate"].normalized_value == 0.0675
    assert metrics["employer_contribution_rate"].normalized_value == 0.111
    assert metrics["employee_contribution_rate"].normalized_value == 0.071
    missing = [item for item in diagnostics if item.code == "missing_metric"]
    assert any(item.metric_name == "participant_count" for item in missing)
    assert all(item.severity == "warning" for item in diagnostics)
    assert all(
        bool(item.evidence_refs) and item.evidence_refs[0].startswith("text:") for item in facts
    )


def test_ambiguous_values_produce_diagnostic_and_choose_table_candidate() -> None:
    fixture = _load_fixture()["ambiguous_metric_layout"]
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=_raw(fixture["raw"]),
    )

    ambiguous = [item for item in diagnostics if item.code == "ambiguous_metric"]
    assert ambiguous
    funded_ambiguous = [item for item in ambiguous if item.metric_name == "funded_ratio"][0]
    assert "0.765" in funded_ambiguous.message
    assert "0.79" in funded_ambiguous.message

    metrics = {item.metric_name: item for item in facts}
    assert metrics["funded_ratio"].normalized_value == 0.765
    assert metrics["funded_ratio"].extraction_method == "table_lookup"


def test_funded_status_wrapper_returns_funded_subset_only() -> None:
    fixture = _load_fixture()["table_layout_complete"]
    facts, diagnostics = extract_funded_status_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=_raw(fixture["raw"]),
    )

    assert {item.metric_name for item in facts} == {"funded_ratio", "aal_usd", "ava_usd"}
    assert diagnostics == []


def test_canadian_dollar_metrics_preserve_cad_unit_and_emit_warning() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw(
            "Amounts in thousands of Canadian dollars. "
            "Actuarial accrued liability was C$900,000."
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.normalized_unit == "cad"
    assert aal.as_reported_unit == "thousand_cad"
    assert aal.normalized_value == 900_000_000.0
    cad_diagnostic = next(
        diagnostic
        for diagnostic in diagnostics
        if diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
    )
    assert cad_diagnostic.severity == "warning"

    eur_facts, eur_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("AAL was €250 million."),
    )
    eur_aal = next(item for item in eur_facts if item.metric_name == "aal_usd")
    assert eur_aal.normalized_unit == "eur"
    assert eur_aal.as_reported_unit == "million_eur"
    assert eur_aal.normalized_value == 250_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in eur_diagnostics
    )

    cad_facts, cad_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("Actuarial accrued liability was CAD 500 million."),
    )
    cad_aal = next(item for item in cad_facts if item.metric_name == "aal_usd")
    assert cad_aal.normalized_unit == "cad"
    assert cad_aal.as_reported_unit == "million_cad"
    assert cad_aal.normalized_value == 500_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in cad_diagnostics
    )

    table_facts, table_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars",),
            table_rows=(
                {
                    "label": "Actuarial Accrued Liability",
                    "2024": "C$900,000",
                    "evidence_ref": "table:1",
                },
            ),
        ),
    )
    table_aal = next(item for item in table_facts if item.metric_name == "aal_usd")
    assert table_aal.normalized_unit == "cad"
    assert table_aal.as_reported_unit == "thousand_cad"
    assert table_aal.normalized_value == 900_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in table_diagnostics
    )

    heading_only_facts, heading_only_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars",),
            table_rows=(
                {
                    "label": "Actuarial Accrued Liability",
                    "2024": "900,000",
                    "evidence_ref": "table:2",
                },
            ),
        ),
    )
    heading_only_aal = next(item for item in heading_only_facts if item.metric_name == "aal_usd")
    assert heading_only_aal.normalized_unit == "cad"
    assert heading_only_aal.as_reported_unit == "thousand_cad"
    assert heading_only_aal.normalized_value == 900_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in heading_only_diagnostics
    )


def test_competing_narrative_currency_blocks_do_not_override_usd_metrics() -> None:
    """Full-page text blocks (e.g. doc-lineage/text fallback) must not flip USD metrics."""
    for narrative in (
        "Foreign currency exposure: Euro",
        "Investments in British pounds sterling",
        "Foreign currency exposure: EUR 50 million",
        "Foreign currency exposure: €50 million",
        "Holdings in £20 million UK gilts",
        "Foreign currency exposure: Canadian dollars",
    ):
        table_facts, table_diagnostics = extract_funded_and_actuarial_metrics(
            plan_id="p",
            plan_period="FY2024",
            raw=RawFundedActuarialInput(
                source_document_id="doc:x",
                source_url="",
                effective_date="2024-06-30",
                ingestion_date="2025-01-05",
                default_money_unit_scale="million_usd",
                text_blocks=("Amounts in thousands", narrative),
                table_rows=(
                    {
                        "label": "Actuarial accrued liability",
                        "value": "$900,000",
                        "evidence_ref": "p.1#table",
                    },
                    {
                        "label": "Actuarial value of assets",
                        "value": "$810,000",
                        "evidence_ref": "p.1#table",
                    },
                ),
            ),
        )
        for metric_name in ("aal_usd", "ava_usd"):
            fact = next(item for item in table_facts if item.metric_name == metric_name)
            assert fact.normalized_unit == "usd", f"{narrative!r} flipped {metric_name}"
            assert fact.as_reported_unit == "thousand_usd"
        assert not any(diag.code == "non_usd_currency" for diag in table_diagnostics)

    text_facts, text_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw(
            "Foreign currency exposure: Euro. Actuarial accrued liability was $900,000 thousand.",
            "Investments in British pounds sterling. Actuarial value of assets was $810,000 thousand.",
        ),
    )
    for metric_name in ("aal_usd", "ava_usd"):
        fact = next(item for item in text_facts if item.metric_name == metric_name)
        assert fact.normalized_unit == "usd"
        assert fact.as_reported_unit == "thousand_usd"
    assert not any(diag.code == "non_usd_currency" for diag in text_diagnostics)

    inline_facts, inline_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw(
            "Actuarial accrued liability was $900,000 thousand, with EUR 50 million exposure.",
            "Actuarial value of assets $810,000 thousand\nForeign currency exposure: Canadian dollars",
        ),
    )
    for metric_name in ("aal_usd", "ava_usd"):
        fact = next(item for item in inline_facts if item.metric_name == metric_name)
        assert fact.normalized_unit == "usd"
        assert fact.as_reported_unit == "thousand_usd"
    assert not any(diag.code == "non_usd_currency" for diag in inline_diagnostics)


def test_extraction_is_deterministic_for_same_input_payload() -> None:
    fixture = _load_fixture()["table_layout_complete"]
    raw = _raw(fixture["raw"])
    first = extract_funded_and_actuarial_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=raw,
    )
    second = extract_funded_and_actuarial_metrics(
        plan_id=fixture["plan_id"],
        plan_period=fixture["plan_period"],
        raw=raw,
    )
    assert first == second


def test_multi_block_cad_heading_with_different_scales() -> None:
    """Multi-block text: CAD thousands heading, C$900,000 AAL, CAD 500 million AVA.

    Ensures no page-wide currency/magnitude bleed across blocks.
    """
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=(
                "Amounts in thousands of Canadian dollars",
                "Actuarial accrued liability was C$900,000.",
                "Actuarial value of assets was CAD 500 million.",
            ),
            table_rows=(),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    ava = next(item for item in facts if item.metric_name == "ava_usd")

    # AAL: C$900,000 with thousands heading -> thousand_cad, 900,000 * 1000 = 900M
    assert aal.as_reported_unit == "thousand_cad"
    assert aal.normalized_unit == "cad"
    assert aal.normalized_value == 900_000_000.0

    # AVA: CAD 500 million -> million_cad, 500M
    assert ava.as_reported_unit == "million_cad"
    assert ava.normalized_unit == "cad"
    assert ava.normalized_value == 500_000_000.0

    # Both should emit non_usd_currency warnings
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "ava_usd"
        for diagnostic in diagnostics
    )

    # Metric-bearing lines using "reported in millions" must not leak into heading context
    reported_facts, reported_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw(
            "Amounts in thousands of Canadian dollars",
            "Actuarial accrued liability was C$900,000.",
            "Actuarial value of assets reported in millions of Canadian dollars: 500.",
        ),
    )
    reported_aal = next(item for item in reported_facts if item.metric_name == "aal_usd")
    reported_ava = next(item for item in reported_facts if item.metric_name == "ava_usd")
    assert reported_aal.as_reported_unit == "thousand_cad"
    assert reported_aal.normalized_unit == "cad"
    assert reported_aal.normalized_value == 900_000_000.0
    assert reported_ava.as_reported_unit == "million_cad"
    assert reported_ava.normalized_unit == "cad"
    assert reported_ava.normalized_value == 500_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in reported_diagnostics
    )


def test_usd_body_with_cad_footnote_no_bleed() -> None:
    """USD body with CAD footnote and US$250 million row.

    Ensures CAD footnote text doesn't bleed into USD metric extraction.
    """
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=(
                "The plan uses USD amounts.",
                "Note: Some values reported in CAD footnotes.",
                "Actuarial value of assets was US$250 million.",
            ),
            table_rows=(),
        ),
    )
    ava = next(item for item in facts if item.metric_name == "ava_usd")

    # AVA should be USD/million from the value's own US$250 million
    assert ava.as_reported_unit == "million_usd"
    assert ava.normalized_unit == "usd"
    assert ava.normalized_value == 250_000_000.0

    # No non_usd_currency warning
    assert not any(diag.code == "non_usd_currency" for diag in diagnostics)

    row_facts, row_diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=(
                "The plan uses USD amounts.",
                "Note: Some values reported in CAD footnotes.",
            ),
            table_rows=(
                {
                    "label": "Actuarial Accrued Liability",
                    "2024": "US$250 million",
                    "evidence_ref": "table:1",
                },
            ),
        ),
    )
    row_aal = next(item for item in row_facts if item.metric_name == "aal_usd")
    assert row_aal.as_reported_unit == "million_usd"
    assert row_aal.normalized_unit == "usd"
    assert row_aal.normalized_value == 250_000_000.0
    assert not any(diag.code == "non_usd_currency" for diag in row_diagnostics)
