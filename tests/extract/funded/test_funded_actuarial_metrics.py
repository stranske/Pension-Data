"""Tests for funded/actuarial extraction, normalization, and diagnostics."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from pension_data.extract.actuarial.metrics import (
    PARSER_VERSION,
    RawFundedActuarialInput,
    _document_heading_money_scale,
    _iter_document_heading_segments,
    extract_funded_and_actuarial_metrics,
)
from pension_data.extract.funded.status import extract_funded_status_metrics
from pension_data.parser.pdf_pipeline import PDFParserInput, parse_pdf_to_funded_input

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


def _metric_pdf(*heading_and_rows: bytes) -> bytes:
    rows = (
        b"Funded ratio 83.4%\n",
        b"Discount rate 6.8%\n",
        b"Employer contribution rate 10.9%\n",
        b"Employee contribution rate 7.0%\n",
        b"Participant count 132000\n",
    )
    return b"%PDF-1.4\n%%Page: 1 1\n" + b"".join(heading_and_rows) + b"".join(rows)


def _extract_from_pdf(pdf_bytes: bytes) -> tuple[dict[str, Any], list[Any]]:
    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:units",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="million_usd",
            pdf_bytes=pdf_bytes,
            parser_backend="legacy",
        )
    )
    assert parser_result.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    return {item.metric_name: item for item in facts}, diagnostics


def _unit_assumed(diagnostics: list[Any]) -> set[str]:
    return {item.metric_name for item in diagnostics if item.code == "money_unit_assumed"}


def test_page_heading_money_unit_overrides_default_scale() -> None:
    # #1150: a page headed "(in thousands)" scales its unitless rows by 1,000, not by the
    # document default (million_usd), which would overstate AAL a thousandfold.
    metrics, diagnostics = _extract_from_pdf(
        _metric_pdf(b"Schedule of Funding Progress\n(in thousands)\n", b"AAL $612,345\n")
    )
    assert metrics["aal_usd"].as_reported_value == 612_345.0
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert "aal_usd" not in _unit_assumed(diagnostics)

    # A different heading phrasing resolves the same way.
    metrics, diagnostics = _extract_from_pdf(
        _metric_pdf(b"Dollar amounts in thousands\n", b"AAL $612,345\n")
    )
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert "aal_usd" not in _unit_assumed(diagnostics)

    # An explicit row unit outranks the page heading.
    metrics, diagnostics = _extract_from_pdf(
        _metric_pdf(b"(in thousands)\n", b"AAL $612.3 million\n", b"AVA $510,000\n")
    )
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 612_300_000.0
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert _unit_assumed(diagnostics) == set()

    # No unit anywhere: the default still applies, but the extractor says it guessed.
    metrics, diagnostics = _extract_from_pdf(_metric_pdf(b"AAL $612,345\n", b"AVA $510,000\n"))
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000_000.0
    assumed = [item for item in diagnostics if item.code == "money_unit_assumed"]
    assert {item.metric_name for item in assumed} == {"aal_usd", "ava_usd"}
    assert all(item.severity == "warning" for item in assumed)
    assert all("million_usd" in item.message for item in assumed)
    assert all(item.evidence_refs == ("p.1#table",) for item in assumed)


def _scaled_raw(
    *,
    text_blocks: tuple[str, ...] = (),
    text_block_money_scales: tuple[Any, ...] = (),
    table_rows: tuple[dict[str, str], ...] = (),
) -> RawFundedActuarialInput:
    return RawFundedActuarialInput(
        source_document_id="doc:x",
        source_url="",
        effective_date="2024-06-30",
        ingestion_date="2025-01-05",
        default_money_unit_scale="million_usd",
        text_blocks=text_blocks,
        table_rows=table_rows,
        text_block_money_scales=text_block_money_scales,
    )


def test_text_block_heading_scale_applies_before_default_and_after_explicit_unit() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_scaled_raw(
            text_blocks=("AAL was $612,345.", "AVA was $1.2 billion."),
            text_block_money_scales=("thousand_usd", "thousand_usd"),
        ),
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].as_reported_unit == "billion_usd"
    assert metrics["ava_usd"].normalized_value == 1_200_000_000.0
    assert _unit_assumed(diagnostics) == set()


def test_thousands_shorthand_before_text_amount_overrides_heading_scale() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_scaled_raw(
            text_blocks=("AAL was ($ IN 000S) $612,345.",),
            text_block_money_scales=("billion_usd",),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_value == 612_345.0
    assert aal.as_reported_unit == "thousand_usd"
    assert aal.normalized_value == 612_345_000.0
    assert _unit_assumed(diagnostics) == set()


def test_text_blocks_without_heading_scales_fall_back_with_warning() -> None:
    # Scales shorter than text_blocks (or absent) mean "no heading in scope".
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_scaled_raw(
            text_blocks=("AVA was $5.", "AAL was $612,345."),
            text_block_money_scales=(None,),
        ),
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].normalized_value == 612_345_000_000.0
    assert _unit_assumed(diagnostics) == {"aal_usd", "ava_usd"}


def test_table_row_label_unit_outranks_carried_heading_scale() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_scaled_raw(
            table_rows=(
                {
                    "label": "AAL ($ in thousands)",
                    "value": "$612,345",
                    "evidence_ref": "p.3#table",
                    "money_unit_scale": "billion_usd",
                },
                {
                    "label": "AVA",
                    "value": "$510,000",
                    "evidence_ref": "p.3#table",
                    "money_unit_scale": "not_a_scale",
                },
            ),
        ),
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    # An unrecognized carried scale is ignored rather than trusted.
    assert metrics["ava_usd"].as_reported_unit == "million_usd"
    assert _unit_assumed(diagnostics) == {"ava_usd"}


@pytest.mark.parametrize(
    ("label", "value", "expected_unit", "expected_normalized"),
    [
        ("AAL ($mm)", "$612", "million_usd", 612_000_000.0),
        ("AAL ($bn)", "$1.2", "billion_usd", 1_200_000_000.0),
        # "457(k)" names a plan type, not a unit: the carried heading scale applies.
        ("AAL 457(k) plan", "$612", "thousand_usd", 612_000.0),
    ],
)
def test_table_row_abbreviated_label_unit_outranks_carried_heading_scale(
    label: str, value: str, expected_unit: str, expected_normalized: float
) -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_scaled_raw(
            table_rows=(
                {
                    "label": label,
                    "value": value,
                    "evidence_ref": "p.3#table",
                    "money_unit_scale": "thousand_usd",
                },
            ),
        ),
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == expected_unit
    assert metrics["aal_usd"].normalized_value == expected_normalized
    assert _unit_assumed(diagnostics) == set()


def test_row_local_scale_does_not_scope_unrelated_metric() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("AAL | $612.3 (in millions)", "AVA was US$500."),
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 612_300_000.0
    assert metrics["ava_usd"].normalized_value == 500.0
    assert "ava_usd" in _unit_assumed(diagnostics)


def test_genuine_heading_sentence_scales_following_metric_sentence() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("Amounts in millions. AAL was $410."),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "million_usd"
    assert aal.normalized_value == 410_000_000.0
    assert _unit_assumed(diagnostics) == set()


def test_bare_document_heading_financial_information_in_millions_scales_aal() -> None:
    # #1152: a bare heading block without parseable metric numbers must still declare scope.
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("Financial information in millions", "AAL was $410."),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "million_usd"
    assert aal.normalized_value == 410_000_000.0
    assert _unit_assumed(diagnostics) == set()


@pytest.mark.parametrize(
    ("blocks", "expected"),
    [
        (("Financial information in millions",), "million_usd"),
        (("Amounts in millions. AAL was $410.",), "million_usd"),
    ],
)
def test_document_heading_money_scale_declares_scope_without_metric_numbers(
    blocks: tuple[str, ...],
    expected: str,
) -> None:
    # #1152: guard heading segments that carry figures; keep bare scope declarations.
    assert _document_heading_money_scale(blocks) == expected


def test_document_heading_money_scale_returns_none_when_headings_disagree() -> None:
    blocks = ("Amounts in millions", "Figures in thousands")
    assert _document_heading_money_scale(blocks) is None


def test_document_heading_money_scale_bare_heading_block_with_metric_in_next_block() -> None:
    # #1152 acceptance: scope in one text block, metric value in the next.
    blocks = ("Financial information in millions", "AAL was $410.")
    assert _document_heading_money_scale(blocks) == "million_usd"


def test_document_heading_money_scale_heading_and_metric_in_same_block_without_punctuation() -> (
    None
):
    # User review (#1172): document fallback must see scope before the first metric figure.
    assert _document_heading_money_scale(("($ in millions) Funded ratio 78.4%",)) == "million_usd"


def test_document_heading_money_scale_wrapped_parenthetical_unit_declaration() -> None:
    assert _document_heading_money_scale(("($ in\nmillions)", "AAL was $410.")) == "million_usd"
    assert (
        _document_heading_money_scale(("(Amounts in\nmillions) Funded ratio 78.4%",))
        == "million_usd"
    )
    # Wrapped declaration whose closing line also carries the metric figure (#1213 review).
    assert (
        _document_heading_money_scale(("(Amounts in\nmillions, AAL $410)", "AVA was $500."))
        == "million_usd"
    )
    # A unit that follows the figure is still not a heading declaration.
    assert (
        _document_heading_money_scale(("(Amounts in\nAAL $410 millions)", "AVA was $500.")) is None
    )


@pytest.mark.parametrize(
    "lines",
    [
        ("(Unaudited", "AAL was $410", "Funded ratio 78.4%"),
        ("(Unaudited", "AAL was $410", "Supporting detail)"),
        ("(Amounts in", "(CAD) AAL $410", "millions)"),
        ("(Unaudited", "Financial information in millions", "AAL was $410"),
        ("(Amounts in", "the following", "currency units", "millions)"),
    ],
)
def test_document_heading_segments_keep_unbalanced_parenthetical_separate(
    lines: tuple[str, ...],
) -> None:
    assert tuple(_iter_document_heading_segments("\n".join(lines))) == lines


def test_document_heading_money_scale_keeps_bare_heading_after_unbalanced_parenthetical() -> None:
    block = "(Unaudited\nFinancial information in millions\nAAL was $410"
    assert _document_heading_money_scale((block,)) == "million_usd"


def test_document_heading_money_scale_leading_amounts_parenthetical_before_metric() -> None:
    assert (
        _document_heading_money_scale(("(Amounts in millions) Funded ratio 78.4%",))
        == "million_usd"
    )


def test_document_heading_money_scale_newline_separated_bare_heading_in_metric_block() -> None:
    # #1211: bare heading on its own line inside a metric-bearing block.
    assert (
        _document_heading_money_scale(
            ("Financial information in millions\nFunded ratio 78.4%", "AAL was $410.")
        )
        == "million_usd"
    )


def test_document_heading_money_scale_ignores_non_unit_parenthetical_prefix() -> None:
    # #1211: "(Unaudited)" is not a money-unit heading prefix.
    assert (
        _document_heading_money_scale(("(Unaudited) AAL in millions | $612.3", "AVA was $500."))
        is None
    )
    # Metric figure inside the parenthetical precedes the unit phrase: not a heading scope.
    assert (
        _document_heading_money_scale(("(AAL | $612.3 (in millions))", "AVA was US$500.")) is None
    )
    assert _document_heading_money_scale(("(Amounts in millions, AAL $410)",)) == "million_usd"


def test_document_heading_money_scale_ignores_trailing_unit_parenthetical_after_metric() -> None:
    # #1213 review: "($ in millions)" trailing a metric line scopes that line only;
    # it must not declare document-wide scale for an unrelated block.
    blocks = ("AAL was $410\n($ in millions)", "AVA was $500.")
    assert _document_heading_money_scale(blocks) is None
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=_text_raw(*blocks)
    )
    ava = next(item for item in facts if item.metric_name == "ava_usd")
    assert ava.normalized_value == 500.0
    assert ava.as_reported_unit == "usd"


def test_issue_1211_page_scoped_money_context_avoids_cross_page_currency_leak() -> None:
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
                "Amounts in thousands of U.S. dollars",
                "AAL was $410.",
                "Amounts in thousands of Canadian dollars, Funded ratio 78.4%",
            ),
            text_block_evidence_refs=("p.1#text:0", "p.1#text:1", "p.2#text:0"),
            table_rows=(),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_usd"
    assert aal.normalized_unit == "usd"
    assert not any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )


def test_issue_1211_page_scoped_money_context_avoids_cross_page_currency_leak_scoped() -> None:
    # Production shape: parser already scoped scales per page/block.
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
                "Amounts in thousands of U.S. dollars",
                "AAL was $410.",
                "Amounts in thousands of Canadian dollars, Funded ratio 78.4%",
            ),
            text_block_evidence_refs=("p.1#text:0", "p.1#text:1", "p.2#text:0"),
            text_block_money_scales=("thousand_usd", "thousand_usd", "thousand_usd"),
            money_scales_are_page_scoped=True,
            table_rows=(),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_usd"
    assert aal.normalized_value == 410_000.0
    assert aal.normalized_unit == "usd"
    assert not any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )


def test_issue_1211_comma_segment_heading_preserves_cad_thousands_for_table_aal() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars, Funded ratio 78.4%",),
            text_block_evidence_refs=("p.1#text:0",),
            table_rows=(
                {
                    "label": "Actuarial accrued liability",
                    "value": "$900,000",
                    "evidence_ref": "p.1#table",
                },
            ),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_cad"
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )


def test_issue_1211_comma_segment_heading_preserves_cad_thousands_for_table_aal_scoped() -> None:
    # Production shape: parser carries the heading scale on blocks and rows.
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars, Funded ratio 78.4%",),
            text_block_evidence_refs=("p.1#text:0",),
            text_block_money_scales=("thousand_usd",),
            money_scales_are_page_scoped=True,
            table_rows=(
                {
                    "label": "Actuarial accrued liability",
                    "value": "$900,000",
                    "evidence_ref": "p.1#table",
                    "money_unit_scale": "thousand_usd",
                },
            ),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_cad"
    assert aal.normalized_value == 900_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )


def test_issue_1211_unpaged_table_row_inherits_numbered_page_cad_heading() -> None:
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars",),
            text_block_evidence_refs=("p.1#text:0",),
            table_rows=(
                {
                    "label": "Actuarial accrued liability",
                    "value": "$900,000",
                },
            ),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_cad"


def test_issue_1211_table_only_continuation_inherits_document_cad_context() -> None:
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=RawFundedActuarialInput(
            source_document_id="doc:x",
            source_url="",
            effective_date="2024-06-30",
            ingestion_date="2025-01-05",
            default_money_unit_scale="usd",
            text_blocks=("Amounts in thousands of Canadian dollars",),
            text_block_evidence_refs=("p.1#text:0",),
            text_block_money_scales=("thousand_usd",),
            money_scales_are_page_scoped=True,
            table_rows=(
                {
                    "label": "Actuarial accrued liability",
                    "value": "$900,000",
                    "evidence_ref": "p.2#table",
                    "money_unit_scale": "thousand_usd",
                },
            ),
        ),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_cad"
    assert aal.normalized_unit == "cad"
    assert aal.normalized_value == 900_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
    )


def test_issue_1152_heading_money_scale_regression_bundle() -> None:
    """Single audit point for PR #1172 / #1152 heading-scale acceptance cases."""
    from pension_data.normalize.numeric_parsing import detect_heading_money_scale

    assert (
        _document_heading_money_scale(("Financial information in millions", "AAL was $410."))
        == "million_usd"
    )
    assert (
        detect_heading_money_scale("(C$ in thousands) Actuarial accrued liability 900,000")
        == "thousand_usd"
    )
    assert (
        detect_heading_money_scale(
            "Amounts in thousands of Canadian dollars. AVA was $500 million."
        )
        == "thousand_usd"
    )
    assert (
        _document_heading_money_scale(("(C$ in thousands) Actuarial accrued liability 900,000",))
        == "thousand_usd"
    )
    assert (
        _document_heading_money_scale(
            ("Amounts in thousands - Actuarial accrued liability 900,000",)
        )
        == "thousand_usd"
    )


def test_issue_1152_inline_c_prefix_thousands_scales_aal_through_extraction() -> None:
    # #1152: inline "(C$ in thousands)" declares scope for the liability on the same line.
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p",
        plan_period="FY2024",
        raw=_text_raw("(C$ in thousands) Actuarial accrued liability 900,000"),
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_cad"
    assert aal.normalized_value == 900_000_000.0
    assert any(
        diagnostic.code == "non_usd_currency" and diagnostic.metric_name == "aal_usd"
        for diagnostic in diagnostics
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
