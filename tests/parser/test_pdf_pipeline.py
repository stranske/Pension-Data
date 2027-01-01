"""Tests for deterministic PDF parser pipeline and fallback behavior."""

from __future__ import annotations

from dataclasses import replace
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import pytest
from pypdf import PdfReader, PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from pension_data.extract.actuarial.metrics import (
    RawFundedActuarialInput,
    extract_funded_and_actuarial_metrics,
)
from pension_data.parser.doc_lineage_backend import DocLineagePages
from pension_data.parser.hybrid_backend import (
    BackendMetricValue,
    HybridBackendConfig,
    SelfHostedDoclingBackend,
)
from pension_data.parser.pdf_pipeline import (
    TABLE_ROW_AMBIGUITY_KEY,
    ParserStageOutput,
    PDFParserInput,
    PDFParserResult,
    _build_doc_lineage_stage,
    _extract_table_rows,
    _is_same_row_last_line_table_value,
    _is_split_footer_line,
    _LineRowPosition,
    _rejoin_split_label_value_lines,
    parse_pdf_to_funded_input,
)
from pension_data.quality.parser_output_validation import validate_parser_outputs

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "calpers_fy2024_excerpt.pdf"
OKFPRS_ACFR_PDF = (
    Path(__file__).parents[1]
    / "fixtures"
    / "public_corpus"
    / "okfprs"
    / "2024-Combined-ACFR-OKFF.pdf"
)


def _base_input(*, pdf_bytes: bytes) -> PDFParserInput:
    return PDFParserInput(
        source_document_id="doc:calpers:2024:acfr",
        source_url=(
            "https://www.calpers.ca.gov/docs/board-agendas/"
            "2024/financeadmin/item-6a-00-a-fy24-acfr.pdf"
        ),
        effective_date="2024-06-30",
        ingestion_date="2026-03-02",
        default_money_unit_scale="million_usd",
        pdf_bytes=pdf_bytes,
        parser_backend="legacy",
    )


def test_real_pension_pdf_fixture_parses_end_to_end_into_extraction_ready_input() -> None:
    # Fixture is a deterministic excerpt from a real pension report URL for parser regression tests.
    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=FIXTURE_PATH.read_bytes()))

    assert parser_result.stage_name == "table_primary"
    assert parser_result.escalation_required is False
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()
    assert "p.1#table" in parser_result.provenance_refs
    assert "p.2#table" in parser_result.provenance_refs

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="CA-PERS",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    assert diagnostics == []
    assert len(facts) == 7
    assert all("%pdf" not in block.lower() for block in parser_result.raw.text_blocks)
    assert all("startxref" not in block.lower() for block in parser_result.raw.text_blocks)


def _okfprs_fy2024_combined_acfr_parser_result() -> PDFParserResult:
    assert OKFPRS_ACFR_PDF.is_file(), f"missing corpus fixture: {OKFPRS_ACFR_PDF}"
    return parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:okfprs:2024:acfr",
            source_url="file://fixtures/public_corpus/okfprs/2024-Combined-ACFR-OKFF.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="usd",
            pdf_bytes=OKFPRS_ACFR_PDF.read_bytes(),
            parser_backend="legacy",
            plan_period="FY2024",
        )
    )


def test_okfprs_fy2024_combined_acfr_pdf_parses_end_to_end() -> None:
    parser_result = _okfprs_fy2024_combined_acfr_parser_result()
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None


def test_okfprs_fy2024_combined_acfr_pdf_aal_ava_funded_ratio_discount_rate() -> None:
    """Regression for issue #1224 / parser d001613c: page-95 FY2024 table dollars, not % Change cells."""
    parser_result = _okfprs_fy2024_combined_acfr_parser_result()
    assert parser_result.raw is not None
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="OKFPRS",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    by_metric = {fact.metric_name: fact for fact in facts}
    aal = by_metric["aal_usd"].normalized_value
    ava = by_metric["ava_usd"].normalized_value
    assert aal == pytest.approx(4_694_324_677.0)
    assert ava == pytest.approx(3_367_100_343.0)
    # d001613c wrongly took Unfunded AAL dollars or adjacent % Change cells.
    assert aal != pytest.approx(1_327_224_334.0)
    assert aal != pytest.approx(10_130_000.0)
    assert ava != pytest.approx(4_510_000.0)
    assert by_metric["funded_ratio"].normalized_value == pytest.approx(0.717)
    assert by_metric["discount_rate"].normalized_value == pytest.approx(0.075)
    assert by_metric["discount_rate"].normalized_value != pytest.approx(0.0535)


def test_okfprs_fy2024_consistent_aal_ava_funded_ratio_not_auto_accept_blocked() -> None:
    """Consistent OKFPRS FY2024 triple should not land funded metrics in review for inconsistency."""
    parser_result = _okfprs_fy2024_combined_acfr_parser_result()
    assert parser_result.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="OKFPRS",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    validation = validate_parser_outputs(rows=facts, diagnostics=diagnostics)
    assert not any(finding.code == "funded_ratio_inconsistent" for finding in validation.findings)
    funded_metrics = {"aal_usd", "ava_usd", "funded_ratio"}
    assert not any(row.metric_name in funded_metrics for row in validation.review_queue_rows)


def test_inconsistent_aal_ava_funded_ratio_routes_funded_metrics_to_review() -> None:
    """AVA/AAL disagreeing with reported funded ratio must queue funded metrics, not auto-accept."""
    raw = RawFundedActuarialInput(
        source_document_id="doc:test:inconsistent-funded",
        source_url="file://test",
        effective_date="2024-06-30",
        ingestion_date="2026-12-31",
        default_money_unit_scale="usd",
        text_blocks=(),
        table_rows=(
            {
                "label": "Actuarial Accrued Liability (AAL)",
                "value": "4694324677",
                "evidence_ref": "p.95#table",
            },
            {
                "label": "Actuarial Value of Assets (AVA)",
                "value": "3000000000",
                "evidence_ref": "p.95#table",
            },
            {
                "label": "Funded ratio",
                "value": "71.7%",
                "evidence_ref": "p.95#table",
            },
        ),
    )
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="TEST",
        plan_period="FY2024",
        raw=raw,
    )
    validation = validate_parser_outputs(rows=facts, diagnostics=diagnostics)
    assert any(finding.code == "funded_ratio_inconsistent" for finding in validation.findings)
    decisions_by_metric = {
        decision.metric_name: decision for decision in validation.confidence_decisions
    }
    queued_metrics = {row.metric_name for row in validation.review_queue_rows}
    for metric_name in ("aal_usd", "ava_usd", "funded_ratio"):
        assert decisions_by_metric[metric_name].routing_outcome == "high_priority_review"
        assert decisions_by_metric[metric_name].routing_outcome != "auto_accept"
        assert metric_name in queued_metrics


# deliberate-break: test=tests/parser/test_pdf_pipeline.py::test_unfunded_label_never_populates_aal_usd test-file=tests/parser/test_pdf_pipeline.py break-file=src/pension_data/extract/actuarial/metrics.py
@pytest.mark.parametrize(
    "unfunded_label",
    (
        "Unfunded Actuarial Accrued Liability",
        "Unfunded AAL",
        "Actuarial accrued liability — unfunded",
    ),
)
@pytest.mark.parametrize("via_text_block", (False, True))
def test_unfunded_label_never_populates_aal_usd(
    unfunded_label: str,
    via_text_block: bool,
) -> None:
    unfunded_value = "1327224334"
    if via_text_block:
        raw = RawFundedActuarialInput(
            source_document_id="doc:test",
            source_url="file://test",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="usd",
            text_blocks=(f"{unfunded_label} ${unfunded_value}",),
            table_rows=(),
        )
    else:
        raw = RawFundedActuarialInput(
            source_document_id="doc:test",
            source_url="file://test",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="usd",
            text_blocks=(),
            table_rows=(
                {
                    "label": unfunded_label,
                    "value": unfunded_value,
                    "evidence_ref": "p.96#table",
                },
            ),
        )
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="TEST",
        plan_period="FY2024",
        raw=raw,
    )
    assert "aal_usd" not in {fact.metric_name for fact in facts}


@pytest.mark.parametrize(
    "text_block",
    (
        (
            "Actuarial accrued liability was $4,694,324,677 and the unfunded actuarial "
            "accrued liability was $1,327,224,334."
        ),
        (
            "The unfunded actuarial accrued liability was $1,327,224,334. "
            "Actuarial accrued liability was $4,694,324,677."
        ),
    ),
)
def test_mixed_funded_unfunded_aal_sentences_in_one_block_select_funded_aal(
    text_block: str,
) -> None:
    raw = RawFundedActuarialInput(
        source_document_id="doc:test:mixed-aal",
        source_url="file://test",
        effective_date="2024-06-30",
        ingestion_date="2026-12-31",
        default_money_unit_scale="usd",
        text_blocks=(text_block,),
        table_rows=(),
    )
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="TEST",
        plan_period="FY2024",
        raw=raw,
    )
    aal = next(fact for fact in facts if fact.metric_name == "aal_usd")
    assert aal.normalized_value == pytest.approx(4_694_324_677.0)
    assert aal.normalized_value != pytest.approx(1_327_224_334.0)


def test_deliberate_break_disabled_unfunded_guard_maps_unfunded_row_to_aal_usd(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Simulates removing the unfunded AAL exclusion; ``test_unfunded_label_never_populates_aal_usd`` fails."""
    import pension_data.extract.actuarial.metrics as metrics_module

    monkeypatch.setattr(
        metrics_module,
        "_aal_alias_match_disallowed",
        lambda *, label: False,
    )
    raw = RawFundedActuarialInput(
        source_document_id="doc:test",
        source_url="file://test",
        effective_date="2024-06-30",
        ingestion_date="2026-12-31",
        default_money_unit_scale="usd",
        text_blocks=(),
        table_rows=(
            {
                "label": "Unfunded AAL",
                "value": "1327224334",
                "evidence_ref": "p.96#table",
            },
        ),
    )
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="TEST",
        plan_period="FY2024",
        raw=raw,
    )
    aal = next((fact for fact in facts if fact.metric_name == "aal_usd"), None)
    assert aal is not None
    assert aal.normalized_value == pytest.approx(1_327_224_334.0)


def test_hybrid_docling_routes_complex_multi_year_table_from_pipeline() -> None:
    complex_table_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"Funded ratio | 2023 | 2024 | 78.0% | 50.0%\n"
        b"AAL | $410.0 million\n"
        b"AVA | $333.7 million\n"
        b"Discount rate | 6.75%\n"
        b"Employer contribution rate | 11.1%\n"
        b"Employee contribution rate | 7.1%\n"
        b"Participant count | 112000\n"
    )

    def _docling_values(_: object) -> tuple[BackendMetricValue, ...]:
        return (
            BackendMetricValue(
                metric_name="funded_ratio",
                normalized_value=0.812,
                as_reported_value=81.2,
                normalized_unit="ratio",
                as_reported_unit="percent",
                confidence=0.91,
                backend="docling",
                evidence_refs=("p.1#docling-tableformer",),
            ),
        )

    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:calpers:complex-actuarial",
            source_url="file://fixtures/complex-multi-year-actuarial.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-07-04",
            default_money_unit_scale="million_usd",
            pdf_bytes=complex_table_pdf,
            parser_backend="legacy",
            hybrid_config=HybridBackendConfig(enable_docling=True),
            docling_backend=SelfHostedDoclingBackend(_docling_values),
        )
    )

    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert any(row.get("complex_table") == "true" for row in parser_result.raw.table_rows)
    assert parser_result.hybrid_result is not None
    assert parser_result.hybrid_result.routed_to_docling is True
    assert parser_result.hybrid_result.docling is not None
    docling_by_metric = {
        value.metric_name: value for value in parser_result.hybrid_result.docling.values
    }
    assert docling_by_metric["funded_ratio"].normalized_value == 0.812
    assert "backend:docling" in docling_by_metric["funded_ratio"].evidence_refs
    assert len(parser_result.hybrid_result.review_decisions) == 1
    assert parser_result.hybrid_result.review_decisions[0].routing_outcome == (
        "high_priority_review"
    )


def test_text_fallback_carries_page_level_text_evidence_refs() -> None:
    text_only_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"Funded ratio 81.2%\n"
        b"AAL was $410.5 million\n"
        b"AVA was $333.7 million\n"
        b"Discount rate was 6.75%\n"
        b"Employer contribution rate was 11.1%\n"
        b"Employee contribution rate was 7.1%\n"
        b"Participant count was 112,000\n"
    )
    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=text_only_pdf))

    assert parser_result.stage_name == "text_fallback"
    assert parser_result.escalation_required is False
    assert parser_result.raw is not None
    assert parser_result.raw.text_block_evidence_refs
    assert all(ref.startswith("p.1#text") for ref in parser_result.raw.text_block_evidence_refs)

    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="TX-ERS",
        plan_period="FY2025",
        raw=parser_result.raw,
    )
    assert len(facts) == 7
    assert all(fact.evidence_refs[0].startswith("p.1#text") for fact in facts)


def test_ocr_fallback_stage_handles_non_selectable_pdf_bytes() -> None:
    scanned_like_pdf = b"%PDF-1.5\n\x00\x01\x02\x03\xff\xfe\x00\x00"

    def _ocr_stub(_: bytes) -> tuple[str, ...]:
        return (
            "Funded ratio 79.5% AAL $605.0 million AVA $481.0 million",
            (
                "Discount rate 6.9% Employer contribution rate 12.5% "
                "Employee contribution rate 8.2% Participant count 209000"
            ),
        )

    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:calpers:2024:acfr",
            source_url=(
                "https://www.calpers.ca.gov/docs/board-agendas/"
                "2024/financeadmin/item-6a-00-a-fy24-acfr.pdf"
            ),
            effective_date="2024-06-30",
            ingestion_date="2026-03-02",
            default_money_unit_scale="million_usd",
            pdf_bytes=scanned_like_pdf,
            parser_backend="legacy",
            ocr_extract=_ocr_stub,
        )
    )
    assert parser_result.stage_name == "full_fallback"
    assert parser_result.escalation_required is False
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()
    assert "p.1#text" in parser_result.provenance_refs
    assert "p.2#text" in parser_result.provenance_refs


def test_escalation_payload_is_actionable_when_all_stages_fail() -> None:
    parser_result = parse_pdf_to_funded_input(
        _base_input(pdf_bytes=b"%PDF-1.4\n%%Page: 1 1\nNo funded metrics disclosed\n")
    )

    assert parser_result.escalation_required is True
    assert parser_result.escalation is not None
    assert parser_result.escalation.reason == "parser_fallback_exhaustion"
    assert len(parser_result.attempts) == 3
    assert len(parser_result.missing_metrics) == 7
    assert "parser_fallback_exhaustion" in parser_result.actionable_flags
    assert "configure_ocr_fallback" in parser_result.actionable_flags


def test_parser_filters_pdf_internal_noise_lines_from_fallback_text() -> None:
    noisy_pdf = (
        b"%PDF-1.4\n"
        b"1 0 obj\n"
        b"<< /Type /Catalog /Pages 2 0 R >>\n"
        b"endobj\n"
        b"%%Page: 1 1\n"
        b"Funded ratio 80.0%\n"
        b"AAL 600 million\n"
        b"stream\n"
        b"xref\n"
        b"trailer\n"
        b"startxref\n"
        b"%%EOF\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=noisy_pdf))
    assert parser_result.raw is not None
    lowered_blocks = [block.lower() for block in parser_result.raw.text_blocks]
    lowered_table_labels = [row.get("label", "").lower() for row in parser_result.raw.table_rows]
    assert any("funded ratio" in block for block in lowered_blocks + lowered_table_labels)
    assert all(" obj" not in block for block in lowered_blocks + lowered_table_labels)
    assert all("startxref" not in block for block in lowered_blocks + lowered_table_labels)
    assert all("%%eof" not in block for block in lowered_blocks + lowered_table_labels)


def test_table_primary_emits_normalized_metric_row_contract() -> None:
    table_like_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"Funded ratio 83.4%\n"
        b"AAL $450.0 million\n"
        b"AVA $377.0 million\n"
        b"Discount rate 6.8%\n"
        b"Employer contribution rate 10.9%\n"
        b"Employee contribution rate 7.0%\n"
        b"Participant count 132000\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=table_like_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert parser_result.raw.table_rows
    assert len(parser_result.raw.table_rows) >= 7
    assert all(
        {"label", "value", "evidence_ref"} <= set(row) for row in parser_result.raw.table_rows
    )
    assert all(row["evidence_ref"].startswith("p.1#table") for row in parser_result.raw.table_rows)


def test_ocr_stage_runs_after_low_signal_native_text_stage() -> None:
    low_signal_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"The annual report includes notes and accounting narratives only.\n"
        b"No funded metrics are disclosed in this page-level text block.\n"
    )

    def _ocr_stub(_: bytes) -> tuple[str, ...]:
        return (
            "Funded ratio 79.5% AAL $605.0 million AVA $481.0 million",
            (
                "Discount rate 6.9% Employer contribution rate 12.5% "
                "Employee contribution rate 8.2% Participant count 209000"
            ),
        )

    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:calpers:2024:acfr",
            source_url=(
                "https://www.calpers.ca.gov/docs/board-agendas/"
                "2024/financeadmin/item-6a-00-a-fy24-acfr.pdf"
            ),
            effective_date="2024-06-30",
            ingestion_date="2026-03-02",
            default_money_unit_scale="million_usd",
            pdf_bytes=low_signal_pdf,
            parser_backend="legacy",
            ocr_extract=_ocr_stub,
        )
    )
    assert parser_result.stage_name == "full_fallback"
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()
    assert parser_result.attempts[0].stage_name == "table_primary"
    assert parser_result.attempts[0].failure_reason == "incomplete-required-fields"
    assert parser_result.attempts[1].stage_name == "text_fallback"
    assert parser_result.attempts[1].failure_reason == "incomplete-required-fields"
    assert parser_result.attempts[2].stage_name == "full_fallback"
    assert parser_result.attempts[2].succeeded is True


def test_explicit_doc_lineage_does_not_fall_back_when_result_is_incomplete(monkeypatch) -> None:
    monkeypatch.setattr("pension_data.parser.pdf_pipeline.find_spec", lambda _name: object())
    monkeypatch.setattr(
        "pension_data.parser.pdf_pipeline._build_doc_lineage_stage",
        lambda _payload: (
            ParserStageOutput(
                text_blocks=(),
                text_block_evidence_refs=(),
                table_rows=(),
                stage_confidence=0.0,
            ),
            0,
        ),
    )

    parser_result = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:explicit-doc-lineage",
            source_url="https://example.invalid/report.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-09-22",
            default_money_unit_scale="million_usd",
            pdf_bytes=FIXTURE_PATH.read_bytes(),
            parser_backend="doc-lineage",
        )
    )

    assert parser_result.stage_name == "doc_lineage"
    assert [attempt.stage_name for attempt in parser_result.attempts] == ["doc_lineage"]
    assert parser_result.escalation_required is True
    assert parser_result.missing_metrics


def test_table_primary_parses_pdf_tj_array_text_tokens() -> None:
    tj_array_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"[(Funded ratio ) 10 (83.4%)] TJ\n"
        b"[(AAL ) 10 ($450.0 million)] TJ\n"
        b"[(AVA ) 10 ($377.0 million)] TJ\n"
        b"[(Discount rate ) 10 (6.8%)] TJ\n"
        b"[(Employer contribution rate ) 10 (10.9%)] TJ\n"
        b"[(Employee contribution rate ) 10 (7.0%)] TJ\n"
        b"[(Participant count ) 10 (132000)] TJ\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=tj_array_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.escalation_required is False
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()
    assert len(parser_result.raw.table_rows) >= 7
    assert all(row["evidence_ref"].startswith("p.1#table") for row in parser_result.raw.table_rows)


def test_table_primary_decodes_pdf_string_escape_sequences() -> None:
    escaped_tj_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"[(Funded ratio\\t) 10 (83.4%)] TJ\n"
        b"[(AAL ) 10 ($450.0 million)] TJ\n"
        b"[(AVA\\040) 10 ($377.0 million)] TJ\n"
        b"[(Discount rate ) 10 (6.8%)] TJ\n"
        b"[(Employer contribution rate ) 10 (10.9%)] TJ\n"
        b"[(Employee contribution rate ) 10 (7.0%)] TJ\n"
        b"[(Participant count\\\n) 10 (132000)] TJ\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=escaped_tj_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.escalation_required is False
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()
    assert len(parser_result.raw.table_rows) >= 7

    table_labels = [row.get("label", "") for row in parser_result.raw.table_rows]
    all_text = list(parser_result.raw.text_blocks) + table_labels
    assert all("\\t" not in text for text in all_text)
    assert all("\\040" not in text for text in all_text)
    assert all("\\n" not in text for text in all_text)

    lowered = [text.lower() for text in all_text]
    assert any("funded ratio" in text for text in lowered)
    assert any("ava" in text for text in lowered)
    assert any("participant count" in text for text in lowered)


def test_table_primary_decodes_pdf_crlf_line_continuation_escape() -> None:
    escaped_tj_pdf = (
        b"%PDF-1.4\r\n%%Page: 1 1\r\n"
        b"[(Funded ratio ) 10 (83.4%)] TJ\r\n"
        b"[(AAL ) 10 ($450.0 million)] TJ\r\n"
        b"[(AVA ) 10 ($377.0 million)] TJ\r\n"
        b"[(Discount rate ) 10 (6.8%)] TJ\r\n"
        b"[(Employer contribution rate\\\r\n) 10 (10.9%)] TJ\r\n"
        b"[(Employee contribution rate ) 10 (7.0%)] TJ\r\n"
        b"[(Participant count ) 10 (132000)] TJ\r\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=escaped_tj_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert parser_result.missing_metrics == ()

    all_text = list(parser_result.raw.text_blocks) + [
        row.get("label", "") for row in parser_result.raw.table_rows
    ]
    assert all("\\r\\n" not in text for text in all_text)
    assert all("\\r" not in text for text in all_text)
    lowered = [text.lower() for text in all_text]
    assert any("employer contribution rate" in text for text in lowered)


def _units_pdf(*lines: bytes) -> bytes:
    return b"%PDF-1.4\n%%Page: 1 1\n" + b"".join(line + b"\n" for line in lines)


def _table_value(rows: tuple[dict[str, str], ...], label: str) -> dict[str, str]:
    return next(row for row in rows if row["label"].lower() == label.lower())


def test_table_primary_rows_carry_page_heading_money_unit() -> None:
    pdf = _units_pdf(
        b"Schedule of Funding Progress",
        b"(in thousands)",
        b"Funded ratio 83.4%",
        b"AAL $612,345",
        b"AVA $510,000",
        b"Discount rate 6.8%",
        b"Employer contribution rate 10.9%",
        b"Employee contribution rate 7.0%",
        b"Participant count 132000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    # table_primary keeps only currency/'X of' context lines, not a bare "(in thousands)",
    # so the heading must survive on the rows themselves.
    assert parser_result.raw.text_blocks == ()
    aal_row = _table_value(parser_result.raw.table_rows, "AAL")
    assert aal_row["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_table_primary_leading_year_preserves_row_scale() -> None:
    pdf = _units_pdf(
        b"2024 AAL in millions $410",
        b"AVA $300",
        b"Funded ratio 83.4%",
        b"Discount rate 6.8%",
        b"Employer contribution rate 10.9%",
        b"Employee contribution rate 7.0%",
        b"Participant count 132000",
    )
    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "million_usd"
    assert aal.normalized_value == 410_000_000.0
    assert "aal_usd" not in {d.metric_name for d in diagnostics if d.code == "money_unit_assumed"}


def test_table_primary_retained_text_keeps_its_heading_money_unit() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"The actuarial accrued liability was CAD 612,345.",
        b"AVA 510,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.extraction_method == "text_pattern"
    assert aal.normalized_value == 612_345_000.0
    assert aal.as_reported_unit == "thousand_cad"
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "heading_lines",
    [
        (b"Funding progress (in", b"thousands)"),
        (b"Funding progress", b"($ in", b"000s)"),
    ],
)
def test_table_primary_carries_money_unit_from_wrapped_heading(
    heading_lines: tuple[bytes, ...],
) -> None:
    pdf = _units_pdf(*heading_lines, b"AAL $612,345", b"AVA $510,000")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_usd"
    assert aal.normalized_value == 612_345_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    ("aal_line", "ava_line", "stage"),
    [
        (b"AAL $612,345", b"AVA $5", "table_primary"),
        (b"AAL was $612,345.", b"AVA was $5.", "text_fallback"),
    ],
)
def test_money_unit_from_one_page_does_not_scale_another_page(
    aal_line: bytes, ava_line: bytes, stage: str
) -> None:
    pdf = _units_pdf(b"Thousands of dollars", aal_line, b"%%Page: 2 2", ava_line)

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == stage
    assert parser_result.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].as_reported_unit == "million_usd"
    assert metrics["ava_usd"].normalized_value == 5_000_000.0
    warnings = [item for item in diagnostics if item.code == "money_unit_assumed"]
    assert [item.metric_name for item in warnings] == ["ava_usd"]
    assert warnings[0].severity == "warning"


def test_heading_money_unit_is_scoped_to_its_page_and_following_lines() -> None:
    pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"AAL $1.5 million\n"
        b"Table 1 (in thousands)\n"
        b"AAL $612,345\n"
        b"Table 2 ($ in millions)\n"
        b"AVA $510\n"
        b"%%Page: 2 2\n"
        b"AVA $9\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.raw is not None
    rows = parser_result.raw.table_rows
    scales = [(row["value"], row.get("money_unit_scale")) for row in rows]
    assert scales == [
        # Above the first of two conflicting declarations: left unscoped.
        ("$1.5 million", None),
        ("$612,345", "thousand_usd"),
        ("$510", "million_usd"),
        # A new page does not inherit the previous page's heading.
        ("$9", None),
    ]


@pytest.mark.parametrize(
    "aal_line",
    [
        b"AAL (in millions) | $612.3",
        b"AAL | $612.3 (in millions)",
        b"AAL (in millions): $612.3",
        b"AAL (in millions) $612.3",
        b"AAL $612.3 (in millions)",
        b"AAL in millions $612.3",
        b"AAL $612.3 in millions",
        b"AAL | USD 612.3 (in millions)",
        b"AAL: US$ 612.3 (in millions)",
    ],
)
def test_table_row_money_unit_does_not_replace_page_heading(aal_line: bytes) -> None:
    pdf = _units_pdf(b"(in thousands)", aal_line, b"AVA | $510,000")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 612_300_000.0
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_unknown_label_row_money_unit_does_not_replace_page_heading() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Covered payroll (in millions) | $10",
        b"AAL | $425,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize("payroll_cell", [b"$10", b"10", b"1,250", b"2024", b"5-Year | 10"])
def test_unknown_label_numbered_table_row_money_unit_does_not_replace_page_heading(
    payroll_cell: bytes,
) -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Table 2 covered payroll (in millions) | " + payroll_cell,
        b"AAL | $425,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    ("heading", "unit", "normalized_value"),
    [
        (b"Table 2 ($ in millions)", "million_usd", 425_000_000.0),
        (b"Table 2 ($ in millions) | 2024", "million_usd", 425_000_000.0),
        (b"Table 2 Funding (in millions) | 2024 | 2023", "million_usd", 425_000_000.0),
        (b"Table 2 ($ in millions) | 12/31/2024", "million_usd", 425_000_000.0),
        (b"Table 3 (in thousands) | 2024 | 5-Year", "thousand_usd", 425_000.0),
        (b"Table 3 Funding (in thousands) | 2024 | 5-Year", "thousand_usd", 425_000.0),
    ],
    ids=["single-column", "year", "two-years", "date", "period", "titled-period"],
)
def test_numbered_table_paren_unit_header_applies_to_following_rows(
    heading: bytes, unit: str, normalized_value: float
) -> None:
    pdf = _units_pdf(
        b"(in billions)",
        heading,
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == unit

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == unit
    assert metrics["aal_usd"].normalized_value == normalized_value
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "payroll_cell",
    [b"2024", b"1999", b"2,010", b"2024 | Notes"],
)
def test_unknown_label_year_column_with_paren_unit_does_not_replace_page_heading(
    payroll_cell: bytes,
) -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Covered payroll (in millions) | " + payroll_cell,
        b"AAL | $425,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_paren_unit_multi_year_column_header_applies_to_following_rows() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Funding (in millions) | 2024 | 2023",
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_paren_unit_year_columns_with_notes_header_applies_to_following_rows() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Funding (in millions) | 2024 | 2023 | Notes",
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_year_column_header_money_unit_applies_to_following_rows() -> None:
    pdf = _units_pdf(
        b"Amounts in thousands | 2024",
        b"AAL | 425,000",
        b"AVA | 510,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "header_line",
    [
        b"Amounts in thousands | 2024 | % Change",
        b"Amounts in thousands | 2024 | Notes",
    ],
)
def test_year_column_header_with_trailing_column_keeps_unit_scope(header_line: bytes) -> None:
    pdf = _units_pdf(header_line, b"AAL | 425,000", b"AVA | 510,000")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_year_shaped_metric_value_does_not_replace_page_heading() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"AAL (in millions) | 2024",
        b"AVA | $510,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_year_shaped_colon_metric_value_does_not_replace_page_heading() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"AAL (in millions): 2024",
        b"AVA | $510,000",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "aal_line",
    [
        b"Table 2 AAL (in millions): $612.3",
        b"Table 2 AAL (in millions) $612.3",
    ],
)
def test_numbered_table_metric_row_colon_and_inline_do_not_replace_page_heading(
    aal_line: bytes,
) -> None:
    pdf = _units_pdf(b"(in thousands)", aal_line, b"AVA | $510,000")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "thousand_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 612_300_000.0
    assert metrics["ava_usd"].as_reported_unit == "thousand_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "header_line",
    [
        b"Amounts (in millions) | 2024",
        b"Dollar amounts (in millions) | 2024",
    ],
)
def test_single_year_paren_unit_amount_header_applies_to_following_rows(
    header_line: bytes,
) -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        header_line,
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_paren_unit_multi_year_column_header_with_padded_separators_applies_to_following_rows() -> (
    None
):
    pdf = _units_pdf(
        b"(in thousands)",
        b"Funding (in millions) |  2024 |  2023",
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_wrapped_unit_heading_with_year_columns_applies_to_following_rows() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"Amounts in",
        b"millions | 2024 | 2023 | Notes",
        b"AAL | 425",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AAL")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "million_usd"
    assert metrics["aal_usd"].normalized_value == 425_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize(
    "aal_line",
    [
        b"AAL | ($000) $612,345",
        b"AAL: ($ in 000s) $612,345",
        b"AAL  (in thousands) $612,345",
    ],
)
def test_money_unit_before_cell_value_stays_with_its_row(aal_line: bytes) -> None:
    pdf = _units_pdf(b"(in billions)", aal_line, b"AVA | $510")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "billion_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].as_reported_unit == "billion_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


@pytest.mark.parametrize("unit", [b"($000)", b"in 000s"])
def test_single_space_row_uses_value_after_thousands_shorthand(unit: bytes) -> None:
    pdf = _units_pdf(b"(in millions)", b"AAL " + unit + b" $612,345", b"AVA $510")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_value == 612_345.0
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].as_reported_unit == "million_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_heading_row_level_unit_does_not_rescope_following_rows() -> None:
    # A unit declared in a metric row's label applies to that row only; the next unitless
    # row keeps the page heading's unit.
    pdf = _units_pdf(b"(in millions)", b"AAL ($ in thousands)  $612,345", b"AVA  $510")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert _table_value(parser_result.raw.table_rows, "AVA")["money_unit_scale"] == "million_usd"

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    metrics = {item.metric_name: item for item in facts}
    assert metrics["aal_usd"].as_reported_unit == "thousand_usd"
    assert metrics["aal_usd"].normalized_value == 612_345_000.0
    assert metrics["ava_usd"].as_reported_unit == "million_usd"
    assert metrics["ava_usd"].normalized_value == 510_000_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_sole_page_declaration_scopes_lines_above_it() -> None:
    # A page-level note printed below the figures (e.g. a footer) still scopes the page.
    pdf = _units_pdf(b"AAL $612,345", b"AVA $510,000", b"Dollar amounts in thousands")

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.raw is not None
    assert {row.get("money_unit_scale") for row in parser_result.raw.table_rows} == {"thousand_usd"}


def test_text_fallback_carries_heading_money_unit_per_text_block() -> None:
    pdf = _units_pdf(
        b"(in thousands)",
        b"The actuarial accrued liability was $612,345 at June 30, 2024.",
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=pdf))
    assert parser_result.stage_name == "text_fallback"
    assert parser_result.raw is not None
    assert parser_result.raw.table_rows == ()
    assert len(parser_result.raw.text_block_money_scales) == len(parser_result.raw.text_blocks)
    assert set(parser_result.raw.text_block_money_scales) == {"thousand_usd"}

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="p", plan_period="FY2024", raw=parser_result.raw
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.as_reported_unit == "thousand_usd"
    assert aal.normalized_value == 612_345_000.0
    assert not [item for item in diagnostics if item.code == "money_unit_assumed"]


def test_doc_lineage_stage_carries_heading_money_unit(monkeypatch) -> None:
    from pension_data.parser import doc_lineage_backend

    pages = doc_lineage_backend.DocLineagePages(
        page_lines=(
            (1, ("($000)", "AAL $612,345")),
            (2, ("AVA $510,000",)),
        ),
        pages_recognized=2,
        pages_unreadable=0,
    )
    monkeypatch.setattr(doc_lineage_backend, "extract", lambda *_args, **_kwargs: pages)

    output, unreadable = _build_doc_lineage_stage(_base_input(pdf_bytes=b"%PDF-1.4"))
    assert unreadable == 0
    assert output.text_block_money_scales == ("thousand_usd", "thousand_usd", None)
    assert _table_value(output.table_rows, "AAL")["money_unit_scale"] == "thousand_usd"
    assert "money_unit_scale" not in _table_value(output.table_rows, "AVA")


def test_table_primary_preserves_money_heading_context_for_non_usd_table_rows() -> None:
    """table_primary clears narrative text but must keep unit headings for currency detection."""
    ontario_style_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"Ontario Sample Pension Plan\n"
        b"Amounts in thousands of Canadian dollars\n"
        b"Funded ratio 90.0%\n"
        b"Actuarial accrued liability C$900,000\n"
        b"Actuarial value of assets C$810,000\n"
        b"Discount rate 6.25%\n"
        b"Employer contribution rate 11.5%\n"
        b"Employee contribution rate 10.5%\n"
        b"Participant count 180,000\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=ontario_style_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None
    assert any("canadian dollars" in block.lower() for block in parser_result.raw.text_blocks)

    aal_row = next(
        row
        for row in parser_result.raw.table_rows
        if "accrued liability" in row.get("label", "").lower()
    )
    assert aal_row["value"].lower().startswith("c$")

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="ONT",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    aal = next(item for item in facts if item.metric_name == "aal_usd")
    assert aal.normalized_unit == "cad"
    assert aal.as_reported_unit == "thousand_cad"
    assert any(diagnostic.code == "non_usd_currency" for diagnostic in diagnostics)


def test_pdf_pipeline_preserves_euro_and_pound_signs_and_word_headings() -> None:
    from pension_data.parser.pdf_pipeline import (
        _coerce_printable,
        _metric_like_row_from_line,
        _money_context_text_blocks,
    )

    assert _coerce_printable("AAL €900,000 and AVA £810,000") == "AAL €900,000 and AVA £810,000"
    assert _metric_like_row_from_line("Actuarial accrued liability €900,000") == (
        "Actuarial accrued liability",
        "€900,000",
    )
    assert _metric_like_row_from_line("Actuarial value of assets £810,000") == (
        "Actuarial value of assets",
        "£810,000",
    )

    kept_blocks, kept_refs = _money_context_text_blocks(
        (
            "Sample Plan",
            "Amounts in euro",
            "Amounts in euros",
            "Amounts in pound sterling",
            "Amounts in pounds sterling",
            "Foreign currency exposure: Euro",
            "Investments in British pounds sterling",
            "Foreign currency exposure: EUR 50 million",
            "Foreign currency exposure: €50 million",
            "Holdings in £20 million UK gilts",
            "Weighs 200 pounds",
        ),
        ("p.1#text",) * 11,
    )
    assert kept_blocks == (
        "Amounts in euro",
        "Amounts in euros",
        "Amounts in pound sterling",
        "Amounts in pounds sterling",
    )
    assert kept_refs == ("p.1#text",) * 4


def test_pdf_pipeline_fallback_decodes_winansi_euro_raw_and_octal() -> None:
    """Fallback non-pypdf path must preserve WinAnsi 0x80 and octal \\200 as €."""
    winansi_fallback_pdf = (
        b"%PDF-1.4\n%%Page: 1 1\n"
        b"(Amounts in thousands) Tj\n"
        b"(Funded ratio 90.0%) Tj\n"
        b"(Actuarial accrued liability \x80900,000) Tj\n"
        b"(Actuarial value of assets \\200810,000) Tj\n"
        b"(Discount rate 6.25%) Tj\n"
        b"(Employer contribution rate 11.5%) Tj\n"
        b"(Employee contribution rate 10.5%) Tj\n"
        b"(Participant count 180,000) Tj\n"
    )

    parser_result = parse_pdf_to_funded_input(_base_input(pdf_bytes=winansi_fallback_pdf))
    assert parser_result.stage_name == "table_primary"
    assert parser_result.raw is not None

    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="EU-PLAN",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    for metric_name in ("aal_usd", "ava_usd"):
        fact = next(item for item in facts if item.metric_name == metric_name)
        assert fact.normalized_unit == "eur"
        assert fact.as_reported_unit == "thousand_eur"
        assert any(
            diag.code == "non_usd_currency" and diag.metric_name == metric_name
            for diag in diagnostics
        )


_POSITIONED_FIXTURES = Path(__file__).parent / "fixtures"
_DOC_LINEAGE_INSTALLED = find_spec("doc_lineage") is not None


@pytest.mark.parametrize(
    "fixture_name",
    [
        # Label at x=60, value at x=330 on the same y; pypdf 6.x plain mode splits each row.
        "two_column_positioned.pdf",
        # Label at x=40, FY2024 at x=400, FY2023 at x=500, with a split year header row.
        "multi_column_wide_spacing.pdf",
    ],
)
@pytest.mark.parametrize(
    "parser_backend",
    [
        "legacy",
        pytest.param(
            "auto",
            marks=pytest.mark.skipif(not _DOC_LINEAGE_INSTALLED, reason="doc_lineage extra"),
        ),
        pytest.param(
            "doc-lineage",
            marks=pytest.mark.skipif(not _DOC_LINEAGE_INSTALLED, reason="doc_lineage extra"),
        ),
    ],
)
def test_two_column_positioned_pdf_parses_under_pypdf(
    fixture_name: str, parser_backend: Literal["auto", "doc-lineage", "legacy"]
) -> None:
    payload = replace(
        _base_input(pdf_bytes=(_POSITIONED_FIXTURES / fixture_name).read_bytes()),
        default_money_unit_scale="thousand_usd",
        parser_backend=parser_backend,
        plan_period="FY2024",
    )
    parser_result = parse_pdf_to_funded_input(payload)

    expected_stage = "table_primary" if parser_backend == "legacy" else "doc_lineage"
    assert parser_result.stage_name == expected_stage
    assert parser_result.missing_metrics == ()
    assert parser_result.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="positioned",
        plan_period="FY2024",
        raw=parser_result.raw,
    )
    by_metric = {fact.metric_name: fact for fact in facts}
    assert by_metric["funded_ratio"].normalized_value == pytest.approx(0.80)
    assert by_metric["participant_count"].normalized_value == pytest.approx(21_408)


@pytest.mark.parametrize(
    ("lines", "expected"),
    [
        # Complete colon row followed by a numeric footer: neither line is joined.
        (
            ["Participant count: 21,408", "12"],
            ["Participant count: 21,408", "12"],
        ),
        # Split row without year headers takes one value; the page number stays separate.
        (
            ["Participant count", "21,408", "12"],
            ["Participant count  21,408", "12"],
        ),
        # Two year columns: the row takes two values, the footer stays separate.
        (
            ["FY2024", "FY2023", "Funded ratio", "80.0%", "78.0%", "12"],
            ["FY2024  FY2023", "Funded ratio  80.0%  78.0%", "12"],
        ),
        (
            ["Fiscal year 2024 2023", "Funded ratio", "80.0%", "78.0%", "12"],
            ["Fiscal year  2024  2023", "Funded ratio  80.0%  78.0%", "12"],
        ),
        (
            ["Participant count 21,408", "12", "Annual report"],
            ["Participant count 21,408", "12", "Annual report"],
        ),
        # Two year columns but only one value on the row: the page number stays separate.
        (
            ["2023", "2024", "Participant count", "21,408", "12"],
            ["2023  2024", "Participant count  21,408", "12"],
        ),
        (
            ["Participant count", "-", "12"],
            ["Participant count", "-", "12"],
        ),
        # pypdf 6.x split rows: join the real count, keep the page-number footer separate (#1181).
        (
            ["Participant count", "12", "12"],
            ["Participant count  12", "12"],
        ),
        (
            ["Participant count -", "12"],
            ["Participant count -", "12"],
        ),
        (
            ["Participant count -", "12", "Annual report"],
            ["Participant count -", "12", "Annual report"],
        ),
        # Empty cell without a placeholder must not absorb a trailing page number.
        (
            ["Participant count", "12"],
            ["Participant count", "12"],
        ),
        (
            ["Participant count ", "12"],
            ["Participant count ", "12"],
        ),
        (
            ["Participant count", "12", ""],
            ["Participant count", "12", ""],
        ),
        (
            ["Participant count", "12", "   "],
            ["Participant count", "12", "   "],
        ),
        (
            ["Participant count", "12", "12", "   "],
            ["Participant count  12", "12", "   "],
        ),
        # Genuine count before a following metric row must not be treated as a footer (#1181).
        (
            ["Participant count", "36", "Funded ratio", "80%", "12"],
            ["Participant count  36", "Funded ratio  80%", "12"],
        ),
        # Advisory #1188: bare 3+ digit values before prose or page labels are metrics, not footers.
        (
            ["Participant count", "450", "Annual report"],
            ["Participant count  450", "Annual report"],
        ),
        (
            ["Participant count", "450", "Page 12"],
            ["Participant count  450", "Page 12"],
        ),
        (
            [
                "Actuarial accrued liability ($ millions)",
                "612",
                "Actuarial value of assets ($ millions)",
                "489",
                "12",
            ],
            [
                "Actuarial accrued liability ($ millions)  612",
                "Actuarial value of assets ($ millions)  489",
                "12",
            ],
        ),
        (
            ["Participant count", "36", "Funded ratio", "80%"],
            ["Participant count  36", "Funded ratio  80%"],
        ),
        (
            ["Participant count", "36", "Funded ratio  80%", "12"],
            ["Participant count  36", "Funded ratio  80%", "12"],
        ),
        (
            ["Participant count", "36", "Funded ratio - actuarial  80.0%", "12"],
            ["Participant count  36", "Funded ratio - actuarial  80.0%", "12"],
        ),
        (
            ["Participant count", "36", "Active participants", "12", "Funded ratio", "80.0%"],
            ["Participant count  36", "Active participants  12", "Funded ratio  80.0%"],
        ),
        # Blank row before page number and running footer matching metric hints (#1192).
        (
            ["Participant count", "12", "Funded Ratio Summary", "Confidential"],
            ["Participant count", "12", "Funded Ratio Summary", "Confidential"],
        ),
        (
            ["Participant count", "12", "Funded Ratio Summary", "12"],
            ["Participant count", "12", "Funded Ratio Summary", "12"],
        ),
        (
            ["Participant count", "12", "Funded Ratio Summary", "12", "Confidential"],
            ["Participant count", "12", "Funded Ratio Summary", "12", "Confidential"],
        ),
        (
            ["Participant count", "12", "Funded Ratio | 2024"],
            ["Participant count", "12", "Funded Ratio | 2024"],
        ),
        (
            ["Participant count", "12", "Funded Ratio: 2024"],
            ["Participant count", "12", "Funded Ratio: 2024"],
        ),
        (
            ["Participant count", "12", "AAL 2024"],
            ["Participant count", "12", "AAL 2024"],
        ),
        (
            ["Participant count", "12", "Schedule of AAL | 2024"],
            ["Participant count", "12", "Schedule of AAL | 2024"],
        ),
        (
            ["Participant count", "12", "AVA: 2024"],
            ["Participant count", "12", "AVA: 2024"],
        ),
        (
            ["Participant count", "12", "Funded Ratio 12/31/2024"],
            ["Participant count", "12", "Funded Ratio 12/31/2024"],
        ),
        (
            ["Participant count", "12", "Funded Ratio: 12/31/2024"],
            ["Participant count", "12", "Funded Ratio: 12/31/2024"],
        ),
        (
            ["Participant count", "12", "Funded Ratio 06-30-2024"],
            ["Participant count", "12", "Funded Ratio 06-30-2024"],
        ),
        (
            ["Participant count", "12", "Funded Ratio 12th Annual Report"],
            ["Participant count", "12", "Funded Ratio 12th Annual Report"],
        ),
        (
            ["2023", "2024", "Participant count", "12", "Cavanaugh Macdonald Consulting"],
            ["2023  2024", "Participant count", "12", "Cavanaugh Macdonald Consulting"],
        ),
        (
            ["2023", "2024", "Participant count", "12", "Funded Ratio Summary"],
            ["2023  2024", "Participant count", "12", "Funded Ratio Summary"],
        ),
        (
            ["2023", "2024", "Participant count", "12", "Annual report"],
            ["2023  2024", "Participant count", "12", "Annual report"],
        ),
        # Empty split row: page number before prose must not join onto the label (#1181).
        (
            ["Participant count", "12", "Annual report"],
            ["Participant count", "12", "Annual report"],
        ),
        (
            ["2023", "2024", "Participant count", "12"],
            ["2023  2024", "Participant count", "12"],
        ),
        (
            ["2023", "2024", "Participant count", "12", "   "],
            ["2023  2024", "Participant count", "12", "   "],
        ),
        (
            ["2023", "2024", "Participant count", "-", "12", "   "],
            ["2023  2024", "Participant count", "-", "12", "   "],
        ),
        # Placeholder in the first year column must not block a later year's count.
        (
            ["2023", "2024", "Participant count", "-", "120", "12"],
            ["2023  2024", "Participant count  -  120", "12"],
        ),
    ],
)
def test_rejoin_split_rows_never_absorbs_numeric_footer(
    lines: list[str], expected: list[str]
) -> None:
    assert _rejoin_split_label_value_lines(lines) == expected


def test_colon_row_with_numeric_footer_keeps_metric_value() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=_rejoin_split_label_value_lines(["Participant count: 21,408", "12"]),
    )
    assert [(row["label"], row["value"]) for row in rows] == [("Participant count", "21,408")]


def test_single_space_metric_row_not_rejoined_with_following_line() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=_rejoin_split_label_value_lines(["Participant count 21,408", "12", "Annual report"]),
    )
    assert [(row["label"], row["value"]) for row in rows] == [("Participant count", "21,408")]


def test_issue_1192_single_space_qualified_metric_row() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=["Funded ratio - actuarial 80.0%", "Funded Ratio - Page 12"],
    )
    assert [(row["label"], row["value"]) for row in rows] == [("Funded ratio - actuarial", "80.0%")]


def test_issue_1192_earlier_count_before_ambiguous_final_value() -> None:
    assert _rejoin_split_label_value_lines(
        ["Participant count", "36", "Active participants", "12"]
    ) == ["Participant count  36", "Active participants", "12"]


def test_inline_fiscal_year_header_selects_target_year_value() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=_rejoin_split_label_value_lines(
            ["Fiscal year 2024 2023", "Funded ratio", "80.0%", "78.0%"]
        ),
        target_year="2024",
    )
    assert len(rows) == 1
    assert rows[0]["label"] == "Funded ratio"
    assert rows[0]["value"] == "80.0%"


def test_year_shaped_value_lines_do_not_supply_counts_or_funded_ratio_years() -> None:
    rejoined = _rejoin_split_label_value_lines(
        [
            "2023",
            "2024",
            "Participant count",
            "2000",
            "2001",
            "Funded ratio  78.0%  80.0%",
        ]
    )
    assert rejoined[-1] == "Funded ratio  78.0%  80.0%"
    rows = _extract_table_rows(
        page_number=1,
        lines=rejoined,
        target_year="2024",
    )
    assert [row["label"] for row in rows] == ["Funded ratio"]
    assert rows[0]["value"] == ""
    assert rows[0][TABLE_ROW_AMBIGUITY_KEY] == (
        "value columns match the prior table width but have no year headers"
    )


def test_single_space_metric_row_with_bare_year_not_rewritten() -> None:
    """Regression: single-space metric rows with a bare year are not rewritten.

    The year-header branch must not rewrite 'Participant count 2024' to
    'Participant count  2024', because _extract_table_rows then drops that row.
    """
    # Single line with a metric label and a single year value.
    assert _rejoin_split_label_value_lines(["Participant count 2024"]) == ["Participant count 2024"]
    rows = _extract_table_rows(
        page_number=1,
        lines=_rejoin_split_label_value_lines(["Participant count 2024"]),
    )
    assert [(row["label"], row["value"]) for row in rows] == [("Participant count", "2024")]
    # Two-line case: the bare year row followed by a footer line.
    # The 2024 must not be absorbed into a following split row, and the 12 must stay separate.
    assert _rejoin_split_label_value_lines(["Participant count 2024", "12"]) == [
        "Participant count 2024",
        "12",
    ]
    rows = _extract_table_rows(
        page_number=1,
        lines=_rejoin_split_label_value_lines(["Participant count 2024", "12"]),
    )
    assert [(row["label"], row["value"]) for row in rows] == [("Participant count", "2024")]


def _build_pypdf_split_actuarial_pdf(
    participant_count_cell: str | None,
    *,
    footer: str = "12",
    include_footer: bool = True,
    trailing_prose: str | None = None,
) -> bytes:
    """In-memory actuarial table PDF: label at x=60, values at x=330, footer page number below."""
    rows = (
        ("Funded ratio", "80.0%"),
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    ops = [
        "1 0 0 1 0 0 cm  BT /F1 12 Tf 14.4 TL ET",
        "BT /F1 11 Tf 13.2 TL ET",
    ]
    y_coordinate = 710
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* ET")
        y_coordinate -= 20
    if participant_count_cell == "-":
        # pypdf can merge placeholder dash onto the label line instead of a separate value cell.
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Participant count -) Tj T* ET")
    else:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Participant count) Tj T* ET")
        if participant_count_cell is not None:
            ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({participant_count_cell}) Tj T* ET")
    if include_footer:
        ops.append(f"BT 1 0 0 1 300 50 Tm ({footer}) Tj T* ET")
    if trailing_prose is not None:
        ops.append(f"BT 1 0 0 1 60 40 Tm ({trailing_prose}) Tj T* ET")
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def _parse_split_actuarial_pdf(participant_count_cell: str | None) -> PDFParserResult:
    payload = replace(
        _base_input(pdf_bytes=_build_pypdf_split_actuarial_pdf(participant_count_cell)),
        plan_period="FY2024",
    )
    return parse_pdf_to_funded_input(payload)


def test_participant_count_footer_blank_placeholder_skips_page_number() -> None:
    """Regression: blank participant count must not absorb the trailing page number."""
    parsed = _parse_split_actuarial_pdf("-")
    assert "participant_count" in parsed.missing_metrics
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    participant_rows = [
        row for row in parsed.raw.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []

    with patch(
        "pension_data.parser.pdf_pipeline._rejoin_split_label_value_lines",
        side_effect=lambda lines, **_kwargs: list(lines),
    ):
        without_rejoin = _parse_split_actuarial_pdf("-")
    assert "participant_count" in without_rejoin.missing_metrics
    assert without_rejoin.escalation_required is True


@pytest.mark.parametrize(
    ("footer", "first_value", "column_count", "is_last_line", "expected_footer"),
    [
        # Gemini advisory (#1181): blank participant row must not absorb a trailing page number.
        ("12", "", 1, True, True),
        ("12", "", 1, False, False),
        ("12", "-", 1, True, True),
        # Genuine small counts stay values when not on the page's last line.
        ("12", "12", 1, False, False),
    ],
)
def test_issue_1181_split_footer_line_classifies_page_number(
    footer: str,
    first_value: str,
    column_count: int,
    is_last_line: bool,
    expected_footer: bool,
) -> None:
    assert (
        _is_split_footer_line(
            footer,
            first_value=first_value,
            is_last_line=is_last_line,
            column_count=column_count,
        )
        is expected_footer
    )


@pytest.mark.parametrize("participant_count_cell", ("-", "", None, "   "))
@pytest.mark.parametrize("trailing_prose", [None, "Annual report"])
def test_issue_1181_reported_cases_blank_participant_footer_escalates(
    participant_count_cell: str | None,
    trailing_prose: str | None,
) -> None:
    """Gemini advisory (#1181) on #1178 merge ``ffdadb9``: reported cases must escalate.

    A blank or placeholder participant count plus a page-number footer must not parse as
    ``participant_count``=12 without escalation, including when page-level prose follows
    the footer (so the footer line is not the last extracted line).
    """
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_split_actuarial_pdf(
                participant_count_cell,
                trailing_prose=trailing_prose,
            )
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert "participant_count" in parsed.missing_metrics
    assert parsed.escalation_required is True
    assert parsed.escalation is not None
    assert parsed.escalation.reason == "parser_fallback_exhaustion"
    assert any(flag.startswith("missing_required_metrics:") for flag in parsed.actionable_flags)


def test_issue_1181_blank_placeholder_footer_before_prose_not_absorbed() -> None:
    """Regression (#1181): prose below the page number must not disable footer detection."""
    assert _rejoin_split_label_value_lines(["Participant count -", "12", "Annual report"]) == [
        "Participant count -",
        "12",
        "Annual report",
    ]


def test_issue_1181_footer_rejoin_regression_avoids_silent_false_complete() -> None:
    """Regression: footer absorption must not clear missing participant_count without escalation.

    Before #1178, rejoin turned ``Participant count -`` plus a trailing ``12`` footer into a
    single row that still mapped to ``participant_count``=12, so the fallback ladder completed
    with ``escalation_required`` false. Current ``_rejoin_split_label_value_lines`` keeps the
    placeholder row separate from the footer (see ``_split_label_line_has_blank_value``).
    """
    with patch(
        "pension_data.parser.pdf_pipeline._is_split_footer_line",
        return_value=False,
    ):
        regressed = _parse_split_actuarial_pdf("-")
    assert regressed.missing_metrics == ()
    assert regressed.escalation_required is False

    parsed = _parse_split_actuarial_pdf("-")
    assert "participant_count" in parsed.missing_metrics
    assert parsed.escalation_required is True


def test_split_short_formatted_value_before_prose_rejoins() -> None:
    """Regression: percent/currency values must not be misclassified as footers via length heuristics."""
    assert _rejoin_split_label_value_lines(["Discount rate", "8%", "Annual report"]) == [
        "Discount rate  8%",
        "Annual report",
    ]


def test_genuine_split_count_two_twelves_not_dropped() -> None:
    # The elif in the rejoin loop preserves the first 12 when the next line is also numeric.
    assert _rejoin_split_label_value_lines(["Participant count", "12", "12"]) == [
        "Participant count  12",
        "12",
    ]


def _build_pypdf_split_count_before_metric_pdf(participant_count: str = "36") -> bytes:
    """Actuarial table with split participant count immediately above a following metric row."""
    rows = (
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    ops = [
        "1 0 0 1 0 0 cm  BT /F1 12 Tf 14.4 TL ET",
        "BT /F1 11 Tf 13.2 TL ET",
    ]
    y_coordinate = 710
    ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Funded ratio) Tj T* ET")
    ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm (80.0%) Tj T* ET")
    y_coordinate -= 20
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* ET")
        y_coordinate -= 20
    ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Participant count) Tj T* ET")
    ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({participant_count}) Tj T* ET")
    y_coordinate -= 20
    ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Funded ratio) Tj T* ET")
    ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm (80.0%) Tj T* ET")
    ops.append("BT 1 0 0 1 300 50 Tm (12) Tj T* ET")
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def test_split_count_before_metric_row_preserves_genuine_count() -> None:
    """Regression (#1181): a split count before the next metric row must survive rejoin."""
    payload = replace(
        _base_input(pdf_bytes=_build_pypdf_split_count_before_metric_pdf("36")),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-count-before-metric",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(36)


def _build_pypdf_blank_participant_footer_before_funded_ratio_pdf(
    participant_count_cell: str | None = None,
    *,
    footer: str = "12",
    funded_ratio_y: int = 710,
) -> bytes:
    """In-memory PDF: blank Participant count, footer ``12``, Funded ratio serialized after footer."""
    rows = (
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    ops = [
        "1 0 0 1 0 0 cm  BT /F1 12 Tf 14.4 TL ET",
        "BT /F1 11 Tf 13.2 TL ET",
    ]
    y_coordinate = 690
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* ET")
        y_coordinate -= 20
    ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Participant count) Tj T* ET")
    if participant_count_cell is not None:
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({participant_count_cell}) Tj T* ET")
    ops.append(f"BT 1 0 0 1 300 50 Tm ({footer}) Tj T* ET")
    ops.append(f"BT 1 0 0 1 60 {funded_ratio_y} Tm (Funded ratio) Tj T* ET")
    ops.append(f"BT 1 0 0 1 330 {funded_ratio_y} Tm (80.0%) Tj T* ET")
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


@pytest.mark.parametrize("participant_count_cell", [None, "", "   "])
@pytest.mark.parametrize("funded_ratio_y", [710, 570])
def test_issue_1191_blank_participant_footer_before_serialized_metric_escalates(
    participant_count_cell: str | None,
    funded_ratio_y: int,
) -> None:
    """Regression (#1191): blank Participant count must not absorb footer ``12`` before Funded ratio."""
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_blank_participant_footer_before_funded_ratio_pdf(
                participant_count_cell,
                funded_ratio_y=funded_ratio_y,
            )
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ("participant_count",)
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="blank-participant-footer-before-metric",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []
    funded = next(fact for fact in facts if fact.metric_name == "funded_ratio")
    assert funded.normalized_value == pytest.approx(0.80)


def test_issue_1191_line_positions_distinguish_footer_from_same_row_count() -> None:
    """Unit (#1191): visual row coordinates separate a footer from a genuine split count."""
    # Blank Participant count at y=590, footer 12 at y=50, Funded ratio serialized after footer.
    footer_lines = ["Participant count", "12", "Funded ratio", "80.0%"]
    footer_positions = [
        _LineRowPosition(row_coord=590.0, font_height=11.0),
        _LineRowPosition(row_coord=50.0, font_height=11.0),
        _LineRowPosition(row_coord=710.0, font_height=11.0),
        _LineRowPosition(row_coord=710.0, font_height=11.0),
    ]
    assert _rejoin_split_label_value_lines(footer_lines, line_positions=footer_positions) == [
        "Participant count",
        "12",
        "Funded ratio  80.0%",
    ]

    # Genuine same-row split count (y=590 for both label and value) before Funded ratio.
    genuine_positions = [
        _LineRowPosition(row_coord=590.0, font_height=11.0),
        _LineRowPosition(row_coord=590.0, font_height=11.0),
        _LineRowPosition(row_coord=570.0, font_height=11.0),
        _LineRowPosition(row_coord=570.0, font_height=11.0),
    ]
    assert _rejoin_split_label_value_lines(footer_lines, line_positions=genuine_positions) == [
        "Participant count  12",
        "Funded ratio  80.0%",
    ]

    # Multi-year table with blank Participant count, footer 12, and Funded ratio after footer.
    multi_year_lines = ["2024", "2023", "Participant count", "12", "Funded ratio", "80.0%", "78.0%"]
    multi_year_positions = [
        _LineRowPosition(row_coord=730.0, font_height=11.0),
        _LineRowPosition(row_coord=730.0, font_height=11.0),
        _LineRowPosition(row_coord=590.0, font_height=11.0),
        _LineRowPosition(row_coord=50.0, font_height=11.0),
        _LineRowPosition(row_coord=710.0, font_height=11.0),
        _LineRowPosition(row_coord=710.0, font_height=11.0),
        _LineRowPosition(row_coord=710.0, font_height=11.0),
    ]
    assert _rejoin_split_label_value_lines(
        multi_year_lines, line_positions=multi_year_positions
    ) == [
        "2024  2023",
        "Participant count",
        "12",
        "Funded ratio  80.0%  78.0%",
    ]


def test_issue_1185_same_row_last_line_requires_both_positions() -> None:
    """Missing row coordinates must not bypass last-line footer detection (#1185)."""
    lines = ["Participant count", "12"]
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[_LineRowPosition(row_coord=590.0, font_height=11.0), None],
    ) == ["Participant count", "12"]


def test_issue_1200_close_footer_below_empty_row_does_not_bypass_footer_detection() -> None:
    """Regression (#1200): a footer below an empty row (e.g. y=57 vs y=50) is not same-row."""
    lines = ["Participant count", "12"]
    # Same 11pt font with label at y=57 and page footer 12 at y=50 (dy=7pt).
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[
            _LineRowPosition(row_coord=57.0, font_height=11.0),
            _LineRowPosition(row_coord=50.0, font_height=11.0),
        ],
    ) == ["Participant count", "12"]
    # Smaller 8pt footer font at y=50 below 11pt label at y=57 (dy=7pt).
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[
            _LineRowPosition(row_coord=57.0, font_height=11.0),
            _LineRowPosition(row_coord=50.0, font_height=8.0),
        ],
    ) == ["Participant count", "12"]
    # Tight 6pt drop below an 11pt label to an 8pt footer still does not bypass last-line detection.
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[
            _LineRowPosition(row_coord=56.0, font_height=11.0),
            _LineRowPosition(row_coord=50.0, font_height=8.0),
        ],
    ) == ["Participant count", "12"]
    # True same-row values (exact baseline or minor 1pt jitter) still rejoin (#1185).
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[
            _LineRowPosition(row_coord=590.0, font_height=11.0),
            _LineRowPosition(row_coord=590.0, font_height=11.0),
        ],
    ) == ["Participant count  12"]
    assert _rejoin_split_label_value_lines(
        lines,
        line_positions=[
            _LineRowPosition(row_coord=590.0, font_height=11.0),
            _LineRowPosition(row_coord=591.0, font_height=11.0),
        ],
    ) == ["Participant count  12"]


def test_issue_1200_same_row_baseline_offsets_do_not_misclassify_as_footer() -> None:
    """Ordinary 3-5pt same-row baseline offsets stay same-row on last, non-last, and multi-year rows."""
    lines = ["Participant count", "12"]
    for candidate_y, candidate_font in (
        (587.0, 11.0),
        (593.0, 8.0),
        (586.0, 8.0),
        (595.0, 8.0),
        (585.0, 11.0),
    ):
        assert _rejoin_split_label_value_lines(
            lines,
            line_positions=[
                _LineRowPosition(row_coord=590.0, font_height=11.0),
                _LineRowPosition(row_coord=candidate_y, font_height=candidate_font),
            ],
        ) == ["Participant count  12"]

    assert _rejoin_split_label_value_lines(
        ["Participant count", "12"],
        line_positions=[
            _LineRowPosition(row_coord=590.0, font_height=8.0),
            _LineRowPosition(row_coord=585.0, font_height=8.0),
        ],
    ) == ["Participant count  12"]

    # Non-last-line and multi-year second-column cells with 3-5pt baseline offsets must not be
    # misclassified as different-row footers.
    non_last_lines = ["Participant count", "12", "Funded ratio", "80.0%"]
    for candidate_y, candidate_font in ((587.0, 11.0), (586.0, 8.0), (595.0, 8.0), (585.0, 11.0)):
        assert _rejoin_split_label_value_lines(
            non_last_lines,
            line_positions=[
                _LineRowPosition(row_coord=590.0, font_height=11.0),
                _LineRowPosition(row_coord=candidate_y, font_height=candidate_font),
                _LineRowPosition(row_coord=570.0, font_height=11.0),
                _LineRowPosition(row_coord=570.0, font_height=11.0),
            ],
        ) == ["Participant count  12", "Funded ratio  80.0%"]

    multi_year_lines = [
        "2024",
        "2023",
        "Participant count",
        "15",
        "12",
        "Funded ratio",
        "80.0%",
        "78.0%",
    ]
    for second_col_y, second_col_font in ((587.0, 11.0), (586.0, 8.0), (595.0, 8.0), (585.0, 11.0)):
        assert _rejoin_split_label_value_lines(
            multi_year_lines,
            line_positions=[
                _LineRowPosition(row_coord=610.0, font_height=11.0),
                _LineRowPosition(row_coord=610.0, font_height=11.0),
                _LineRowPosition(row_coord=590.0, font_height=11.0),
                _LineRowPosition(row_coord=590.0, font_height=11.0),
                _LineRowPosition(row_coord=second_col_y, font_height=second_col_font),
                _LineRowPosition(row_coord=570.0, font_height=11.0),
                _LineRowPosition(row_coord=570.0, font_height=11.0),
                _LineRowPosition(row_coord=570.0, font_height=11.0),
            ],
        ) == ["2024  2023", "Participant count  15  12", "Funded ratio  80.0%  78.0%"]


def test_issue_1191_doc_lineage_stage_aligns_pypdf_row_positions() -> None:
    """Regression (#1191): doc_lineage stage also avoids absorbing footer ``12`` before Funded ratio."""
    pdf_bytes = _build_pypdf_blank_participant_footer_before_funded_ratio_pdf(None)
    extracted_lines = tuple(
        (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    )
    document = DocLineagePages(
        page_lines=((1, extracted_lines),),
        pages_recognized=1,
        pages_unreadable=0,
    )
    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    with patch("pension_data.parser.doc_lineage_backend.extract", return_value=document):
        stage_output, unreadable = _build_doc_lineage_stage(payload)
    assert unreadable == 0
    participant_rows = [
        row for row in stage_output.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    funded_rows = [
        row for row in stage_output.table_rows if "funded ratio" in row.get("label", "").lower()
    ]
    assert len(funded_rows) == 1
    assert funded_rows[0]["value"] == "80.0%"


def test_issue_1191_doc_lineage_stage_aligns_positions_when_blank_lines_stripped() -> None:
    """Regression (#1191): doc_lineage dropping blank whitespace lines still aligns row positions."""
    # Add a blank-space line above the table (like real ACFR PDFs) so pypdf emits a blank line
    # that doc_lineage strips from span.text_lines.
    ops = [
        "1 0 0 1 0 0 cm  BT /F1 11 Tf 13.2 TL ET",
        "BT 1 0 0 1 60 750 Tm ( ) Tj T* ET",
        "BT 1 0 0 1 60 690 Tm (Actuarial accrued liability) Tj T* ET",
        "BT 1 0 0 1 330 690 Tm ($612,345) Tj T* ET",
        "BT 1 0 0 1 60 670 Tm (Actuarial value of assets) Tj T* ET",
        "BT 1 0 0 1 330 670 Tm ($489,876) Tj T* ET",
        "BT 1 0 0 1 60 650 Tm (Discount rate) Tj T* ET",
        "BT 1 0 0 1 330 650 Tm (6.75%) Tj T* ET",
        "BT 1 0 0 1 60 630 Tm (Employer contribution rate) Tj T* ET",
        "BT 1 0 0 1 330 630 Tm (14.2%) Tj T* ET",
        "BT 1 0 0 1 60 610 Tm (Employee contribution rate) Tj T* ET",
        "BT 1 0 0 1 330 610 Tm (7.5%) Tj T* ET",
        "BT 1 0 0 1 60 590 Tm (Participant count) Tj T* ET",
        "BT 1 0 0 1 300 50 Tm (12) Tj T* ET",
        "BT 1 0 0 1 60 710 Tm (Funded ratio) Tj T* ET",
        "BT 1 0 0 1 330 710 Tm (80.0%) Tj T* ET",
    ]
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    pdf_bytes = buffer.getvalue()

    raw_pypdf_lines = (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    assert any(not line.strip() for line in raw_pypdf_lines)
    non_empty_lines = tuple(line for line in raw_pypdf_lines if line.strip())
    document = DocLineagePages(
        page_lines=((1, non_empty_lines),),
        pages_recognized=1,
        pages_unreadable=0,
    )
    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    with patch("pension_data.parser.doc_lineage_backend.extract", return_value=document):
        stage_output, unreadable = _build_doc_lineage_stage(payload)
    assert unreadable == 0
    participant_rows = [
        row for row in stage_output.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    funded_rows = [
        row for row in stage_output.table_rows if "funded ratio" in row.get("label", "").lower()
    ]
    assert len(funded_rows) == 1
    assert funded_rows[0]["value"] == "80.0%"


def test_issue_1191_perpendicular_orientations_never_share_visual_row() -> None:
    """Regression (#1191): rotated label at x=50 must not match upright footer at y=50."""
    # Rotated 90-degree table with Participant count at x=50, upright footer 12 at y=50.
    ops = [
        "1 0 0 1 0 0 cm  BT /F1 11 Tf 13.2 TL ET",
        "BT 0 1 -1 0 150 60 Tm (Actuarial accrued liability) Tj T* ET",
        "BT 0 1 -1 0 150 330 Tm ($612,345) Tj T* ET",
        "BT 0 1 -1 0 130 60 Tm (Actuarial value of assets) Tj T* ET",
        "BT 0 1 -1 0 130 330 Tm ($489,876) Tj T* ET",
        "BT 0 1 -1 0 110 60 Tm (Discount rate) Tj T* ET",
        "BT 0 1 -1 0 110 330 Tm (6.75%) Tj T* ET",
        "BT 0 1 -1 0 90 60 Tm (Employer contribution rate) Tj T* ET",
        "BT 0 1 -1 0 90 330 Tm (14.2%) Tj T* ET",
        "BT 0 1 -1 0 70 60 Tm (Employee contribution rate) Tj T* ET",
        "BT 0 1 -1 0 70 330 Tm (7.5%) Tj T* ET",
        "BT 0 1 -1 0 50 60 Tm (Participant count) Tj T* ET",
        "BT 1 0 0 1 300 50 Tm (12) Tj T* ET",
        "BT 0 1 -1 0 170 60 Tm (Funded ratio) Tj T* ET",
        "BT 0 1 -1 0 170 330 Tm (80.0%) Tj T* ET",
    ]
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    payload = replace(_base_input(pdf_bytes=buffer.getvalue()), plan_period="FY2024")
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ("participant_count",)
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="rotated-table-upright-footer",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []


def test_issue_1187_participant_count_twelve_before_page_twelve_footer() -> None:
    """Regression (#1187): genuine split count before a ``Page N`` footer must not be dropped."""
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_split_actuarial_pdf("12", footer="Page 12"),
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-page-footer",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12)


def test_participant_count_footer_genuine_split_row_still_emits_twelve() -> None:
    """Regression: a real split-row count of 12 must survive when the footer is also 12."""
    parsed = _parse_split_actuarial_pdf("12")
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12)


def test_issue_1185_unnumbered_page_split_participant_count_twelve() -> None:
    """Regression (#1185): last-line split count 12 without a page footer must not be dropped."""
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_split_actuarial_pdf(
                "12",
                include_footer=False,
            ),
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-unnumbered",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12)


def _build_pypdf_close_footer_below_empty_participant_pdf(
    *,
    footer_font_size: int = 8,
    force_line_break: bool = False,
) -> bytes:
    """In-memory PDF with empty Participant count at y=57 (11pt) and footer 12 at y=50."""
    rows = (
        ("Funded ratio", "80.0%"),
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    ops = ["1 0 0 1 0 0 cm  BT /F1 11 Tf 13.2 TL ET"]
    y_coordinate = 710
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj ET")
        y_coordinate -= 20
    # Empty Participant count row at y=57 (11pt) above printed page number 12 at y=50.
    line_break = " 0 -13.2 Td () Tj" if force_line_break else ""
    ops.append(f"BT /F1 11 Tf 1 0 0 1 60 57 Tm (Participant count) Tj{line_break} ET")
    ops.append(f"BT /F1 {footer_font_size} Tf 1 0 0 1 300 50 Tm (12) Tj ET")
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def test_issue_1200_empty_participant_row_above_close_footer_escalates() -> None:
    """Regression (#1200): empty Participant count at y=57 must not absorb footer 12 at y=50."""
    pdf_bytes = _build_pypdf_close_footer_below_empty_participant_pdf(
        footer_font_size=8,
        force_line_break=False,
    )

    extracted_lines = (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    assert extracted_lines[-2:] == ["Participant count", "12"]

    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ("participant_count",)
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    participant_rows = [
        row for row in parsed.raw.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-close-footer",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []


def test_issue_1200_empty_participant_row_above_same_font_close_footer_escalates() -> None:
    """Regression (#1200): 11pt footer 12 at y=50 below empty 11pt Participant count at y=57 escalates."""
    pdf_bytes = _build_pypdf_close_footer_below_empty_participant_pdf(
        footer_font_size=11,
        force_line_break=True,
    )

    extracted_lines = (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    assert [line.strip() for line in extracted_lines[-2:]] == ["Participant count", "12"]

    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ("participant_count",)
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    participant_rows = [
        row for row in parsed.raw.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-same-font-close-footer",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []


def test_issue_1200_doc_lineage_stage_close_footer_skips_footer() -> None:
    """Regression (#1200): doc_lineage stage also skips close footer 12 at y=50 below y=57."""
    pdf_bytes = _build_pypdf_close_footer_below_empty_participant_pdf(
        footer_font_size=8,
        force_line_break=False,
    )
    extracted_lines = tuple(
        (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    )
    document = DocLineagePages(
        page_lines=((1, extracted_lines),),
        pages_recognized=1,
        pages_unreadable=0,
    )
    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    with patch("pension_data.parser.doc_lineage_backend.extract", return_value=document):
        stage_output, unreadable = _build_doc_lineage_stage(payload)
    assert unreadable == 0
    participant_rows = [
        row for row in stage_output.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []


@pytest.mark.parametrize("include_following_metric", [False, True])
def test_issue_1200_same_row_mixed_font_baseline_offset_preserves_participant_count(
    include_following_metric: bool,
) -> None:
    """Same-row 11pt label + 8pt value with 4pt baseline offset must not be dropped as footer."""
    rows = (
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    ops = ["1 0 0 1 0 0 cm  BT /F1 11 Tf 13.2 TL ET"]
    y_coordinate = 710
    if not include_following_metric:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm (Funded ratio) Tj ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm (80.0%) Tj ET")
        y_coordinate -= 20
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj ET")
        y_coordinate -= 20
    # 11pt label at y_coordinate paired with split 8pt value shifted by 4pt on the same visual row.
    ops.append(
        f"BT /F1 11 Tf 1 0 0 1 60 {y_coordinate} Tm (Participant count) Tj 0 -13.2 Td () Tj ET"
    )
    ops.append(f"BT /F1 8 Tf 1 0 0 1 330 {y_coordinate - 4} Tm (12) Tj ET")
    if include_following_metric:
        y_coordinate -= 20
        ops.append(f"BT /F1 11 Tf 1 0 0 1 60 {y_coordinate} Tm (Funded ratio) Tj ET")
        ops.append(f"BT /F1 11 Tf 1 0 0 1 330 {y_coordinate} Tm (80.0%) Tj ET")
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    pdf_bytes = buffer.getvalue()

    extracted_lines = (PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or "").splitlines()
    participant_index = extracted_lines.index("Participant count")
    assert extracted_lines[participant_index : participant_index + 2] == ["Participant count", "12"]

    payload = replace(_base_input(pdf_bytes=pdf_bytes), plan_period="FY2024")
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-mixed-font-offset",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12)


@pytest.mark.parametrize("trailing_prose", [None, "Annual report"])
def test_issue_1181_empty_participant_row_footer_before_prose_escalates(
    trailing_prose: str | None,
) -> None:
    """Gemini advisory (#1181): missing split-row value must not absorb a page footer before prose."""
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_split_actuarial_pdf(None, trailing_prose=trailing_prose),
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert "participant_count" in parsed.missing_metrics
    assert parsed.escalation_required is True


@pytest.mark.parametrize(
    "running_footer",
    [
        "Cavanaugh Macdonald Consulting",
        "Report available online",
        "Funded Ratio Summary",
        "Funded Ratio Report 2024",
        "Funded Ratio - Page 12",
        "Funded Ratio 2024",
        "AAL 2024",
        "AVA 2024",
        "Schedule of AAL | 2024",
        "Actuarial Value of Assets 2024",
        "Funded Ratio 12/31/2024",
        "Actuarial Value of Assets 6/30/2024",
        "Funded Ratio 12th Annual Report",
    ],
)
def test_issue_1192_blank_participant_row_with_page_number_and_running_footer_escalates(
    running_footer: str,
) -> None:
    """Regression (#1192): running footers must not cause blank participant rows to absorb page 12.

    Substrings like ``ava`` (``Cavanaugh``, ``available``) and report footers mentioning
    ``Funded Ratio`` (with or without a year) must not bypass footer detection in
    ``_rejoin_split_label_value_lines``.
    """
    assert _rejoin_split_label_value_lines(["Participant count", "12", running_footer]) == [
        "Participant count",
        "12",
        running_footer,
    ]
    payload = replace(
        _base_input(
            pdf_bytes=_build_pypdf_split_actuarial_pdf(
                None,
                footer="12",
                trailing_prose=running_footer,
            ),
        ),
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert "participant_count" in parsed.missing_metrics
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    participant_rows = [
        row for row in parsed.raw.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial-running-footer",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []


@pytest.mark.parametrize("empty_cell", ["", "   ", None])
def test_empty_participant_count_with_numeric_footer(empty_cell: str | None) -> None:
    """Regression (#1180): an empty participant count cell without a placeholder must not absorb footer 12."""
    parsed = _parse_split_actuarial_pdf(empty_cell)
    assert parsed.missing_metrics == ("participant_count",)
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    participant_rows = [
        row for row in parsed.raw.table_rows if "participant" in row.get("label", "").lower()
    ]
    assert participant_rows == []
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-actuarial",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == "participant_count"] == []


def _build_two_year_split_pdf_with_non_metric_row() -> bytes:
    """Descending ``2024 | 2023`` table (label x=40, FY2024 x=400, FY2023 x=500).

    Modeled on ``multi_column_wide_spacing.pdf`` with one non-metric ``Covered payroll`` row
    above the remaining metric rows; pypdf 6.x plain extraction splits every cell onto its
    own line.
    """
    rows = (
        ("Funded ratio", "80.0%", "78.0%"),
        ("Covered payroll", "$100,000", "$95,000"),
        ("Actuarial accrued liability", "$612,345", "$600,100"),
        ("Actuarial value of assets", "$489,876", "$470,200"),
        ("Discount rate", "6.75%", "7.00%"),
        ("Employer contribution rate", "14.2%", "13.9%"),
        ("Employee contribution rate", "7.5%", "7.25%"),
        ("Participant count", "21,408", "20,950"),
    )
    ops = ["BT /F1 11 Tf 13.2 TL ET"]
    ops.append("BT 1 0 0 1 400 730 Tm (2024) Tj T* ET")
    ops.append("BT 1 0 0 1 500 730 Tm (2023) Tj T* ET")
    y_coordinate = 710
    for label, fy2024, fy2023 in rows:
        ops.append(f"BT 1 0 0 1 40 {y_coordinate} Tm ({label}) Tj T* ET")
        ops.append(f"BT 1 0 0 1 400 {y_coordinate} Tm ({fy2024}) Tj T* ET")
        ops.append(f"BT 1 0 0 1 500 {y_coordinate} Tm ({fy2023}) Tj T* ET")
        y_coordinate -= 20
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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


@pytest.mark.parametrize(
    "parser_backend",
    [
        "legacy",
        pytest.param(
            "doc-lineage",
            marks=pytest.mark.skipif(not _DOC_LINEAGE_INSTALLED, reason="doc_lineage extra"),
        ),
    ],
)
def test_split_non_metric_row_keeps_descending_year_headers(
    parser_backend: Literal["doc-lineage", "legacy"],
) -> None:
    """Regression (#1177): a split non-metric row must not drop the year headers.

    Before the fix, ``Covered payroll`` stayed split, the year headers were cleared, and every
    metric row below it took the rightmost (FY2023) value as FY2024 with no escalation.
    """
    payload = replace(
        _base_input(pdf_bytes=_build_two_year_split_pdf_with_non_metric_row()),
        default_money_unit_scale="thousand_usd",
        parser_backend=parser_backend,
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="split-two-year",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    by_metric = {fact.metric_name: fact.normalized_value for fact in facts}
    assert by_metric["funded_ratio"] == pytest.approx(0.80)
    assert by_metric["aal_usd"] == pytest.approx(612_345_000)
    assert by_metric["ava_usd"] == pytest.approx(489_876_000)
    assert by_metric["discount_rate"] == pytest.approx(0.0675)
    assert by_metric["employer_contribution_rate"] == pytest.approx(0.142)
    assert by_metric["employee_contribution_rate"] == pytest.approx(0.075)
    assert by_metric["participant_count"] == pytest.approx(21_408)


@pytest.mark.parametrize(
    "heading",
    [
        "Comparison of 2023 and 2024",
        "For the years ended 2023 and 2024",
        "2023 Annual Report 2024",
    ],
)
def test_prose_heading_with_two_years_is_not_a_year_header(heading: str) -> None:
    """Regression (#1177): prose mentioning two years must not become a column header."""
    rejoined = _rejoin_split_label_value_lines(
        [heading, "Funded ratio", "80.0%", "Participant count", "21,408"]
    )
    assert rejoined == [heading, "Funded ratio  80.0%", "Participant count  21,408"]
    rows = _extract_table_rows(page_number=1, lines=rejoined, target_year="2024")
    assert [(row["label"], row["value"]) for row in rows] == [
        ("Funded ratio", "80.0%"),
        ("Participant count", "21,408"),
    ]


@pytest.mark.parametrize("header", ["2024 | 2023", "Fiscal year | 2024 | 2023"])
def test_pipe_delimited_year_header_keeps_split_row_columns(header: str) -> None:
    """Regression (#1179 review): a pipe-delimited year header still sets two columns."""
    rejoined = _rejoin_split_label_value_lines(
        [header, "Funded ratio", "80.0%", "78.0%", "Participant count", "21,408", "20,950"]
    )
    assert rejoined == [
        header,
        "Funded ratio  80.0%  78.0%",
        "Participant count  21,408  20,950",
    ]
    rows = _extract_table_rows(page_number=1, lines=rejoined, target_year="2023")
    assert [(row["label"], row["value"]) for row in rows] == [
        ("Funded ratio", "78.0%"),
        ("Participant count", "20,950"),
    ]


@pytest.mark.parametrize(
    ("lines", "expected"),
    [
        # A small second-year count in the middle of the page is a value, not a footer.
        (
            ["2024", "2023", "Participant count", "980", "975", "Funded ratio", "80.0%", "78.0%"],
            ["2024  2023", "Participant count  980  975", "Funded ratio  80.0%  78.0%"],
        ),
        # The rejoined non-metric row does not take a trailing page number.
        (
            ["2024", "2023", "Covered payroll", "$100,000", "12"],
            ["2024  2023", "Covered payroll  $100,000", "12"],
        ),
        # Without multi-year headers a non-metric label is left as it was.
        (
            ["Covered payroll", "$100,000"],
            ["Covered payroll", "$100,000"],
        ),
    ],
)
def test_split_rows_keep_small_values_and_skip_footers(
    lines: list[str], expected: list[str]
) -> None:
    assert _rejoin_split_label_value_lines(lines) == expected


def _build_pypdf_split_running_footer_pdf(
    *,
    footer_title: str,
    footer_page_number: str,
    two_page: bool,
    omit_label: str | None = None,
    participant_count_value: str = "21,408",
    include_footer: bool = True,
) -> bytes:
    """In-memory PDF with split table rows and a same-baseline two-part running footer.

    Uses ``Tj T* () Tj`` so both pypdf 6.x and 7.x split the left-aligned label (x=60)
    and right-aligned value/page number (x=330 for table cells, x=540 for the footer at y=50)
    onto separate extracted lines with identical visual ``row_coord``.
    """
    rows = (
        ("Funded ratio", "80.0%"),
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
        ("Participant count", participant_count_value),
    )
    page1_ops = ["1 0 0 1 0 0 cm BT /F1 11 Tf 13.2 TL ET"]
    y_coordinate = 710
    for label, value in rows:
        if label == omit_label:
            continue
        page1_ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* () Tj ET")
        page1_ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* () Tj ET")
        y_coordinate -= 20

    footer_ops = [
        f"BT 1 0 0 1 60 50 Tm ({footer_title}) Tj T* () Tj ET",
        f"BT 1 0 0 1 540 50 Tm ({footer_page_number}) Tj T* () Tj ET",
    ]
    if two_page:
        page2_ops = [
            "1 0 0 1 0 0 cm BT /F1 11 Tf 13.2 TL ET",
            "BT 1 0 0 1 60 700 Tm (Notes to Financial Statements) Tj T* () Tj ET",
            *(footer_ops if include_footer else ()),
        ]
        pages_ops = [page1_ops, page2_ops]
    else:
        if include_footer:
            page1_ops.extend(footer_ops)
        pages_ops = [page1_ops]

    writer = PdfWriter()
    for ops in pages_ops:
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
        stream = DecodedStreamObject()
        stream.set_data("\n".join(ops).encode("latin-1"))
        page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


_ISSUE_1201_FOOTER_CASES = (
    ("Schedule of Active Participants", "125", "Participant count", "participant_count", 21_408.0),
    ("Funded Ratio Summary", "82", "Funded ratio", "funded_ratio", 0.80),
    (
        "Schedule of Actuarial Accrued Liability",
        "12",
        "Actuarial accrued liability",
        "aal_usd",
        612_345.0,
    ),
    (
        "Schedule of Actuarial Value of Assets",
        "12",
        "Actuarial value of assets",
        "ava_usd",
        489_876.0,
    ),
)


@pytest.mark.parametrize(
    ("footer_title", "footer_page_number", "_omit_label", "metric_name", "expected_value"),
    _ISSUE_1201_FOOTER_CASES,
)
@pytest.mark.parametrize(
    "parser_backend",
    [
        "auto",
        "legacy",
        pytest.param(
            "doc-lineage",
            marks=pytest.mark.skipif(not _DOC_LINEAGE_INSTALLED, reason="doc_lineage extra"),
        ),
    ],
)
def test_issue_1201_two_page_running_footer_preserves_page_one_metrics(
    footer_title: str,
    footer_page_number: str,
    _omit_label: str,
    metric_name: str,
    expected_value: float,
    parser_backend: Literal["auto", "doc-lineage", "legacy"],
) -> None:
    """Regression (#1201): page-2 same-row running footer must not overwrite page-1 metrics."""
    pdf_bytes = _build_pypdf_split_running_footer_pdf(
        footer_title=footer_title,
        footer_page_number=footer_page_number,
        two_page=True,
    )
    payload = replace(
        _base_input(pdf_bytes=pdf_bytes),
        default_money_unit_scale="usd",
        parser_backend=parser_backend,
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="issue-1201-two-page",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    by_metric = {fact.metric_name: fact.normalized_value for fact in facts}
    assert by_metric[metric_name] == pytest.approx(expected_value)
    assert by_metric["participant_count"] == pytest.approx(21_408.0)
    assert by_metric["funded_ratio"] == pytest.approx(0.80)
    assert by_metric["aal_usd"] == pytest.approx(612_345.0)
    assert by_metric["ava_usd"] == pytest.approx(489_876.0)


@pytest.mark.parametrize(
    ("footer_title", "footer_page_number", "omit_label", "metric_name", "_expected_value"),
    _ISSUE_1201_FOOTER_CASES,
)
@pytest.mark.parametrize(
    "parser_backend",
    [
        "auto",
        "legacy",
        pytest.param(
            "doc-lineage",
            marks=pytest.mark.skipif(not _DOC_LINEAGE_INSTALLED, reason="doc_lineage extra"),
        ),
    ],
)
def test_issue_1201_single_page_running_footer_escalates_when_metric_missing(
    footer_title: str,
    footer_page_number: str,
    omit_label: str,
    metric_name: str,
    _expected_value: float,
    parser_backend: Literal["auto", "doc-lineage", "legacy"],
) -> None:
    """Regression (#1201): same-row running footer must not fabricate a missing metric."""
    pdf_bytes = _build_pypdf_split_running_footer_pdf(
        footer_title=footer_title,
        footer_page_number=footer_page_number,
        two_page=False,
        omit_label=omit_label,
    )
    payload = replace(
        _base_input(pdf_bytes=pdf_bytes),
        default_money_unit_scale="usd",
        parser_backend=parser_backend,
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert metric_name in parsed.missing_metrics
    assert parsed.escalation_required is True
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="issue-1201-single-page",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    assert [fact for fact in facts if fact.metric_name == metric_name] == []


@pytest.mark.parametrize(
    ("footer_title", "footer_page_number", "omit_label", "metric_name", "expected_value"),
    _ISSUE_1201_FOOTER_CASES,
)
def test_issue_1201_doc_lineage_stage_ignores_same_row_running_footer(
    footer_title: str,
    footer_page_number: str,
    omit_label: str,
    metric_name: str,
    expected_value: float,
) -> None:
    """Regression (#1201): doc_lineage stage also keeps same-row running footers out of tables."""
    two_page_pdf = _build_pypdf_split_running_footer_pdf(
        footer_title=footer_title,
        footer_page_number=footer_page_number,
        two_page=True,
    )
    reader = PdfReader(BytesIO(two_page_pdf))
    document = DocLineagePages(
        page_lines=tuple(
            (idx, tuple((page.extract_text() or "").splitlines()))
            for idx, page in enumerate(reader.pages, start=1)
        ),
        pages_recognized=len(reader.pages),
        pages_unreadable=0,
    )
    payload = replace(
        _base_input(pdf_bytes=two_page_pdf),
        default_money_unit_scale="usd",
        plan_period="FY2024",
    )
    with patch("pension_data.parser.doc_lineage_backend.extract", return_value=document):
        stage_output, unreadable = _build_doc_lineage_stage(payload)
    assert unreadable == 0
    assert [row for row in stage_output.table_rows if row.get("evidence_ref") == "p.2#table"] == []

    single_page_pdf = _build_pypdf_split_running_footer_pdf(
        footer_title=footer_title,
        footer_page_number=footer_page_number,
        two_page=False,
        omit_label=omit_label,
    )
    single_reader = PdfReader(BytesIO(single_page_pdf))
    single_doc = DocLineagePages(
        page_lines=((1, tuple((single_reader.pages[0].extract_text() or "").splitlines())),),
        pages_recognized=1,
        pages_unreadable=0,
    )
    single_payload = replace(
        _base_input(pdf_bytes=single_page_pdf),
        default_money_unit_scale="usd",
        plan_period="FY2024",
    )
    with patch("pension_data.parser.doc_lineage_backend.extract", return_value=single_doc):
        single_stage, single_unreadable = _build_doc_lineage_stage(single_payload)
    assert single_unreadable == 0
    footer_rows = [
        row
        for row in single_stage.table_rows
        if row.get("label", "").lower() == footer_title.lower()
    ]
    assert footer_rows == []
    assert expected_value > 0
    assert metric_name


def test_issue_1201_unnumbered_split_participant_count_still_preserved() -> None:
    """Guard (#1185/#1201): genuine unnumbered last-line split count still survives rejoin."""
    pdf_bytes = _build_pypdf_split_running_footer_pdf(
        footer_title="Unused",
        footer_page_number="12",
        two_page=False,
        participant_count_value="12",
        include_footer=False,
    )
    payload = replace(
        _base_input(pdf_bytes=pdf_bytes),
        default_money_unit_scale="usd",
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="issue-1201-unnumbered-count",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12.0)


def test_issue_1201_same_row_last_line_value_guards_edge_cases() -> None:
    """Unit (#1201): last-line same-row exception enforces footer, metric-kind, and table guards."""
    # Standalone running footer separated by a large vertical gap is never rejoined.
    assert _rejoin_split_label_value_lines(
        ["Notes to Financial Statements", "Active Participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=700.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=120.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=120.0, font_height=11.0, col_coord=540.0),
        ],
    ) == ["Notes to Financial Statements", "Active Participants", "125"]

    # Standalone running footer inside the footer zone without preceding table rows is rejected.
    assert _rejoin_split_label_value_lines(
        ["Active participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=55.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=55.0, font_height=11.0, col_coord=540.0, in_footer_zone=True
            ),
        ],
    ) == ["Active participants", "125"]

    # Non-count metric with bare integer on the last line is never rejoined even below a table row.
    assert _rejoin_split_label_value_lines(
        ["Participant count", "21,408", "Funded Ratio Summary", "82"],
        line_positions=[
            _LineRowPosition(row_coord=610.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=610.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=590.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=590.0, font_height=11.0, col_coord=330.0),
        ],
    ) == ["Participant count  21,408", "Funded Ratio Summary", "82"]

    # Section/schedule footer title is rejected even when close to a table row.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Schedule of Active Participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=80.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=80.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=55.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=55.0, font_height=11.0, col_coord=330.0, in_footer_zone=True
            ),
        ],
    ) == ["Funded ratio  80.0%", "Schedule of Active Participants", "125"]

    # Restored e6e34fb edge case: section schedule title with right-margin page number (no footer zone).
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Schedule of Active Participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=140.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=140.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=110.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=110.0, font_height=11.0, col_coord=540.0),
        ],
    ) == ["Funded ratio  80.0%", "Schedule of Active Participants", "125"]

    # Smaller-font running footer inside the footer zone is rejected even if columns match.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Active participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=75.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=75.0, font_height=11.0, col_coord=540.0),
            _LineRowPosition(row_coord=50.0, font_height=8.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(row_coord=50.0, font_height=8.0, col_coord=540.0, in_footer_zone=True),
        ],
    ) == ["Funded ratio  80.0%", "Active participants", "125"]

    # Misaligned right-margin page number inside the footer zone is rejected near a table row.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Active participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=80.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=80.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=55.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=55.0, font_height=11.0, col_coord=540.0, in_footer_zone=True
            ),
        ],
    ) == ["Funded ratio  80.0%", "Active participants", "125"]

    # Replaces e6e34fb "Active participants"/"125" footer-zone assertion (col_coord=330): user-review
    # fix #1201 rejoins when the value column matches the table; see
    # test_issue_1201_bottom_margin_split_table_preserves_participant_count.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Participant count", "12"],
        line_positions=[
            _LineRowPosition(row_coord=85.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=85.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=330.0, in_footer_zone=True
            ),
        ],
    ) == ["Funded ratio  80.0%", "Participant count  12"]

    # Right-margin page number misaligned from the table's value column is rejected outside footer.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Active participants", "125"],
        line_positions=[
            _LineRowPosition(row_coord=140.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=140.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=110.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=110.0, font_height=11.0, col_coord=540.0),
        ],
    ) == ["Funded ratio  80.0%", "Active participants", "125"]

    # Standalone body split row and prose-adjacent split count row are preserved.
    assert _rejoin_split_label_value_lines(
        ["Participant count", "12"],
        line_positions=[
            _LineRowPosition(row_coord=700.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=700.0, font_height=11.0, col_coord=540.0),
        ],
    ) == ["Participant count  12"]
    assert _rejoin_split_label_value_lines(
        ["The plan covers full-time employees.", "Active participants (see note 4)", "12"],
        line_positions=[
            _LineRowPosition(row_coord=700.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=675.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=675.0, font_height=11.0, col_coord=540.0),
        ],
    ) == ["The plan covers full-time employees.", "Active participants (see note 4)  12"]

    # Genuine right-aligned count directly beneath a table row outside the footer zone is rejoined.
    assert _rejoin_split_label_value_lines(
        ["Actuarial accrued liability", "$612,345", "Participant count", "12"],
        line_positions=[
            _LineRowPosition(row_coord=610.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=610.0, font_height=11.0, col_coord=352.0),
            _LineRowPosition(row_coord=590.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=590.0, font_height=11.0, col_coord=388.0),
        ],
    ) == ["Actuarial accrued liability  $612,345", "Participant count  12"]


def test_issue_1201_bottom_margin_split_table_preserves_participant_count() -> None:
    """Guard (#1185/#1201): split table extending into the bottom 10% keeps last-line count."""
    rows = (
        ("Funded ratio", "80.0%"),
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
        ("Participant count", "12"),
    )
    ops = ["1 0 0 1 0 0 cm BT /F1 11 Tf 13.2 TL ET"]
    # End at y=65 (inside max(72pt, 10% of 792pt) = 79.2pt bottom margin) with no running footer.
    y_coordinate = 185
    for label, value in rows:
        ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* () Tj ET")
        ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* () Tj ET")
        y_coordinate -= 20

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
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)

    payload = replace(
        _base_input(pdf_bytes=buffer.getvalue()),
        default_money_unit_scale="usd",
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="issue-1201-bottom-margin-table",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12.0)


@pytest.mark.parametrize(
    "lead_in_line",
    [
        None,
        "Membership Statistics",
        "The plan covers full-time municipal employees.",
    ],
)
def test_issue_1201_standalone_or_prose_adjacent_split_count_preserved(
    lead_in_line: str | None,
) -> None:
    """Guard (#1185/#1201): first or prose-adjacent split count row in page body is preserved."""
    page1_rows = (
        ("Funded ratio", "80.0%"),
        ("Actuarial accrued liability", "$612,345"),
        ("Actuarial value of assets", "$489,876"),
        ("Discount rate", "6.75%"),
        ("Employer contribution rate", "14.2%"),
        ("Employee contribution rate", "7.5%"),
    )
    page1_ops = ["1 0 0 1 0 0 cm BT /F1 11 Tf 13.2 TL ET"]
    y_coordinate = 710
    for label, value in page1_rows:
        page1_ops.append(f"BT 1 0 0 1 60 {y_coordinate} Tm ({label}) Tj T* () Tj ET")
        page1_ops.append(f"BT 1 0 0 1 330 {y_coordinate} Tm ({value}) Tj T* () Tj ET")
        y_coordinate -= 20

    page2_ops = ["1 0 0 1 0 0 cm BT /F1 11 Tf 13.2 TL ET"]
    row_y = 700
    if lead_in_line is not None:
        page2_ops.append(f"BT 1 0 0 1 60 {row_y} Tm ({lead_in_line}) Tj T* () Tj ET")
        row_y -= 25
    page2_ops.append(f"BT 1 0 0 1 60 {row_y} Tm (Participant count) Tj T* () Tj ET")
    page2_ops.append(f"BT 1 0 0 1 540 {row_y} Tm (12) Tj T* () Tj ET")

    writer = PdfWriter()
    for ops in (page1_ops, page2_ops):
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
        stream = DecodedStreamObject()
        stream.set_data("\n".join(ops).encode("latin-1"))
        page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)

    payload = replace(
        _base_input(pdf_bytes=buffer.getvalue()),
        default_money_unit_scale="usd",
        plan_period="FY2024",
    )
    parsed = parse_pdf_to_funded_input(payload)
    assert parsed.missing_metrics == ()
    assert parsed.escalation_required is False
    assert parsed.raw is not None
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="issue-1201-prose-adjacent-count",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    participant = next(fact for fact in facts if fact.metric_name == "participant_count")
    assert participant.normalized_value == pytest.approx(12.0)


def test_issue_1201_footer_zone_after_single_line_metric_row_preserved() -> None:
    assert _rejoin_split_label_value_lines(
        ["Funded ratio  80.0%", "Participant count", "12"],
        line_positions=[
            _LineRowPosition(
                row_coord=85.0, font_height=11.0, col_coord=60.0, tail_col_coord=330.0
            ),
            _LineRowPosition(row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=330.0, in_footer_zone=True
            ),
        ],
    ) == ["Funded ratio  80.0%", "Participant count  12"]
    # Misaligned distant candidate after same single-line row is still rejected.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio  80.0%", "Participant count", "12"],
        line_positions=[
            _LineRowPosition(
                row_coord=85.0, font_height=11.0, col_coord=60.0, tail_col_coord=330.0
            ),
            _LineRowPosition(row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True),
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=540.0, in_footer_zone=True
            ),
        ],
    ) == ["Funded ratio  80.0%", "Participant count", "12"]


def test_issue_1201_footer_zone_without_known_value_column_rejected() -> None:
    """Guard (#1201 follow-up): footer-zone rows need a known table value column to rejoin."""
    for preceding in (
        _LineRowPosition(row_coord=85.0, font_height=11.0, col_coord=60.0),
        _LineRowPosition(row_coord=85.0, font_height=11.0, col_coord=60.0, tail_col_coord=60.0),
    ):
        for candidate_col in (540.0, None):
            assert _rejoin_split_label_value_lines(
                ["Funded ratio  80.0%", "Participant count", "12"],
                line_positions=[
                    preceding,
                    _LineRowPosition(
                        row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True
                    ),
                    _LineRowPosition(
                        row_coord=65.0,
                        font_height=11.0,
                        col_coord=candidate_col,
                        in_footer_zone=True,
                    ),
                ],
            ) == ["Funded ratio  80.0%", "Participant count", "12"]
            assert not _is_same_row_last_line_table_value(
                "Participant count",
                label_position=_LineRowPosition(
                    row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True
                ),
                candidate_position=_LineRowPosition(
                    row_coord=65.0, font_height=11.0, col_coord=candidate_col, in_footer_zone=True
                ),
                last_table_row_position=preceding,
                last_table_label_col_coord=60.0,
                last_table_value_position=None,
                last_non_empty_position=preceding,
                has_preceding_content=True,
            )


def _issue_1201_multi_chunk_page(count_col: float) -> Any:
    from types import SimpleNamespace

    identity = [1.0, 0.0, 0.0, 1.0, 0.0, 0.0]

    class _Page:
        cropbox = SimpleNamespace(left=0.0, bottom=0.0, right=612.0, top=792.0)
        mediabox = cropbox
        rotation = 0

        def extract_text(self, visitor_text=None):  # noqa: ANN001, ANN202
            chunks: list[tuple[str, list[float] | None, list[float] | None]] = [
                ("Funded ratio", identity, [1.0, 0.0, 0.0, 1.0, 60.0, 85.0]),
                ("  80.0%", identity, [1.0, 0.0, 0.0, 1.0, 330.0, 85.0]),
                ("\n", None, None),
                ("Participant count", identity, [1.0, 0.0, 0.0, 1.0, 60.0, 65.0]),
                ("\n", None, None),
                ("12", identity, [1.0, 0.0, 0.0, 1.0, count_col, 65.0]),
            ]
            for text, cm, tm in chunks:
                visitor_text(text, cm, tm, {}, 11.0)
            return "".join(text for text, _cm, _tm in chunks)

    return _Page()


def test_issue_1201_multi_chunk_extraction_records_tail_and_rejoins_footer_count() -> None:
    """Guard (#1201 follow-up): extraction seeds tail_col_coord from a multi-chunk row."""
    from pension_data.parser.pdf_pipeline import _extract_pypdf_page_lines_with_positions

    lines, positions = _extract_pypdf_page_lines_with_positions(_issue_1201_multi_chunk_page(330.0))
    assert lines == ["Funded ratio  80.0%", "Participant count", "12"]
    assert positions is not None
    assert positions[0] is not None
    assert positions[0].col_coord == 60.0
    assert positions[0].tail_col_coord == 330.0
    assert positions[0].in_footer_zone is False
    assert positions[1] is not None and positions[1].in_footer_zone is True
    assert positions[2] is not None and positions[2].col_coord == 330.0
    assert _rejoin_split_label_value_lines(lines, line_positions=positions) == [
        "Funded ratio  80.0%",
        "Participant count  12",
    ]

    lines, positions = _extract_pypdf_page_lines_with_positions(_issue_1201_multi_chunk_page(540.0))
    assert positions is not None
    assert positions[0] is not None and positions[0].tail_col_coord == 330.0
    assert _rejoin_split_label_value_lines(lines, line_positions=positions) == [
        "Funded ratio  80.0%",
        "Participant count",
        "12",
    ]


def test_issue_1201_footer_zone_split_count_after_year_header_row() -> None:
    """Guard (#1201 follow-up): footer-zone split count aligns with a year header's tail."""
    header = _LineRowPosition(
        row_coord=85.0, font_height=11.0, col_coord=60.0, tail_col_coord=330.0
    )
    label = _LineRowPosition(row_coord=65.0, font_height=11.0, col_coord=60.0, in_footer_zone=True)
    assert _rejoin_split_label_value_lines(
        ["Fiscal year  2024", "Participant count", "1,234"],
        line_positions=[
            header,
            label,
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=330.0, in_footer_zone=True
            ),
        ],
    ) == ["Fiscal year  2024", "Participant count  1,234"]
    assert _rejoin_split_label_value_lines(
        ["Fiscal year  2024", "Participant count", "12"],
        line_positions=[
            header,
            label,
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=330.0, in_footer_zone=True
            ),
        ],
    ) == ["Fiscal year  2024", "Participant count  12"]
    assert _rejoin_split_label_value_lines(
        ["Fiscal year  2024", "Participant count", "12"],
        line_positions=[
            header,
            label,
            _LineRowPosition(
                row_coord=65.0, font_height=11.0, col_coord=540.0, in_footer_zone=True
            ),
        ],
    ) == ["Fiscal year  2024", "Participant count", "12"]


def test_issue_1201_stale_table_row_axis_change_falls_through() -> None:
    """Guard (#1201 follow-up): a table row on another axis falls through to last content."""
    stale_row = _LineRowPosition(row_coord=300.0, font_height=11.0, row_axis="x", col_coord=60.0)
    stale_value = _LineRowPosition(row_coord=300.0, font_height=11.0, row_axis="x", col_coord=330.0)
    heading = _LineRowPosition(row_coord=675.0, font_height=11.0, row_axis="y", col_coord=60.0)
    label = _LineRowPosition(row_coord=640.0, font_height=11.0, row_axis="y", col_coord=60.0)
    candidate = _LineRowPosition(row_coord=640.0, font_height=11.0, row_axis="y", col_coord=540.0)
    assert _is_same_row_last_line_table_value(
        "Participant count",
        label_position=label,
        candidate_position=candidate,
        last_table_row_position=stale_row,
        last_table_label_col_coord=60.0,
        last_table_value_position=stale_value,
        last_non_empty_position=heading,
        has_preceding_content=True,
    )
    # Fallthrough still enforces proximity to the last non-empty line.
    distant_heading = replace(heading, row_coord=760.0)
    assert not _is_same_row_last_line_table_value(
        "Participant count",
        label_position=label,
        candidate_position=candidate,
        last_table_row_position=stale_row,
        last_table_label_col_coord=60.0,
        last_table_value_position=stale_value,
        last_non_empty_position=distant_heading,
        has_preceding_content=True,
    )
    # End to end: rotated table rows, then a horizontal heading and split count row.
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Membership Statistics", "Participant count", "12"],
        line_positions=[
            stale_row,
            stale_value,
            heading,
            label,
            candidate,
        ],
    ) == ["Funded ratio  80.0%", "Membership Statistics", "Participant count  12"]


def test_issue_1201_split_count_after_heading_uses_last_non_empty_position() -> None:
    assert _rejoin_split_label_value_lines(
        ["Funded ratio", "80.0%", "Membership Statistics", "Participant count", "12"],
        line_positions=[
            _LineRowPosition(row_coord=710.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=710.0, font_height=11.0, col_coord=330.0),
            _LineRowPosition(row_coord=675.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=640.0, font_height=11.0, col_coord=60.0),
            _LineRowPosition(row_coord=640.0, font_height=11.0, col_coord=330.0),
        ],
    ) == ["Funded ratio  80.0%", "Membership Statistics", "Participant count  12"]


@pytest.mark.parametrize(
    "rotation,row_coord,expected",
    [
        (90, 600.0, True),
        (90, 100.0, False),
        (180, 780.0, True),
        (180, 400.0, False),
        (270, 10.0, True),
        (270, 500.0, False),
    ],
)
def test_issue_1201_footer_zone_rotations(rotation: int, row_coord: float, expected: bool) -> None:
    from types import SimpleNamespace

    from pension_data.parser.pdf_pipeline import (
        _extract_pypdf_page_lines_with_positions,
        _is_in_page_footer_zone,
    )

    bounds = (0.0, 0.0, 612.0, 792.0, rotation)
    axis = "x" if rotation in (90, 270) else "y"
    assert (
        _is_in_page_footer_zone(row_coord=row_coord, row_axis=axis, page_bounds=bounds) is expected
    )

    _rot = rotation
    _coord = row_coord

    class _Page:
        cropbox = SimpleNamespace(left=0.0, bottom=0.0, right=612.0, top=792.0)
        mediabox = cropbox
        rotation = _rot

        def extract_text(self, visitor_text=None):  # noqa: ANN001, ANN202
            if _rot in (90, 270):
                tm = [0.0, 1.0, -1.0, 0.0, _coord, 60.0]
            else:
                tm = [1.0, 0.0, 0.0, 1.0, 60.0, _coord]
            visitor_text("Participant count", [1.0, 0.0, 0.0, 1.0, 0.0, 0.0], tm, {}, 11.0)
            return "Participant count"

    lines, positions = _extract_pypdf_page_lines_with_positions(_Page())
    assert lines == ["Participant count"]
    assert positions is not None and positions[0] is not None
    assert positions[0].in_footer_zone is expected
    assert positions[0].tail_col_coord == positions[0].col_coord
