"""#637/#1151: table-row extraction selects the requested or most-recent period."""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from io import BytesIO
from pathlib import Path
from unittest.mock import patch

import pytest
from pypdf import PdfReader, PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

from pension_data.extract.actuarial.metrics import (
    _select_table_row_value,
    extract_funded_and_actuarial_metrics,
)
from pension_data.normalize.financial_units import UnitScale
from pension_data.ops.one_pdf_pilot import resolve_one_pdf_pilot_input, run_one_pdf_pilot
from pension_data.parser import pdf_pipeline
from pension_data.parser.doc_lineage_backend import DocLineagePages
from pension_data.parser.pdf_pipeline import (
    _TABLE_VALUE_CELL_PATTERN,
    PDFParserInput,
    _extract_table_rows,
    _metric_like_row_from_line,
    parse_pdf_to_funded_input,
)

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "table_period_selection_golden.json"


def _value(line: str) -> str:
    rows = _extract_table_rows(page_number=1, lines=[line])
    assert rows, f"no row extracted from {line!r}"
    return rows[0]["value"]


def _cases() -> tuple[list[tuple[str, str]], list[str]]:
    with FIXTURE_PATH.open(encoding="utf-8") as handle:
        fixtures = json.load(handle)
    return (
        [(case["line"], case["expected_value"]) for case in fixtures.values()],
        list(fixtures),
    )


def _build_text_pdf(lines: list[str]) -> bytes:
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
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


CASES, CASE_IDS = _cases()


@pytest.mark.parametrize(("line", "expected_value"), CASES, ids=CASE_IDS)
def test_period_selection_golden_cases(line: str, expected_value: str) -> None:
    assert _value(line) == expected_value


def test_multiline_two_year_header_selects_requested_period(tmp_path: Path) -> None:
    space_aligned_pdf = tmp_path / "space_aligned_two_year.pdf"
    space_aligned_pdf.write_bytes(
        _build_text_pdf(
            [
                "Schedule (in thousands)",
                "Fiscal year   2023   2024",
                "Funded ratio   77.0%   81.0%",
                "AAL   $480,000   $500,000",
                "AVA   $369,600   $405,000",
                "Discount rate   7.00%   6.75%",
                "Employer contribution rate   13.9%   14.2%",
                "Employee contribution rate   7.5%   7.5%",
                "Participant count   21,100   21,408",
            ]
        )
    )

    pipe_descending_pdf = tmp_path / "pipe_descending_two_year.pdf"
    pipe_descending_pdf.write_bytes(
        _build_text_pdf(
            [
                "Schedule (in thousands)",
                "Fiscal year | 2024 | 2023",
                "Funded ratio | 81.0% | 77.0%",
                "AAL | $500,000 | $480,000",
                "AVA | $405,000 | $369,600",
                "Discount rate | 6.75% | 7.00%",
                "Employer contribution rate | 14.2% | 13.9%",
                "Employee contribution rate | 7.5% | 7.5%",
                "Participant count | 21,408 | 21,100",
            ]
        )
    )

    expected_by_period = {
        "FY2024": (0.81, 500_000_000.0),
        "FY2023": (0.77, 480_000_000.0),
    }

    for layout_name, pdf_path in (
        ("space_aligned", space_aligned_pdf),
        ("pipe_descending", pipe_descending_pdf),
    ):
        for plan_period, (expected_funded_ratio, expected_aal) in expected_by_period.items():
            effective_date = "2024-06-30" if plan_period == "FY2024" else "2023-06-30"
            artifacts = run_one_pdf_pilot(
                pilot_input=resolve_one_pdf_pilot_input(
                    pdf_path=pdf_path,
                    plan_id="T",
                    plan_period=plan_period,
                    effective_date=effective_date,
                    ingestion_date="2026-12-24",
                    default_money_unit_scale="thousand_usd",
                ),
                output_root=tmp_path / f"out_{layout_name}_{plan_period}",
                run_id=f"{layout_name}_{plan_period}",
            )

            stored_rows = json.loads(
                Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
            )
            by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
            assert by_metric["funded_ratio"] == pytest.approx(
                expected_funded_ratio
            ), f"{layout_name} {plan_period} funded_ratio mismatch: {by_metric['funded_ratio']}"
            assert by_metric["aal_usd"] == pytest.approx(
                expected_aal
            ), f"{layout_name} {plan_period} aal_usd mismatch: {by_metric['aal_usd']}"

            parser_payload = json.loads(
                Path(artifacts["parser_result_json"]).read_text(encoding="utf-8")
            )
            funded_table_row = next(
                row
                for row in parser_payload["source_evidence"]["table_rows"]
                if row["label"] == "Funded ratio"
            )
            assert funded_table_row["complex_table"] == "true"
            assert funded_table_row["2023"] == "77.0%"
            assert funded_table_row["2024"] == "81.0%"


def test_bare_year_header_line_and_max_year_fallback_without_matching_period() -> None:
    rows = _extract_table_rows(
        page_number=2,
        lines=[
            "2024 | 2023",
            "Funded ratio | 81.0% | 77.0%",
            "AAL | $500,000 | $480,000",
        ],
    )
    assert len(rows) == 2
    assert rows[0] == {
        "label": "Funded ratio",
        "value": "81.0%",
        "evidence_ref": "p.2#table",
        "match_context": "Funded ratio | 81.0% | 77.0%",
        "complex_table": "true",
        "header_depth": "2",
        "2024": "81.0%",
        "2023": "77.0%",
    }

    parsed = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:bare-header",
            source_url="https://example.org/report.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
            pdf_bytes=_build_text_pdf(
                [
                    "2024 | 2023",
                    "Funded ratio | 81.0% | 77.0%",
                    "AAL | $500,000 | $480,000",
                    "AVA | $405,000 | $369,600",
                    "Discount rate | 6.75% | 7.00%",
                    "Employer contribution rate | 14.2% | 13.9%",
                    "Employee contribution rate | 7.5% | 7.5%",
                    "Participant count | 21,408 | 21,100",
                ]
            ),
            parser_backend="legacy",
        )
    )
    assert parsed.raw is not None
    # Unmatched period falls back to max year header (2024), not rightmost (2023).
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2025",
        raw=parsed.raw,
    )
    by_metric = {fact.metric_name: fact.normalized_value for fact in facts}
    assert by_metric["funded_ratio"] == pytest.approx(0.81)
    assert by_metric["aal_usd"] == pytest.approx(500_000_000.0)


def test_select_table_row_value_ignores_percent_change_column() -> None:
    row = {
        "label": "AVA",
        "value": "4.51",
        "2024": "3,367,100,343",
        "2023": "3,221,798,286",
        "% Change": "4.51",
    }
    assert _select_table_row_value(row, target_year="2024") == "3,367,100,343"
    assert _select_table_row_value(row, target_year=None) == "3,367,100,343"


def test_okfprs_style_date_header_row_keeps_current_year_value() -> None:
    lines = [
        "July 1, 2024 July 1, 2023 % Change",
        "Actuarial Value of Assets 3,367,100,343    3,221,798,286    4.51         ",
    ]
    rows = _extract_table_rows(page_number=96, lines=lines, target_year="2024")
    assert rows
    ava_row = rows[0]
    assert ava_row["label"] == "Actuarial Value of Assets"
    assert ava_row["value"] == "3,367,100,343"


def test_embedded_label_value_row_keeps_year_headers_for_following_ratio() -> None:
    lines = [
        "2024    2023",
        "Actuarial Value of Assets 3,367,100,343    3,221,798,286    4.51",
        "Funded ratio    71.7%    70.0%",
    ]
    rows = _extract_table_rows(page_number=95, lines=lines, target_year="2024")
    by_label = {row["label"]: row for row in rows}
    assert by_label["Actuarial Value of Assets"]["value"] == "3,367,100,343"
    assert by_label["Funded ratio"]["value"] == "71.7%"


def test_discount_rate_plain_rows_on_different_pages_prefer_earlier_page() -> None:
    raw = pdf_pipeline.RawFundedActuarialInput(
        source_document_id="doc:test:discount-pages",
        source_url="file://test",
        effective_date="2024-06-30",
        ingestion_date="2026-12-31",
        default_money_unit_scale="usd",
        text_blocks=(),
        table_rows=(
            {
                "label": "Discount rate",
                "value": "6.50%",
                "evidence_ref": "p.10#table",
                "match_context": "Discount rate   6.50%",
            },
            {
                "label": "Discount rate",
                "value": "7.50%",
                "evidence_ref": "p.9#table",
                "match_context": "Discount rate   7.50%",
            },
        ),
    )
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="TEST",
        plan_period="FY2024",
        raw=raw,
    )
    discount = next(fact for fact in facts if fact.metric_name == "discount_rate")
    assert discount.normalized_value == pytest.approx(0.075)
    assert discount.evidence_refs == ("p.9#table",)


def test_doc_lineage_stage_preserves_multispace_year_headers() -> None:
    document = DocLineagePages(
        page_lines=(
            (
                1,
                (
                    "Schedule (in thousands)",
                    "Fiscal year   2023   2024",
                    "Funded ratio   77.0%   81.0%",
                    "AAL   $480,000   $500,000",
                    "AVA   $369,600   $405,000",
                    "Discount rate   7.00%   6.75%",
                    "Employer contribution rate   13.9%   14.2%",
                    "Employee contribution rate   7.5%   7.5%",
                    "Participant count   21,100   21,408",
                ),
            ),
        ),
        pages_recognized=1,
        pages_unreadable=0,
    )
    with (
        patch("pension_data.parser.pdf_pipeline.find_spec", return_value=object()),
        patch("pension_data.parser.doc_lineage_backend.extract", return_value=document),
    ):
        parsed = parse_pdf_to_funded_input(
            PDFParserInput(
                source_document_id="doc:lineage-two-year",
                source_url="https://example.org/report.pdf",
                effective_date="2024-06-30",
                ingestion_date="2026-12-24",
                default_money_unit_scale="thousand_usd",
                pdf_bytes=b"stub",
                parser_backend="doc-lineage",
                plan_period="FY2024",
            )
        )
    assert parsed.raw is not None
    facts_2024, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    facts_2023, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2023",
        raw=parsed.raw,
    )
    assert {f.metric_name: f.normalized_value for f in facts_2024}["funded_ratio"] == pytest.approx(
        0.81
    )
    assert {f.metric_name: f.normalized_value for f in facts_2023}["funded_ratio"] == pytest.approx(
        0.77
    )


def test_deliberate_break_collapsed_heading_row_picks_older_year_first_value() -> None:
    """Pre-#1151: collapsed multi-space rows fell back to the first matched value (2023 column)."""
    collapsed = "Funded ratio 77.0% 81.0%"
    metric_like = _metric_like_row_from_line(collapsed)
    assert metric_like is not None
    assert metric_like[1] == "77.0%"

    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year   2023   2024",
            "Funded ratio   77.0%   81.0%",
        ],
        target_year="2024",
    )
    assert rows[0]["value"] == "81.0%"
    assert rows[0]["2023"] == "77.0%"
    assert rows[0]["2024"] == "81.0%"


def test_deliberate_break_collapsed_separators_ignore_target_year_yields_wrong_fy2024_ratio(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Simulate pre-#1151 whitespace collapse + no period-aware column pick (FY2024 -> 0.77)."""

    original_extract_table_rows = pdf_pipeline._extract_table_rows

    def broken_extract_table_rows(
        *,
        page_number: int,
        lines: Sequence[str],
        target_year: str | None = None,
        line_money_scales: Sequence[UnitScale | None] = (),
    ) -> list[dict[str, str]]:
        collapsed_lines = [" ".join(line.split()) for line in lines]
        return original_extract_table_rows(
            page_number=page_number,
            lines=collapsed_lines,
            target_year=None,
            line_money_scales=line_money_scales,
        )

    monkeypatch.setattr(pdf_pipeline, "_extract_table_rows", broken_extract_table_rows)

    space_aligned_pdf = tmp_path / "deliberate_break_heading.pdf"
    space_aligned_pdf.write_bytes(
        _build_text_pdf(
            [
                "Schedule (in thousands)",
                "Fiscal year   2023   2024",
                "Funded ratio   77.0%   81.0%",
                "AAL   $480,000   $500,000",
                "AVA   $369,600   $405,000",
                "Discount rate   7.00%   6.75%",
                "Employer contribution rate   13.9%   14.2%",
                "Employee contribution rate   7.5%   7.5%",
                "Participant count   21,100   21,408",
            ]
        )
    )

    artifacts = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=space_aligned_pdf,
            plan_id="T",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "deliberate_break_out",
        run_id="deliberate_break_heading",
    )
    stored_rows = json.loads(
        Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
    )
    by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
    by_method = {row["metric_name"]: row["extraction_method"] for row in stored_rows}
    assert by_metric["funded_ratio"] == pytest.approx(0.77)
    assert by_method["funded_ratio"] == "table_lookup"


def test_pipe_row_blank_leading_value_cell_does_not_shift_year(tmp_path: Path) -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year | 2024 | 2023",
            "Funded ratio | | 77.0%",
        ],
    )
    assert len(rows) == 1
    funded_row = rows[0]
    assert funded_row["2023"] == "77.0%"
    assert funded_row.get("2024", "") == ""
    assert funded_row["value"] == "77.0%"

    pdf_path = tmp_path / "pipe_blank_fy2024_cell.pdf"
    pdf_path.write_bytes(
        _build_text_pdf(
            [
                "Schedule (in thousands)",
                "Fiscal year | 2024 | 2023",
                "Funded ratio | | 77.0%",
                "AAL | | $480,000",
                "AVA | | $369,600",
                "Discount rate | | 7.00%",
                "Employer contribution rate | | 13.9%",
                "Employee contribution rate | | 7.5%",
                "Participant count | | 21,100",
            ]
        )
    )
    parsed = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:pipe-blank-2024",
            source_url="https://example.org/report.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
            pdf_bytes=pdf_path.read_bytes(),
            parser_backend="legacy",
        )
    )
    assert parsed.raw is not None
    funded_table_rows = [row for row in parsed.raw.table_rows if row.get("label") == "Funded ratio"]
    assert len(funded_table_rows) == 1
    assert funded_table_rows[0]["2023"] == "77.0%"
    assert funded_table_rows[0].get("2024", "") == ""

    facts_2024, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    table_lookup_2024 = [
        fact
        for fact in facts_2024
        if fact.metric_name == "funded_ratio" and fact.extraction_method == "table_lookup"
    ]
    assert table_lookup_2024 == []
    # #1151 guard: no path (table or collapsed text block such as "Funded ratio | | 77.0%")
    # may assign the FY2023 value to FY2024.
    stale_2024 = [
        (fact.metric_name, fact.extraction_method, fact.normalized_value)
        for fact in facts_2024
        if (fact.metric_name == "funded_ratio" and fact.normalized_value == pytest.approx(0.77))
        or (fact.metric_name == "aal_usd" and fact.normalized_value == pytest.approx(480_000_000.0))
    ]
    assert stale_2024 == []
    assert not any(fact.metric_name == "funded_ratio" for fact in facts_2024)

    facts_2023, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2023",
        raw=parsed.raw,
    )
    funded_from_table = next(
        (
            fact
            for fact in facts_2023
            if fact.metric_name == "funded_ratio" and fact.extraction_method == "table_lookup"
        ),
        None,
    )
    assert funded_from_table is not None
    assert funded_from_table.normalized_value == pytest.approx(0.77)


def test_pipe_row_blank_cell_with_extra_spaces_keeps_position() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year | 2024 | 2023",
            "Funded ratio |   | 77.0%",
        ],
        target_year="2024",
    )
    assert rows == []
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year | 2024 | 2023",
            "Funded ratio |   | 77.0%",
        ],
    )
    assert len(rows) == 1
    assert rows[0]["2023"] == "77.0%"
    assert rows[0]["2024"] == ""


def test_multiline_header_incomplete_row_does_not_invent_missing_year_and_resets_after_text() -> (
    None
):
    rows = _extract_table_rows(
        page_number=4,
        lines=[
            "Fiscal year   2023   2024",
            "Funded ratio   77.0%",
            "Notes to financial statements describe assumptions.",
            "Discount rate | 6.75%",
        ],
    )
    assert rows == [
        {
            "label": "Funded ratio",
            "value": "77.0%",
            "evidence_ref": "p.4#table",
            "match_context": "Funded ratio 77.0%",
            "complex_table": "true",
            "header_depth": "2",
            "2023": "77.0%",
        },
        {
            "label": "Discount rate",
            "value": "6.75%",
            "evidence_ref": "p.4#table",
            "match_context": "Discount rate | 6.75%",
        },
    ]


def _build_reportlab_style_pdf(lines: list[str]) -> bytes:
    """Build a FlateDecode-compressed PDF matching ReportLab's drawString stream layout."""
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
                        }
                    )
                }
            )
        }
    )
    ops = ["1 0 0 1 0 0 cm  BT /F1 12 Tf 14.4 TL ET"]
    for index, line in enumerate(lines):
        escaped = line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        ops.append(f"BT 1 0 0 1 60 {760 - 20 * index} Tm ({escaped}) Tj T* ET")
    stream = DecodedStreamObject()
    stream.set_data("\n".join(ops).encode("latin-1"))
    page[NameObject("/Contents")] = stream.flate_encode()
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


_DOUBLE_SPACED_PROSE_LINES: list[str] = [
    "Pension Plan Actuarial Summary (in thousands)",
    "The funded ratio  was 81.0% for 2024,  compared to 77.0% in 2023.",
    "AAL: $500,000",
    "AVA: $405,000",
    "Discount rate: 6.75%",
    "Employer contribution rate: 14.2%",
    "Employee contribution rate: 7.5%",
    "Participant count: 21,408",
]


def test_double_spaced_prose_preserves_fy2024_funded_ratio_in_one_pdf_pilot(
    tmp_path: Path,
) -> None:
    """#1159: double-spaced prose must not be split as a table row picking the prior-year ratio."""
    pdf_bytes = _build_reportlab_style_pdf(_DOUBLE_SPACED_PROSE_LINES)
    extracted_text = PdfReader(BytesIO(pdf_bytes)).pages[0].extract_text() or ""
    assert "The funded ratio  was 81.0% for 2024,  compared to 77.0% in 2023." in extracted_text

    prose_pdf = tmp_path / "double_spaced_prose.pdf"
    prose_pdf.write_bytes(pdf_bytes)

    artifacts = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=prose_pdf,
            plan_id="T",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "out_prose",
        run_id="double_spaced_prose_fy2024",
    )

    stored_rows = json.loads(
        Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
    )
    by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
    by_method = {row["metric_name"]: row["extraction_method"] for row in stored_rows}
    assert by_metric["funded_ratio"] == pytest.approx(0.81)
    assert by_method["funded_ratio"] == "text_pattern"
    assert by_metric["aal_usd"] == pytest.approx(500_000_000.0)

    parser_payload = json.loads(Path(artifacts["parser_result_json"]).read_text(encoding="utf-8"))
    assert all(
        "compared to 77.0%" not in row.get("value", "")
        for row in parser_payload["source_evidence"]["table_rows"]
    )


def test_deliberate_break_double_spaced_prose_without_prose_guard_yields_wrong_fy2024_ratio(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Simulate pre-#1159 unguarded table splitting on double-spaced prose (FY2024 -> 0.77)."""

    def broken_extract_table_rows(
        *,
        page_number: int,
        lines: Sequence[str],
        target_year: str | None = None,
        line_money_scales: Sequence[object] = (),
    ) -> list[dict[str, str]]:
        del target_year, line_money_scales
        rows: list[dict[str, str]] = []
        for line in lines:
            columns = [
                pdf_pipeline._coerce_printable(segment)
                for segment in pdf_pipeline._TABLE_SPLIT_PATTERN.split(line)
                if segment.strip()
            ]
            collapsed_line = pdf_pipeline._coerce_printable(line)
            if len(columns) >= 2 and pdf_pipeline._looks_like_metric_label(columns[0]):
                label, value = columns[0], columns[-1]
            elif ":" in collapsed_line:
                left, right = collapsed_line.split(":", 1)
                if not pdf_pipeline._looks_like_metric_label(left):
                    continue
                label, value = left.strip(), right.strip()
            else:
                continue
            rows.append(
                {
                    "label": label,
                    "value": value,
                    "evidence_ref": f"p.{page_number}#table",
                }
            )
        return rows

    monkeypatch.setattr(pdf_pipeline, "_extract_table_rows", broken_extract_table_rows)

    prose_pdf = tmp_path / "deliberate_break_double_spaced_prose.pdf"
    prose_pdf.write_bytes(_build_reportlab_style_pdf(_DOUBLE_SPACED_PROSE_LINES))

    artifacts = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=prose_pdf,
            plan_id="T",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-24",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "deliberate_break_prose_out",
        run_id="deliberate_break_double_spaced_prose",
    )
    stored_rows = json.loads(
        Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
    )
    by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
    by_method = {row["metric_name"]: row["extraction_method"] for row in stored_rows}
    assert by_metric["funded_ratio"] == pytest.approx(0.77)
    assert by_method["funded_ratio"] == "table_lookup"


def test_double_spaced_prose_variations_not_misread_as_table_rows() -> None:
    prose_lines = [
        "The funded ratio  was 81.0% for 2024,  compared to 77.0% in 2023.",
        "The funded ratio was 81.0% in 2024.  It was 77.0% in 2023.",
        "The funded ratio  for 2024,  81.0%,  down from 77.0% in 2023.",
        "The funded ratio for 2024, 81.0%, compared to 77.0% in 2023.",
        "Funded ratio:  81.0% for 2024,  compared to 77.0% in 2023.",
        "Funded ratio: 81.0% for 2024, compared to 77.0% in 2023.",
        "Funded ratio: see Note 4 on page 12.",
        "Funded ratio: 77.0% (2023) vs 81.0% (2024)",
        "The funded ratio was  81.0%  77.0%",
        "Funded ratio for 2024, 81.0%.  Prior year 2023, 77.0%.",
        "Funded ratio for 2024, 81.0%, prior year  77.0%",
        "Funded ratio for 2024: 81.0%.  77.0%",
        "The funded ratio for 2024 (81.0%).  77.0%",
        "The funded ratio for 2024 (81.0%)  77.0%",
        "The funded ratio for 2024.  77.0%",
        "In 2023,  the funded ratio  totaled 77.0%.",
        "The funded ratio of 81.0% for 2024, versus 2023:  77.0%",
        "The funded ratio of 81.0% for 2024, versus 2023: 77.0%",
        "Funded ratio:  81.0%  (audited)",
    ]
    for line in prose_lines:
        assert _extract_table_rows(page_number=1, lines=[line], target_year="2024") == []

    # Double-spaced colon key-value labels, abbreviations, dot leaders, and parenthetical
    # assumption labels remain valid table rows.
    colon_and_assumption_rows = _extract_table_rows(
        page_number=2,
        lines=[
            "Funded ratio  (FY2024): 81.0%",
            "Funded ratio....   81.0%",
            "AAL, est.   $500,000",
            "Fiscal year   2023   2024",
            "AAL (6.75% discount rate)   $480,000   $500,000",
        ],
        target_year="2024",
    )
    assert colon_and_assumption_rows == [
        {
            "label": "Funded ratio (FY2024)",
            "value": "81.0%",
            "evidence_ref": "p.2#table",
            "match_context": "Funded ratio (FY2024): 81.0%",
        },
        {
            "label": "Funded ratio....",
            "value": "81.0%",
            "evidence_ref": "p.2#table",
            "match_context": "Funded ratio.... 81.0%",
        },
        {
            "label": "AAL, est.",
            "value": "$500,000",
            "evidence_ref": "p.2#table",
            "match_context": "AAL, est. $500,000",
        },
        {
            "label": "AAL (6.75% discount rate)",
            "value": "$500,000",
            "evidence_ref": "p.2#table",
            "match_context": "AAL (6.75% discount rate) $480,000 $500,000",
            "complex_table": "true",
            "header_depth": "2",
            "2023": "$480,000",
            "2024": "$500,000",
        },
    ]

    # Parenthetical notes inside a table preserve year headers; prose resets them.
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year   2023   2024",
            "(Amounts are in thousands)",
            "Funded ratio   77.0%   81.0%",
            "The funded ratio  was 81.0% for 2024,  compared to 77.0% in 2023.",
            "Discount rate   7.00%   6.75%",
        ],
        target_year="2024",
    )
    assert rows == [
        {
            "label": "Funded ratio",
            "value": "81.0%",
            "evidence_ref": "p.1#table",
            "match_context": "Funded ratio 77.0% 81.0%",
            "complex_table": "true",
            "header_depth": "2",
            "2023": "77.0%",
            "2024": "81.0%",
        },
        {
            "label": "Discount rate",
            "value": "6.75%",
            "evidence_ref": "p.1#table",
            "match_context": "Discount rate 7.00% 6.75%",
        },
    ]


@pytest.mark.parametrize(
    ("header_line", "aal_line", "funded_line"),
    [
        (
            "Fiscal year | 2024 | 2023",
            "AAL at 6.75% discount rate | $500,000 | $480,000",
            "Funded ratio | 81.0% | 77.0%",
        ),
        (
            "Fiscal year   2024   2023",
            "AAL at 6.75% discount rate   $500,000   $480,000",
            "Funded ratio   81.0%   77.0%",
        ),
    ],
    ids=["pipe-delimited", "space-delimited"],
)
def test_assumption_percent_in_label_keeps_multi_year_table_rows(
    header_line: str,
    aal_line: str,
    funded_line: str,
) -> None:
    """#1159: inline assumption rates in labels must not reject valid schedule rows."""
    rows = _extract_table_rows(
        page_number=1,
        lines=[header_line, aal_line, funded_line],
        target_year="2024",
    )
    assert len(rows) == 2
    assert rows[0]["label"] == "AAL at 6.75% discount rate"
    assert rows[0]["value"] == "$500,000"
    assert rows[1]["label"] == "Funded ratio"
    assert rows[1]["value"] == "81.0%"


@pytest.mark.parametrize(
    ("header_line", "aal_line", "funded_line"),
    [
        (
            "Fiscal year | 2024 | 2023",
            "AAL | $500,000** | $480,000**",
            "Funded ratio | 81.0% | 77.0%",
        ),
        (
            "Fiscal year   2024   2023",
            "AAL   $500,000**   $480,000**",
            "Funded ratio   81.0%   77.0%",
        ),
    ],
    ids=["pipe-delimited", "space-delimited"],
)
def test_repeated_footnote_markers_in_value_cells_keep_table_rows(
    header_line: str,
    aal_line: str,
    funded_line: str,
) -> None:
    """#1159: stacked footnote asterisks on currency cells must not drop the row."""
    rows = _extract_table_rows(
        page_number=1,
        lines=[header_line, aal_line, funded_line],
        target_year="2024",
    )
    assert len(rows) == 2
    assert rows[0]["label"] == "AAL"
    assert rows[1]["label"] == "Funded ratio"
    assert rows[1]["value"] == "81.0%"


def test_doc_lineage_stage_ignores_double_spaced_prose_table_split() -> None:
    document = DocLineagePages(
        page_lines=(
            (
                1,
                (
                    "Pension Plan Actuarial Summary (in thousands)",
                    "The funded ratio  was 81.0% for 2024,  compared to 77.0% in 2023.",
                    "AAL: $500,000",
                    "AVA: $405,000",
                    "Discount rate: 6.75%",
                    "Employer contribution rate: 14.2%",
                    "Employee contribution rate: 7.5%",
                    "Participant count: 21,408",
                ),
            ),
        ),
        pages_recognized=1,
        pages_unreadable=0,
    )
    with (
        patch("pension_data.parser.pdf_pipeline.find_spec", return_value=object()),
        patch("pension_data.parser.doc_lineage_backend.extract", return_value=document),
    ):
        parsed = parse_pdf_to_funded_input(
            PDFParserInput(
                source_document_id="doc:lineage-prose",
                source_url="https://example.org/report.pdf",
                effective_date="2024-06-30",
                ingestion_date="2026-12-24",
                default_money_unit_scale="thousand_usd",
                pdf_bytes=b"stub",
                parser_backend="doc-lineage",
                plan_period="FY2024",
            )
        )
    assert parsed.raw is not None
    facts, diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    by_metric = {fact.metric_name: fact.normalized_value for fact in facts}
    assert by_metric["funded_ratio"] == pytest.approx(0.81)
    assert not any(
        d.code == "ambiguous_metric" and d.metric_name == "funded_ratio" for d in diagnostics
    )


def test_wide_ten_year_schedule_rows_are_not_rejected_as_prose() -> None:
    """Wide multi-year schedules exceeding 16 words remain structured table rows."""
    rows = _extract_table_rows(
        page_number=3,
        lines=[
            "Fiscal year   2015   2016   2017   2018   2019   2020   2021   2022   2023   2024",
            (
                "Total pension liability (net of fiduciary position)"
                "   $100   $110   $120   $130   $140   $150   $160   $170   $180   $190"
            ),
            (
                "Actuarial accrued liability (AAL) as of June 30"
                "   $310,000   $325,000   $340,000   $355,000   $370,000"
                "   $390,000   $410,000   $440,000   $480,000   $500,000"
            ),
            (
                "Funded ratio   68.0%   69.5%   71.0%   72.5%   74.0%"
                "   75.0%   76.0%   76.5%   77.0%   81.0%"
            ),
        ],
        target_year="2024",
    )
    assert len(rows) == 2
    assert rows[0]["label"] == "Actuarial accrued liability (AAL) as of June 30"
    assert rows[0]["value"] == "$500,000"
    assert rows[0]["2015"] == "$310,000"
    assert rows[0]["2024"] == "$500,000"
    assert rows[1]["label"] == "Funded ratio"
    assert rows[1]["value"] == "81.0%"
    assert rows[1]["2023"] == "77.0%"
    assert rows[1]["2024"] == "81.0%"


@pytest.mark.parametrize(
    "aal_label",
    [
        "AAL (U.S. Dollars)",
        (
            "Actuarial accrued liability for active members and beneficiaries including"
            " inactive members entitled to benefits not yet payable"
        ),
    ],
    ids=["internal-abbreviation", "label-over-16-words"],
)
def test_structured_aal_row_keeps_descending_year_headers_for_funded_ratio(
    aal_label: str,
) -> None:
    """Abbreviated or long metric labels with table values keep the year headers active."""
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Fiscal year   2024   2023",
            f"{aal_label}   $500,000   $480,000",
            "Funded ratio   81.0%   77.0%",
        ],
        target_year="2024",
    )
    assert len(rows) == 2
    assert rows[0]["label"] == aal_label
    assert rows[0]["value"] == "$500,000"
    assert rows[0]["2024"] == "$500,000"
    assert rows[0]["2023"] == "$480,000"
    assert rows[1]["label"] == "Funded ratio"
    assert rows[1]["value"] == "81.0%"
    assert rows[1]["2024"] == "81.0%"
    assert rows[1]["2023"] == "77.0%"


@pytest.mark.parametrize("separator", [" | ", "   "], ids=["pipe", "space"])
def test_parenthetical_description_and_placeholder_rows_keep_year_headers(
    separator: str,
) -> None:
    """Parenthetical label notes stay valid; placeholder-only rows keep the year headers."""
    aal_label = "Actuarial accrued liability (benefits are not yet payable)"
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            separator.join(["Fiscal year", "2024", "2023"]),
            separator.join([aal_label, "$500,000", "$480,000"]),
            separator.join(["Employee contribution rate", "N/A", "N/A"]),
            separator.join(["Funded ratio", "81.0%", "77.0%"]),
        ],
        target_year="2024",
    )
    assert [row["label"] for row in rows] == [aal_label, "Funded ratio"]
    assert rows[0]["value"] == "$500,000"
    assert rows[1]["value"] == "81.0%"
    assert rows[1]["2024"] == "81.0%"


def _issue_1243_schedule_lines(*, separator: str, funded_line: str, adc_line: str) -> list[str]:
    return [
        "Schedule (in thousands)",
        separator.join(["Fiscal year", "2024", "2023"]),
        adc_line,
        funded_line,
        separator.join(["AAL", "$500,000", "$480,000"]),
        separator.join(["AVA", "$405,000", "$369,600"]),
        separator.join(["Discount rate", "6.75%", "7.00%"]),
        separator.join(["Employer contribution rate", "14.2%", "13.9%"]),
        separator.join(["Employee contribution rate", "7.5%", "7.5%"]),
        separator.join(["Participant count", "21,408", "21,100"]),
    ]


@pytest.mark.parametrize("separator", [" | ", "   "], ids=["pipe", "space"])
def test_all_blank_metric_row_keeps_year_headers_for_funded_ratio(
    separator: str, tmp_path: Path
) -> None:
    """#1243: blank ADC-rate row must not clear descending FY2024/FY2023 headers."""
    funded_line = separator.join(["Funded ratio", "81.0%", "77.0%"])
    adc_line = separator.join(["ADC rate", "", ""]) if separator == " | " else "ADC rate"
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            separator.join(["Fiscal year", "2024", "2023"]),
            adc_line,
            funded_line,
        ],
        target_year="2024",
    )
    assert len(rows) == 1
    assert rows[0]["label"] == "Funded ratio"
    assert rows[0]["value"] == "81.0%"
    assert rows[0]["2024"] == "81.0%"
    assert rows[0]["2023"] == "77.0%"

    pdf_path = tmp_path / f"issue_1243_blank_adc_row_{separator.strip() or 'pipe'}.pdf"
    pdf_path.write_bytes(
        _build_text_pdf(
            _issue_1243_schedule_lines(
                separator=separator, funded_line=funded_line, adc_line=adc_line
            )
        )
    )
    artifacts = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=pdf_path,
            plan_id="T",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "issue_1243_blank_adc_out",
        run_id="issue_1243_blank_adc_row",
    )
    stored_rows = json.loads(
        Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
    )
    by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
    by_method = {row["metric_name"]: row["extraction_method"] for row in stored_rows}
    assert by_metric["funded_ratio"] == pytest.approx(0.81)
    assert by_method["funded_ratio"] == "table_lookup"

    reportlab_pdf = tmp_path / "issue_1243_blank_adc_reportlab.pdf"
    reportlab_pdf.write_bytes(
        _build_reportlab_style_pdf(
            [
                separator.join(["Fiscal year", "2024", "2023"]),
                adc_line,
                funded_line,
            ]
        )
    )
    parsed = parse_pdf_to_funded_input(
        PDFParserInput(
            source_document_id="doc:issue-1243-blank-adc",
            source_url="https://example.org/report.pdf",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="thousand_usd",
            pdf_bytes=reportlab_pdf.read_bytes(),
            parser_backend="legacy",
            plan_period="FY2024",
        )
    )
    assert parsed.raw is not None
    facts, _ = extract_funded_and_actuarial_metrics(
        plan_id="T",
        plan_period="FY2024",
        raw=parsed.raw,
    )
    funded_fact = next(fact for fact in facts if fact.metric_name == "funded_ratio")
    assert funded_fact.normalized_value == pytest.approx(0.81)
    assert funded_fact.extraction_method == "table_lookup"


@pytest.mark.parametrize("separator", [" | ", "   "], ids=["pipe", "space"])
def test_parenthetical_value_annotation_keeps_multi_year_funded_ratio(
    separator: str, tmp_path: Path
) -> None:
    """#1243: one annotated value cell must not drop the whole pipe/space table row."""
    funded_line = separator.join(["Funded ratio", "77.0% (restated)", "81.0%"])
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            separator.join(["Fiscal year", "2023", "2024"]),
            funded_line,
        ],
        target_year="2024",
    )
    assert len(rows) == 1
    assert rows[0]["value"] == "81.0%"
    assert rows[0]["2023"] == "77.0% (restated)"
    assert rows[0]["2024"] == "81.0%"

    pdf_path = tmp_path / f"issue_1243_restated_{separator.strip() or 'pipe'}.pdf"
    pdf_path.write_bytes(
        _build_text_pdf(
            [
                "Schedule (in thousands)",
                separator.join(["Fiscal year", "2023", "2024"]),
                funded_line,
                separator.join(["AAL", "$480,000", "$500,000"]),
                separator.join(["AVA", "$369,600", "$405,000"]),
                separator.join(["Discount rate", "7.00%", "6.75%"]),
                separator.join(["Employer contribution rate", "13.9%", "14.2%"]),
                separator.join(["Employee contribution rate", "7.5%", "7.5%"]),
                separator.join(["Participant count", "21,100", "21,408"]),
            ]
        )
    )
    artifacts = run_one_pdf_pilot(
        pilot_input=resolve_one_pdf_pilot_input(
            pdf_path=pdf_path,
            plan_id="T",
            plan_period="FY2024",
            effective_date="2024-06-30",
            ingestion_date="2026-12-31",
            default_money_unit_scale="thousand_usd",
        ),
        output_root=tmp_path / "issue_1243_restated_out",
        run_id="issue_1243_restated_annotation",
    )
    stored_rows = json.loads(
        Path(artifacts["staging_core_metrics_json"]).read_text(encoding="utf-8")
    )
    by_metric = {row["metric_name"]: row["normalized_value"] for row in stored_rows}
    by_method = {row["metric_name"]: row["extraction_method"] for row in stored_rows}
    assert by_metric["funded_ratio"] == pytest.approx(0.81)
    assert by_method["funded_ratio"] == "table_lookup"


def test_table_value_cell_pattern_matches_many_short_annotations_quickly() -> None:
    """Repeated short footnote markers must not stall table-cell regex matching."""
    cell = "81.0% " + " ".join(["(a)"] * 28) + " x"
    started = time.perf_counter()
    assert _TABLE_VALUE_CELL_PATTERN.fullmatch(cell) is None
    assert time.perf_counter() - started < 0.25


def test_double_spaced_colon_row_keeps_split_annotation_and_currency_suffix() -> None:
    rows = _extract_table_rows(
        page_number=1,
        lines=[
            "Funded ratio:   81.0%   (a)",
            "AAL:   $500,000   USD",
        ],
        target_year="2024",
    )
    assert [(row["label"], row["value"]) for row in rows] == [
        ("Funded ratio", "81.0% (a)"),
        ("AAL", "$500,000 USD"),
    ]
    assert _extract_table_rows(page_number=1, lines=["Funded ratio:  81.0%  (audited)"]) == []


def test_blocked_colon_row_with_prose_suffix_skips_metric_like_fallback() -> None:
    assert (
        _extract_table_rows(
            page_number=1,
            lines=["Notes:   Funded ratio 81.0%   preliminary"],
            target_year="2024",
        )
        == []
    )
