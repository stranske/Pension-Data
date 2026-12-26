"""Unit tests for positioned PDF label/value line recovery."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pytest
from pypdf import PdfReader, PdfWriter

from pension_data.parser.pdf_text_line_recovery import (
    extract_pypdf_page_text,
    join_orphan_label_value_pairs,
    line_is_orphan_metric_label,
    line_is_value_only,
    page_lines_have_orphan_label_value_pairs,
)

TWO_COLUMN_FIXTURE = Path(__file__).parent / "fixtures" / "two_column_positioned_metrics.pdf"


def _single_page_pdf_bytes(fixture_path: Path, page_index: int) -> bytes:
    reader = PdfReader(fixture_path)
    writer = PdfWriter()
    writer.add_page(reader.pages[page_index])
    buffer = BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


@pytest.mark.parametrize(
    ("page_index", "label_x", "value_x"),
    (
        (0, 60, 330),
        (1, 40, 400),
    ),
)
def test_fixture_pages_use_expected_column_positions(
    page_index: int, label_x: int, value_x: int
) -> None:
    reader = PdfReader(TWO_COLUMN_FIXTURE)
    contents = reader.pages[page_index].get_contents()
    assert contents is not None
    stream = contents.get_data().decode("latin-1")
    assert f"1 0 0 1 {label_x} 750 Tm (Funded ratio)" in stream
    assert f"1 0 0 1 {value_x} 750 Tm (80.0%)" in stream


def test_join_orphan_label_value_pairs_merges_split_metric_rows() -> None:
    lines = ("Funded ratio", "80.0%", "Discount rate", "6.8%", "Narrative sentence only.")
    assert page_lines_have_orphan_label_value_pairs(lines)
    assert join_orphan_label_value_pairs(lines) == (
        "Funded ratio 80.0%",
        "Discount rate 6.8%",
        "Narrative sentence only.",
    )


def test_line_classifiers_ignore_inline_metric_rows() -> None:
    assert line_is_orphan_metric_label("Funded ratio") is True
    assert line_is_value_only("80.0%") is True
    assert line_is_orphan_metric_label("Funded ratio 80.0%") is False
    assert line_is_value_only("Funded ratio 80.0%") is False


@pytest.mark.parametrize("page_index", (0, 1))
def test_extract_pypdf_page_text_joins_positioned_columns(page_index: int) -> None:
    reader = PdfReader(TWO_COLUMN_FIXTURE)
    text = extract_pypdf_page_text(reader.pages[page_index])
    lowered = text.lower()
    assert "funded ratio" in lowered and "80.0%" in lowered
    assert "participant count" in lowered and "132000" in lowered
    assert (
        page_lines_have_orphan_label_value_pairs(
            tuple(line.strip() for line in text.splitlines() if line.strip())
        )
        is False
    )


def test_single_page_fixture_bytes_cover_both_spacing_variants() -> None:
    for page_index in (0, 1):
        pdf_bytes = _single_page_pdf_bytes(TWO_COLUMN_FIXTURE, page_index)
        reader = PdfReader(BytesIO(pdf_bytes))
        assert len(reader.pages) == 1
