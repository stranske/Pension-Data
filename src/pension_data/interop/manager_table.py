"""Extract manager names from pension report portfolio tables."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

from pypdf import PdfReader
from pypdf.errors import PdfReadError

from pension_data.normalize.financial_units import UnitScale, replace_unit_scale_currency
from pension_data.normalize.numeric_parsing import (
    _HEADING_PLACEHOLDER_NUMBER_PATTERN,
    _has_parseable_metric_number,
    _heading_scale_narrative_prose,
    detect_currency,
    detect_heading_money_scale,
)

_ASSET_CLASSES: tuple[str, ...] = (
    "Fixed Income",
    "Private Equity",
    "Real Estate",
    "Hedge Fund",
    "Other Assets",
    "Cash & Cash Eq.",
    "Equity",
    "Cash",
)
_ASSET_CLASS_ALT = "|".join(re.escape(asset_class) for asset_class in _ASSET_CLASSES)
_ROW_TAIL_PATTERN = re.compile(
    rf"\s+(?P<asset_class>{_ASSET_CLASS_ALT})\s+"
    r"(?P<fair_value>[\d,]+|-\$?|-)\s+"
    r"(?P<pct1>[\d.]+%)\s+(?P<pct2>[\d.]+%)\s*$"
)


@dataclass(frozen=True, slots=True)
class ManagerRow:
    name: str
    asset_class: str
    page: int
    fair_value: float | None = None
    fair_value_unit: UnitScale | None = None


def _parse_fair_value(token: str) -> float | None:
    stripped = token.strip()
    if stripped in {"-", "-$"}:
        return 0.0
    try:
        return float(stripped.replace(",", ""))
    except ValueError:
        return None


def _parse_manager_line(line: str) -> tuple[str, str, float | None] | None:
    if not line or line == line.lstrip():
        return None
    match = _ROW_TAIL_PATTERN.search(line)
    if match is None:
        return None
    name = line[: match.start()].strip()
    if not name:
        return None
    return name, match.group("asset_class"), _parse_fair_value(match.group("fair_value"))


_MULTI_COLUMN_SPLIT_PATTERN = re.compile(r"\s{2,}|\|")
_CURRENCY_NUMBER_PATTERN = re.compile(r"(?:c\$|us\$|\$|€|£)\s*[-+]?\d", re.IGNORECASE)
_PERCENT_NUMBER_PATTERN = re.compile(r"\d+(?:\.\d+)?%")
_COLON_VALUE_START_PATTERN = re.compile(
    r"^\s*[-+]?(?:(?:c\$|us\$|\$|€|£)\s*)?\d",
    re.IGNORECASE,
)
_SCALE_CUE_PATTERN = re.compile(
    r"(?:\b(?:thousands?|millions?|billions?)\b|000(?:'?s)?)\s*\)?",
    re.IGNORECASE,
)
_STANDALONE_UNIT_NOTE_PATTERN = re.compile(
    r"^\s*(?:"
    r"note\s*:\s*(?:all\s+)?"
    r"|all\s+"
    r"|(?:dollar|currency|monetary|reporting)?\s*"
    r"(?:amounts?|values?|figures?|balances?|dollars?|units?)\b"
    r"|(?:expressed|reported|stated|presented)\s+in\b"
    r"|in\s+(?:thousands?|millions?|billions?|000(?:'?s)?)\b"
    r"|(?:thousands?|millions?|billions?)\s+of\b"
    r"|\("
    r")",
    re.IGNORECASE,
)


_UNSCALED_CURRENCY_HEADING_PATTERN = re.compile(
    r"(?:\(\s*in\s+(?:(?:whole|exact|actual)\s+)?"
    r"(?:u\.?s\.?\s+dollars?|canadian\s+dollars?|dollars?|euros?|pounds?\s+sterling|usd|cad|eur|gbp)"
    r"\s*\))"
    r"|(?:\b(?:amounts?|values?|figures?|balances?)\b(?:\s+(?:are|shown))?"
    r"\s+(?:(?:expressed|reported|stated|presented)\s+)?in\s+"
    r"(?:(?:whole|exact|actual)\s+)?"
    r"(?:u\.?s\.?\s+dollars?|canadian\s+dollars?|dollars?|euros?|pounds?\s+sterling|usd|cad|eur|gbp)\b)"
    r"|(?:^\s*in\s+(?:(?:whole|exact|actual)\s+)?"
    r"(?:u\.?s\.?\s+dollars?|canadian\s+dollars?|dollars?|euros?|pounds?\s+sterling|usd|cad|eur|gbp)\s*\.?\s*$)",
    re.IGNORECASE,
)


def _detect_unscaled_heading_scale(line: str) -> UnitScale | None:
    """Return base-unit scale when a heading explicitly states unscaled currency (e.g. 'in dollars')."""
    if _UNSCALED_CURRENCY_HEADING_PATTERN.search(line) is None:
        return None
    return "usd"


def _line_carries_data_value(line: str) -> bool:
    """Return true when a line carries a metric figure rather than a pure heading."""
    if not _has_parseable_metric_number(line):
        return False
    stripped = _HEADING_PLACEHOLDER_NUMBER_PATTERN.sub("", line)
    if _CURRENCY_NUMBER_PATTERN.search(stripped) or _PERCENT_NUMBER_PATTERN.search(stripped):
        return True
    columns = [col.strip() for col in _MULTI_COLUMN_SPLIT_PATTERN.split(stripped) if col.strip()]
    if len(columns) >= 2 and any(_has_parseable_metric_number(col) for col in columns[1:]):
        return True
    if ":" in stripped:
        _, after_colon = stripped.split(":", maxsplit=1)
        if _COLON_VALUE_START_PATTERN.match(after_colon) and _has_parseable_metric_number(
            after_colon
        ):
            return True
    for match in _SCALE_CUE_PATTERN.finditer(stripped):
        if _has_parseable_metric_number(stripped[match.end() :]):
            return True
    return False


def _detect_line_money_scales(lines: Sequence[str], page_text: str) -> list[UnitScale | None]:
    """Return the heading-declared money scale in scope for each line of a page.

    A heading declaration applies to lines following it until the next declaration.
    Manager data rows and non-heading metric rows do not replace the active scale.
    Lines above the first declaration inherit it only when the page's sole declared
    scale is a standalone page-level unit note (such as a footer note).
    """
    scales: list[UnitScale | None] = []
    current: UnitScale | None = None
    declared: list[tuple[UnitScale, bool]] = []
    previous_unmatched_line = ""

    for line in lines:
        if _parse_manager_line(line) is not None or not line.strip():
            previous_unmatched_line = ""
            scales.append(current)
            continue

        candidate_line = line
        joined_from_previous = False
        heading_scale = detect_heading_money_scale(line) or _detect_unscaled_heading_scale(line)
        if heading_scale is None and previous_unmatched_line:
            stripped_line = line.lstrip()
            if not _heading_scale_narrative_prose(stripped_line):
                joined_line = f"{previous_unmatched_line} {line}"
                if not _heading_scale_narrative_prose(joined_line.lstrip()):
                    joined_scale = detect_heading_money_scale(
                        joined_line
                    ) or _detect_unscaled_heading_scale(joined_line)
                    if joined_scale is not None:
                        heading_scale = joined_scale
                        candidate_line = joined_line
                        joined_from_previous = True

        if heading_scale is not None and _line_carries_data_value(candidate_line):
            previous_unmatched_line = ""
            scales.append(current)
            continue

        if heading_scale is not None:
            currency = detect_currency(page_text, fallback="usd", hint=candidate_line)
            resolved_scale = replace_unit_scale_currency(heading_scale, currency=currency)
            current = resolved_scale
            is_standalone = _STANDALONE_UNIT_NOTE_PATTERN.match(candidate_line) is not None and (
                joined_from_previous
                or not previous_unmatched_line
                or _STANDALONE_UNIT_NOTE_PATTERN.match(previous_unmatched_line) is not None
            )
            declared.append((resolved_scale, is_standalone))
            previous_unmatched_line = ""
        else:
            previous_unmatched_line = "" if _line_carries_data_value(line) else line
        scales.append(current)

    distinct_scales = {scale for scale, _ in declared}
    if len(distinct_scales) == 1 and all(is_standalone for _, is_standalone in declared):
        sole_scale = next(iter(distinct_scales))
        return [scale or sole_scale for scale in scales]
    return scales


def discover_manager_table_pages(pdf_bytes: bytes) -> tuple[int, ...]:
    """Return zero-based page indices whose extracted text contains manager table rows."""
    if b"%PDF-" not in pdf_bytes[:1024]:
        return ()
    try:
        reader = PdfReader(BytesIO(pdf_bytes), strict=False)
    except (PdfReadError, OSError, ValueError):
        return ()
    pages: list[int] = []
    for page_index, page in enumerate(reader.pages):
        try:
            page_text = page.extract_text() or ""
        except (PdfReadError, OSError, ValueError):
            continue
        if any(_parse_manager_line(line) is not None for line in page_text.splitlines()):
            pages.append(page_index)
    return tuple(pages)


def extract_manager_rows_from_bytes(pdf_bytes: bytes, page_index: int) -> list[ManagerRow]:
    """Return portfolio manager rows from one PDF page using an in-memory byte buffer."""
    reader = PdfReader(BytesIO(pdf_bytes), strict=False)
    if page_index < 0 or page_index >= len(reader.pages):
        return []
    page_text = reader.pages[page_index].extract_text() or ""
    lines = page_text.splitlines()
    line_scales = _detect_line_money_scales(lines, page_text)
    rows: list[ManagerRow] = []
    for line, money_scale in zip(lines, line_scales, strict=True):
        parsed = _parse_manager_line(line)
        if parsed is None:
            continue
        name, asset_class, fair_value = parsed
        rows.append(
            ManagerRow(
                name=name,
                asset_class=asset_class,
                page=page_index,
                fair_value=fair_value,
                fair_value_unit=money_scale if fair_value is not None else None,
            )
        )
    return rows


def extract_manager_rows(pdf_path: Path | str, page_index: int) -> list[ManagerRow]:
    """Return portfolio manager rows from a single PDF page (zero-based index)."""
    return extract_manager_rows_from_bytes(Path(pdf_path).read_bytes(), page_index)
