"""Extract manager names from pension report portfolio tables."""

from __future__ import annotations

import re
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

from pypdf import PdfReader
from pypdf.errors import PdfReadError

from pension_data.normalize.financial_units import UnitScale, replace_unit_scale_currency
from pension_data.normalize.numeric_parsing import detect_currency, detect_heading_money_scale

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


def _detect_page_money_scale(page_text: str) -> UnitScale | None:
    header_lines: list[str] = []
    detected_scale: UnitScale | None = None
    for line in page_text.splitlines():
        if _parse_manager_line(line) is not None:
            break
        header_lines.append(line)
        if detected_scale is None:
            detected_scale = detect_heading_money_scale(line)
    if detected_scale is None:
        return None
    currency = detect_currency("\n".join(header_lines), fallback="usd")
    return replace_unit_scale_currency(detected_scale, currency=currency)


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
    money_scale = _detect_page_money_scale(page_text)
    rows: list[ManagerRow] = []
    for line in page_text.splitlines():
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
