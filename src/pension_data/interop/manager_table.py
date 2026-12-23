"""Extract manager names from pension report portfolio tables."""

from __future__ import annotations

import re
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

from pypdf import PdfReader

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


def _parse_manager_line(line: str) -> tuple[str, str] | None:
    if not line or line == line.lstrip():
        return None
    match = _ROW_TAIL_PATTERN.search(line)
    if match is None:
        return None
    name = line[: match.start()].strip()
    if not name:
        return None
    return name, match.group("asset_class")


def extract_manager_rows_from_bytes(pdf_bytes: bytes, page_index: int) -> list[ManagerRow]:
    """Return portfolio manager rows from one PDF page using an in-memory byte buffer."""
    reader = PdfReader(BytesIO(pdf_bytes), strict=False)
    if page_index < 0 or page_index >= len(reader.pages):
        return []
    page_text = reader.pages[page_index].extract_text() or ""
    rows: list[ManagerRow] = []
    for line in page_text.splitlines():
        parsed = _parse_manager_line(line)
        if parsed is None:
            continue
        name, asset_class = parsed
        rows.append(ManagerRow(name=name, asset_class=asset_class, page=page_index))
    return rows


def extract_manager_rows(pdf_path: Path | str, page_index: int) -> list[ManagerRow]:
    """Return portfolio manager rows from a single PDF page (zero-based index)."""
    return extract_manager_rows_from_bytes(Path(pdf_path).read_bytes(), page_index)
