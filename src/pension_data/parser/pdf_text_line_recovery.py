"""Recover label/value rows when positioned PDF text decodes as split lines."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pypdf import PageObject

_VALUE_TOKEN_PATTERN = re.compile(r"[-+]?\$?\d[\d,]*(?:\.\d+)?%?")
_METRIC_HINTS: tuple[str, ...] = (
    "funded ratio",
    "funding ratio",
    "aal",
    "actuarial accrued liability",
    "ava",
    "actuarial value of assets",
    "discount rate",
    "assumed return",
    "employer contribution rate",
    "adc rate",
    "employee contribution rate",
    "participant count",
    "active participants",
)


def _looks_like_metric_label(label: str) -> bool:
    lowered = label.lower()
    return any(hint in lowered for hint in _METRIC_HINTS)


def _metric_like_row_from_line(line: str) -> tuple[str, str] | None:
    lowered = line.lower()
    if any(token in lowered for token in (" was ", " were ", " is ", " are ", " remained ")):
        return None
    if len(line.split()) > 16:
        return None

    for hint in sorted(_METRIC_HINTS, key=len, reverse=True):
        hint_index = lowered.find(hint)
        if hint_index == -1:
            continue
        tail = line[hint_index + len(hint) :]
        value_match = _VALUE_TOKEN_PATTERN.search(tail)
        if value_match is None:
            continue
        label = line[hint_index : hint_index + len(hint)]
        value = value_match.group(0)
        unit_match = re.match(
            r"\s*(million|billion|thousand|mn|bn)\b",
            tail[value_match.end() :],
            re.IGNORECASE,
        )
        if unit_match is not None:
            value += " " + unit_match.group(1)
        if "%" in tail[value_match.start() : value_match.end() + 4] and not value.endswith("%"):
            value += "%"
        return (label, value)
    return None


def line_is_value_only(line: str) -> bool:
    stripped = line.strip()
    if not stripped or _looks_like_metric_label(stripped):
        return False
    return (
        bool(_VALUE_TOKEN_PATTERN.search(stripped)) and _metric_like_row_from_line(stripped) is None
    )


def line_is_orphan_metric_label(line: str) -> bool:
    if _metric_like_row_from_line(line) is not None:
        return False
    return _looks_like_metric_label(line)


def page_lines_have_orphan_label_value_pairs(lines: Sequence[str]) -> bool:
    return any(
        line_is_orphan_metric_label(lines[index]) and line_is_value_only(lines[index + 1])
        for index in range(len(lines) - 1)
    )


def join_orphan_label_value_pairs(lines: Sequence[str]) -> tuple[str, ...]:
    joined: list[str] = []
    index = 0
    while index < len(lines):
        if (
            index + 1 < len(lines)
            and line_is_orphan_metric_label(lines[index])
            and line_is_value_only(lines[index + 1])
        ):
            joined.append(f"{lines[index].strip()} {lines[index + 1].strip()}")
            index += 2
            continue
        joined.append(lines[index])
        index += 1
    return tuple(joined)


def extract_pypdf_page_text(page: PageObject) -> str:
    """Prefer layout extraction when plain pypdf text splits positioned columns."""
    plain = page.extract_text() or ""
    normalized_plain_lines = tuple(line.strip() for line in plain.splitlines() if line.strip())
    if not page_lines_have_orphan_label_value_pairs(normalized_plain_lines):
        return plain

    layout = page.extract_text(extraction_mode="layout") or ""
    if layout.strip():
        return layout

    return "\n".join(join_orphan_label_value_pairs(normalized_plain_lines))
