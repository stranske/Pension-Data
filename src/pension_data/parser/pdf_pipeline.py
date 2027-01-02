"""Deterministic PDF parser pipeline with text/table/OCR fallback stages."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from importlib.util import find_spec
from io import BytesIO
from math import hypot, isfinite
from typing import Any, Literal

from pypdf import PdfReader
from stranske_pdf_extract.contract import EscalationEvent, ParserAttempt
from stranske_pdf_extract.orchestration import ParserStage, run_fallback_chain

from pension_data.db.models.funded_actuarial import (
    FUNDED_ACTUARIAL_REQUIRED_METRICS,
    FundedActuarialMetricName,
)
from pension_data.extract.actuarial.metrics import (
    DURATION_UNIT_SUFFIX_PATTERN,
    TABLE_ROW_AMBIGUITY_KEY,
    TABLE_ROW_MONEY_SCALE_KEY,
    TABLE_ROW_SOURCE_INDEX_KEY,
    RawFundedActuarialInput,
    extract_funded_and_actuarial_metrics,
    extract_plan_period_year,
)
from pension_data.normalize.financial_units import UnitScale
from pension_data.normalize.numeric_parsing import (
    _detect_explicit_currency,
    _heading_scale_narrative_prose,
    detect_heading_money_scale,
    explicit_money_scale,
    is_money_unit_heading,
    parse_numeric_token,
)
from pension_data.normalize.ratio_normalization import to_ratio
from pension_data.parser.hybrid_backend import (
    HybridBackendConfig,
    HybridBackendResult,
    ParserBackend,
    run_hybrid_table_extraction,
)

_TEXT_TOKEN_PATTERN = re.compile(r"\((?P<token>(?:\\(?:\r\n|[\r\n]|.)|[^\\)])+)\)\s*Tj")
_TEXT_ARRAY_PATTERN = re.compile(r"\[(?P<array>(?:\\.|[^\]])*)\]\s*TJ", re.DOTALL)
_STRING_TOKEN_PATTERN = re.compile(r"\((?P<token>(?:\\(?:\r\n|[\r\n]|.)|[^\\)])+)\)")
_PAGE_MARKER_PATTERN = re.compile(r"(?m)^\s*%%Page:\s*\d+\s+\d+\s*$")
_PAGE_FOOTER_LINE_PATTERN = re.compile(r"(?i)^page\s+\d{1,4}\s*$")
_TABLE_SPLIT_PATTERN = re.compile(r"\s{2,}|\|")
_NON_PRINTABLE_PATTERN = re.compile(r"[^\x20-\x7E€£]")
_VALUE_TOKEN_PATTERN = re.compile(
    r"[-+]?(?:(?:cad|eur|gbp|usd)\s+|(?:c\$|us\$|\$|€|£)\s*)?\d[\d,]*(?:\.\d+)?%?"
    r"(?:\s*(?:c\$|us\$|\$|€|£)(?!\d))?",
    re.IGNORECASE,
)
_LEADING_MONEY_UNIT_ANNOTATION_PATTERN = re.compile(
    r"\s*(\([^()]*\)|in\s+(?:(?:thousand|million|billion)s\b|000(?:'?s)?(?![\w]|[,.]\d)))",
    re.IGNORECASE,
)
_MONEY_CONTEXT_LINE_PATTERN = re.compile(
    r"\b(?:dollars?|cad|eur|euros?|gbp|pounds?\s+sterling|usd)\b|c\$|us\$|€|£",
    re.IGNORECASE,
)
_YEAR_HEADER_PATTERN = re.compile(r"^(?:fy\s*)?(?P<year>(?:19|20)\d{2})$", re.IGNORECASE)
_TABLE_NUMBER_HEADING_PATTERN = re.compile(r"(?i)^table\s+\d+\b")
_TABLE_DATE_OR_PERIOD_HEADER_PATTERN = re.compile(
    r"(?:\d{1,2}/\d{1,2}/(?:19|20)\d{2}|(?:19|20)\d{2}-\d{2}-\d{2}|\d+\s*[- ]\s*years?)",
    re.IGNORECASE,
)
_EXPLICIT_CURRENCY_TABLE_CELL_PATTERN = re.compile(
    r"(?:c\$|us\$|\$|€|£|\b(?:usd|cad|eur|gbp)\b)",
    re.IGNORECASE,
)
_MONEY_UNIT_HEADER_LABEL_PATTERN = re.compile(
    r"^(?:(?:all|dollar|monetary|financial|u\.?s\.?|canadian|usd|cad|eur|gbp)\s+)*"
    r"(?:amounts?|dollars?|values?|figures?|units?|currency|\$|€|£)"
    r"(?:\s+(?:shown|reported|stated|expressed|presented))?$",
    re.IGNORECASE,
)
_PROSE_INDICATOR_PATTERN = re.compile(
    r"\b(?:was|were|is|are|remained|remains|increased|decreased|improved|declined|"
    r"rose|fell|stood|reached|totaled|equaled|equals|exceeded|exceeds|dropped|grew)\b"
    r"|\b(?:compared\s+to|(?:up|down)\s+from)\b",
    re.IGNORECASE,
)
_SENTENCE_SPLIT_PATTERN = re.compile(r"[.!?]\s+[A-Z]")
_ABBREVIATION_ENDING_PATTERN = re.compile(
    r"(?:(?:^|[\s(])(?:[a-z]\.){1,3}[a-z]\."
    r"|\b(?:est|approx|avg|incl|excl|max|min|no|nos|ltd|inc|corp|co|dept|govt|vs|etc|"
    r"fig|p|pp|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)\.)\s*$",
    re.IGNORECASE,
)
_PARENTHETICAL_SEGMENT_PATTERN = re.compile(r"\([^)]*\)")
_FUNDED_RATIO_LABEL_PATTERN = re.compile(r"\b(?:funded|funding) ratio\b", re.IGNORECASE)
_RATIO_PERCENT_TOKEN = r"[-+]?\d[\d,.]*\s*%"
_FISCAL_YEAR_TOKEN = r"(?:fy\s*)?(?:19|20)\d{2}"
_PARENTHETICAL_YEAR_RATIO_PATTERN = re.compile(
    rf"(?P<ratio>{_RATIO_PERCENT_TOKEN})\s+(?:for|in)\s+(?P<year>{_FISCAL_YEAR_TOKEN})\b"
    rf"|\b(?P<year_first>{_FISCAL_YEAR_TOKEN})(?:\s*[:=]\s*|\s+)(?P<ratio_after_year>{_RATIO_PERCENT_TOKEN})",
    re.IGNORECASE,
)
_ASSUMPTION_PERCENT_PATTERN = re.compile(
    r"\d[\d.,]*\s*%\s+(?:(?:assumed|expected|annual|net|long[- ]term)\s+)*"
    r"(?:discount|interest|investment|return|inflation|growth|salary|mortality|assumption|rate)\b",
    re.IGNORECASE,
)
_STANDALONE_PAREN_VALUE_PATTERN = re.compile(
    r"\(\s*(?:(?:c\$|us\$|\$|€|£)\s*[-+]?\d[\d.,]*"
    r"(?:\s*(?:million|billion|thousand|mn|bn|mm|m|b|k))?"
    r"|[-+]?\d[\d.,]*\s*%)\s*\)",
    re.IGNORECASE,
)
_LABEL_EMBEDDED_VALUE_PATTERN = re.compile(
    r"(?:(?:c\$|us\$|\$|€|£)\s*\d|\d\s*%|\b(?:19|20)\d{2}\s*[:,]\s*\d)",
    re.IGNORECASE,
)
_METRIC_LABEL_TRAILING_TABLE_VALUE_PATTERN = re.compile(
    r"\d{1,3}(?:,\d{3})+(?:\.\d+)?\s*(?:\$)?\s*$",
)
_TABLE_VALUE_CELL_PATTERN = re.compile(
    r"^\s*"
    r"(?:\(\s*)?"
    r"(?:(?:c\$|us\$|\$|€|£|usd|cad|eur|gbp)\s*)?"
    r"[-+]?"
    r"(?:\(\s*)?"
    r"(?:(?:c\$|us\$|\$|€|£)\s*)?"
    r"\d(?:[\d.,]*\d)?"
    r"(?:\s*%)?"
    r"(?:\s*(?:million|billion|thousand|mn|bn|mm|m|b|k|percent|pct)"
    rf"|(?P<duration>{DURATION_UNIT_SUFFIX_PATTERN.pattern}))?"
    r"(?:\s*(?:usd|cad|eur|gbp))?"
    r"(?:\s*(?:c\$|us\$|\$|€|£))?"
    r"(?:\s*\))?"
    r"(?:\s*(?:\([a-z0-9]{1,3}\)|[*†‡]+))?"
    r"\s*$",
    re.IGNORECASE,
)
_TABLE_PLACEHOLDER_CELL_PATTERN = re.compile(
    r"^\s*(?:-|—|–|--|n/?a|nr|tbd|not\s+disclosed|none)\s*$",
    re.IGNORECASE,
)
_PDF_INTERNAL_TOKEN_PATTERN = re.compile(
    r"(?:\bobj\b|endobj|stream|endstream|xref|trailer|startxref|/type|/length|/filter|flatedecode)",
    re.IGNORECASE,
)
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
_METRIC_HINT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (hint, re.compile(rf"(?<![a-zA-Z]){re.escape(hint)}(?![a-zA-Z])", re.IGNORECASE))
    for hint in sorted(_METRIC_HINTS, key=len, reverse=True)
)
_COUNT_METRIC_HINTS: frozenset[str] = frozenset(
    {
        "participant count",
        "active participants",
    }
)
_RUNNING_FOOTER_TITLE_PATTERN = re.compile(
    r"\b(?:schedule|section|exhibit|appendix|statement|summary|report|notes|note\s+to|"
    r"table\s+of|statistical)\b",
    re.IGNORECASE,
)
_METRIC_ROW_VALUE_PREFIX_PATTERN = re.compile(r"^(?:[\s:|]|\([^()]*\))*")
_METRIC_ROW_LABEL_QUALIFIER_PATTERN = re.compile(r"\s+-\s+actuarial\b", re.IGNORECASE)
_METRIC_ROW_GLUED_UNIT_SUFFIX_PATTERN = re.compile(
    r"^(?:millions?|billions?|thousands?|mn|bn|mm|m|b|k|percent|pct|usd|cad|euros?|eur|gbp)"
    r"(?![a-zA-Z])",
    re.IGNORECASE,
)
_METRIC_ROW_CURRENCY_FRAGMENT = (
    r"(?:(?:usd|cad|euros?|eur|gbp|(?:canadian\s+|u\.?s\.?\s+)?dollars?|pounds?\s+sterling)\b"
    r"|(?:c\$|us\$|\$|€|£)(?!\d))"
)
# A unit may follow punctuation or a verb ("4.6, stated in millions"). A pipe ends the cell, so
# it is crossed only into a unit cell ("| in USD millions").
_METRIC_ROW_ADJACENT_UNIT_PATTERN = re.compile(
    r"[\s,;:\[\]-]*(?:\|\s*(?=in\s))?"
    r"(?:(?:stated|expressed|reported|presented|shown|denominated)\s+(?=in\s))?"
    r"(?:(?P<scale>(?:in\s+)?(?:millions?|billions?|thousands?|mn|bn|mm|k)\b"
    r"|in\s+000(?:'?s)?(?![\w]|[,.]\d))"
    rf"|(?:(?P<connector>in|of)\s+)?(?P<currency>{_METRIC_ROW_CURRENCY_FRAGMENT})"
    r"|(?P<annotation>\([^()]*\)))",
    re.IGNORECASE,
)
_METRIC_ROW_TRAILING_CURRENCY_PATTERN = re.compile(
    rf"{_METRIC_ROW_CURRENCY_FRAGMENT}\s*$", re.IGNORECASE
)
_METRIC_ROW_DATE_OR_RANGE_SUFFIX_PATTERN = re.compile(r"^(?:/\d|-\d)")


def _decode_pdf_string_token(token: str) -> str:
    decoded_chars: list[str] = []
    index = 0
    while index < len(token):
        char = token[index]
        if char != "\\":
            decoded_chars.append(char)
            index += 1
            continue

        index += 1
        if index >= len(token):
            decoded_chars.append("\\")
            break
        escape = token[index]
        if escape in {"n", "r", "t", "b", "f"}:
            decoded_chars.append({"n": "\n", "r": "\r", "t": "\t", "b": "\b", "f": "\f"}[escape])
            index += 1
            continue
        if escape in {"\\", "(", ")"}:
            decoded_chars.append(escape)
            index += 1
            continue
        if escape in {"\n", "\r"}:
            # PDF line continuation after trailing backslash.
            if escape == "\r" and index + 1 < len(token) and token[index + 1] == "\n":
                index += 1
            index += 1
            continue
        if escape in {"0", "1", "2", "3", "4", "5", "6", "7"}:
            octal_digits = [escape]
            index += 1
            for _ in range(2):
                if index >= len(token):
                    break
                digit = token[index]
                if digit not in {"0", "1", "2", "3", "4", "5", "6", "7"}:
                    break
                octal_digits.append(digit)
                index += 1
            octal_byte = int("".join(octal_digits), 8) & 0xFF
            decoded_chars.append(bytes((octal_byte,)).decode("cp1252", errors="replace"))
            continue
        decoded_chars.append(escape)
        index += 1
    return "".join(decoded_chars)


@dataclass(frozen=True, slots=True)
class PDFParserInput:
    """Input contract for parsing one pension PDF artifact."""

    source_document_id: str
    source_url: str
    effective_date: str
    ingestion_date: str
    default_money_unit_scale: UnitScale
    pdf_bytes: bytes
    ocr_extract: Callable[[bytes], Sequence[str]] | None = None
    hybrid_config: HybridBackendConfig | None = None
    docling_backend: ParserBackend | None = None
    parser_backend: Literal["auto", "doc-lineage", "legacy"] = "auto"
    doc_lineage_ocr_backend: object | None = None
    plan_period: str | None = None


@dataclass(frozen=True, slots=True)
class ParserStageOutput:
    """Deterministic parser stage output contract."""

    text_blocks: tuple[str, ...]
    text_block_evidence_refs: tuple[str, ...]
    table_rows: tuple[dict[str, str], ...]
    stage_confidence: float
    text_block_money_scales: tuple[UnitScale | None, ...] = ()
    text_block_source_indexes: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class PDFParserResult:
    """End-to-end parser result for funded/actuarial extraction readiness."""

    raw: RawFundedActuarialInput | None
    stage_name: str | None
    stage_confidence: float
    attempts: tuple[ParserAttempt, ...]
    escalation: EscalationEvent | None
    escalation_required: bool
    missing_metrics: tuple[FundedActuarialMetricName, ...]
    actionable_flags: tuple[str, ...]
    provenance_refs: tuple[str, ...]
    hybrid_result: HybridBackendResult | None = None


@dataclass(frozen=True, slots=True)
class _StageCandidate:
    stage_name: str
    output: ParserStageOutput
    raw: RawFundedActuarialInput
    missing_metrics: tuple[FundedActuarialMetricName, ...]


def _dedupe_non_empty(values: Sequence[str]) -> tuple[str, ...]:
    deduped: list[str] = []
    for value in values:
        token = value.strip()
        if not token or token in deduped:
            continue
        deduped.append(token)
    return tuple(deduped)


def _coerce_printable(text: str, *, preserve_column_spaces: bool = False) -> str:
    cleaned = _NON_PRINTABLE_PATTERN.sub(" ", text)
    if preserve_column_spaces:
        return cleaned.strip()
    return " ".join(cleaned.split())


def _looks_like_noise_line(line: str) -> bool:
    lowered = line.lower().strip()
    if not lowered:
        return True
    if lowered.startswith("%pdf"):
        return True
    if lowered in {"xref", "trailer", "startxref", "stream", "endstream", "endobj", "%%eof"}:
        return True
    if _PDF_INTERNAL_TOKEN_PATTERN.search(lowered) and len(lowered.split()) <= 10:
        return True

    letters = sum(char.isalpha() for char in line)
    digits = sum(char.isdigit() for char in line)
    if letters == 0 and digits < 2:
        return True

    return bool(len(line) > 180 and line.count(" ") < 3)


def _normalize_candidate_lines(
    lines: Sequence[str],
    *,
    preserve_column_spaces: bool = False,
) -> list[str]:
    normalized_lines: list[str] = []
    for line in lines:
        normalized = _coerce_printable(line, preserve_column_spaces=preserve_column_spaces)
        collapsed = " ".join(normalized.split()) if preserve_column_spaces else normalized
        if not collapsed or _looks_like_noise_line(collapsed):
            continue
        normalized_lines.append(normalized)
    return normalized_lines


def _split_pages(decoded: str) -> tuple[str, ...]:
    normalized = decoded.replace("\r\n", "\n").replace("\r", "\n")
    if "\f" in normalized:
        return tuple(page for page in normalized.split("\f") if page.strip())

    marked = _PAGE_MARKER_PATTERN.split(normalized)
    if len(marked) > 1:
        pages = [page for page in marked if page.strip()]
        if len(pages) > 1 and pages[0].lstrip().startswith("%PDF"):
            pages = pages[1:]
        return tuple(pages)
    return (normalized,)


def _extract_page_lines(
    page_text: str,
    *,
    preserve_column_spaces: bool = False,
) -> list[str]:
    token_lines: list[tuple[int, str]] = []
    for match in _TEXT_TOKEN_PATTERN.finditer(page_text):
        token_lines.append(
            (
                match.start(),
                _coerce_printable(
                    _decode_pdf_string_token(match.group("token")),
                    preserve_column_spaces=preserve_column_spaces,
                ),
            )
        )
    for match in _TEXT_ARRAY_PATTERN.finditer(page_text):
        raw_array = match.group("array")
        string_parts = [
            _decode_pdf_string_token(part.group("token"))
            for part in _STRING_TOKEN_PATTERN.finditer(raw_array)
        ]
        if not string_parts:
            continue
        token_lines.append(
            (
                match.start(),
                _coerce_printable(
                    "".join(string_parts),
                    preserve_column_spaces=preserve_column_spaces,
                ),
            )
        )

    if token_lines:
        ordered = [line for _, line in sorted(token_lines, key=lambda row: row[0])]
        return _normalize_candidate_lines(
            ordered,
            preserve_column_spaces=preserve_column_spaces,
        )

    return _normalize_candidate_lines(
        page_text.splitlines(),
        preserve_column_spaces=preserve_column_spaces,
    )


def _looks_like_metric_label(label: str) -> bool:
    return any(pattern.search(label) is not None for _, pattern in _METRIC_HINT_PATTERNS)


def _leading_money_unit_annotation(text: str) -> str:
    match = _LEADING_MONEY_UNIT_ANNOTATION_PATTERN.match(text)
    if match is not None and detect_heading_money_scale(match[1]) is not None:
        return match[0]
    return ""


def _ends_with_sentence_punctuation(text: str) -> bool:
    stripped = text.rstrip()
    if not stripped:
        return False
    if stripped.endswith(("!", "?")):
        return True
    if not stripped.endswith(".") or stripped.endswith(".."):
        return False
    return _ABBREVIATION_ENDING_PATTERN.search(stripped) is None


def _has_sentence_boundary(line: str) -> bool:
    for match in _SENTENCE_SPLIT_PATTERN.finditer(line):
        boundary_index = match.start()
        if line[boundary_index] == "." and (
            _ABBREVIATION_ENDING_PATTERN.search(line[: boundary_index + 1]) is not None
        ):
            continue
        return True
    return False


def _looks_like_prose_line(line: str, check_word_limit: bool = True) -> bool:
    if _PROSE_INDICATOR_PATTERN.search(line):
        return True
    if _has_sentence_boundary(line):
        return True
    if _ends_with_sentence_punctuation(line):
        return True
    return check_word_limit and len(line.split()) > 16


def _looks_like_prose_table_label(label: str, check_word_limit: bool = True) -> bool:
    if _STANDALONE_PAREN_VALUE_PATTERN.search(label) is not None:
        return True
    # Parenthetical descriptions ("(benefits are not yet payable)") are not prose.
    without_parens = _PARENTHETICAL_SEGMENT_PATTERN.sub(" ", label)
    if _looks_like_prose_line(without_parens, check_word_limit=check_word_limit):
        return True
    without_assumption_pcts = _ASSUMPTION_PERCENT_PATTERN.sub(" ", without_parens)
    return _LABEL_EMBEDDED_VALUE_PATTERN.search(without_assumption_pcts) is not None


def _looks_like_table_value_cell(cell: str) -> bool:
    return _TABLE_VALUE_CELL_PATTERN.fullmatch(cell) is not None


def _is_duration_table_cell(cell: str) -> bool:
    match = _TABLE_VALUE_CELL_PATTERN.fullmatch(cell)
    return match is not None and match["duration"] is not None


def _table_cell_has_explicit_currency_value(cell: str) -> bool:
    stripped = cell.strip()
    return _looks_like_table_value_cell(stripped) and (
        _EXPLICIT_CURRENCY_TABLE_CELL_PATTERN.search(stripped) is not None
    )


def _looks_like_table_placeholder_cell(cell: str) -> bool:
    return _TABLE_PLACEHOLDER_CELL_PATTERN.fullmatch(cell) is not None


def _has_valid_table_value_cells(cells: Sequence[str]) -> bool:
    return (
        bool(cells)
        and all(
            _looks_like_table_value_cell(cell) or _looks_like_table_placeholder_cell(cell)
            for cell in cells
        )
        and any(_looks_like_table_value_cell(cell) for cell in cells)
    )


def _annotation_states_money_scale(annotation: str) -> bool:
    """True when a parenthetical declares a scale, including "($mm)" but not "($5 million)"."""
    return detect_heading_money_scale(annotation) is not None or (
        explicit_money_scale(annotation) is not None and parse_numeric_token(annotation) is None
    )


def _adjacent_money_units(value: str, suffix: str) -> str:
    """Return the scale and currency printed directly after ``value``.

    Stops at the first other token, so units of the next column are never read. The first
    stated scale and the first stated currency win; repeating that currency
    ("US$4.6 in USD millions") does not hide the scale after it.
    """
    units: list[str] = []
    has_scale = False
    currency = _detect_explicit_currency(value)
    position = 0
    while (match := _METRIC_ROW_ADJACENT_UNIT_PATTERN.match(suffix, position)) is not None:
        if match["scale"] is not None:
            if has_scale:
                break
            token = match["scale"]
            has_scale = True
        elif match["currency"] is not None:
            # "4,600,000 EUR 4,300,000": the code prefixes the next column's amount unless
            # the line also ends in a currency, which shows the codes trail their amounts.
            # "4,600,000 in EUR 4,300,000" always describes the amount before it.
            prefixes_next_amount = (
                match["connector"] is None
                and re.match(r"\s*[-+(]?\d", suffix[match.end() :]) is not None
                and _METRIC_ROW_TRAILING_CURRENCY_PATTERN.search(suffix) is None
            )
            token = match["currency"]
            # A bare "$" or "dollars" names no currency, so a later explicit one still counts.
            stated_currency = _detect_explicit_currency(token)
            if prefixes_next_amount or (
                currency is not None and stated_currency not in {None, currency}
            ):
                break
            currency = currency or stated_currency
        else:
            token = match["annotation"]
            # "457 (k)" names a plan type, not thousands.
            states_scale = token.lower() != "(k)" and _annotation_states_money_scale(token)
            stated_currency = _detect_explicit_currency(token)
            if (
                not (states_scale or stated_currency is not None)
                or (states_scale and has_scale)
                or (stated_currency is not None and currency is not None and not states_scale)
            ):
                break
            has_scale = has_scale or states_scale
            currency = currency or stated_currency
        units.append(token)
        position = match.end()
    return " ".join(units)


def _metric_like_row_from_line(line: str) -> tuple[str, str] | None:
    if _looks_like_prose_line(line):
        return None

    lowered_line = line.lower()
    for hint, pattern in _METRIC_HINT_PATTERNS:
        if hint in {"aal", "actuarial accrued liability"} and "unfunded" in lowered_line:
            continue
        hint_match = pattern.search(line)
        if hint_match is None:
            continue
        hint_index = hint_match.start()
        label_end = hint_match.end()
        qualifier_match = _METRIC_ROW_LABEL_QUALIFIER_PATTERN.match(line, label_end)
        if qualifier_match is not None:
            label_end = qualifier_match.end()
        # A label can carry its own unit. Skip the annotation when locating the value
        # so digits in declarations such as "($000)" and "in 000s" stay out of the value.
        label_end += len(_leading_money_unit_annotation(line[label_end:]))
        tail = line[label_end:]
        prefix_match = _METRIC_ROW_VALUE_PREFIX_PATTERN.match(tail)
        value_offset = prefix_match.end() if prefix_match is not None else 0
        value_match = _VALUE_TOKEN_PATTERN.match(tail, value_offset)
        if value_match is None:
            continue
        label = line[hint_index:label_end]
        prefix_units = [
            match.group(0)
            for match in _PARENTHETICAL_SEGMENT_PATTERN.finditer(tail[:value_offset])
            if (
                _annotation_states_money_scale(match.group(0))
                or _detect_explicit_currency(match.group(0)) is not None
            )
        ]
        if prefix_units:
            label = f"{label} {' '.join(prefix_units)}"
        value = value_match.group(0)
        suffix = tail[value_match.end() :]
        if DURATION_UNIT_SUFFIX_PATTERN.match(suffix):
            continue
        if (
            not value.endswith("%")
            and _METRIC_ROW_DATE_OR_RANGE_SUFFIX_PATTERN.match(suffix) is not None
        ):
            continue
        if (
            suffix
            and suffix[0].isalpha()
            and _METRIC_ROW_GLUED_UNIT_SUFFIX_PATTERN.match(suffix) is None
        ):
            continue
        unit = _adjacent_money_units(value, suffix)
        if unit:
            value += f" {unit}"
        if "%" in tail[value_match.start() : value_match.end() + 4] and not value.endswith("%"):
            value += "%"
        if hint not in _COUNT_METRIC_HINTS and _parse_year_header_token(value) is not None:
            continue
        return (label, value)
    return None


def _is_split_value_line(line: str) -> bool:
    cell = line.strip()
    if _YEAR_HEADER_PATTERN.fullmatch(cell) is not None:
        return False
    return _looks_like_table_value_cell(cell) or _looks_like_table_placeholder_cell(cell)


def _is_split_label_line(line: str) -> bool:
    label = line.strip()
    if not label or not _looks_like_metric_label(label):
        return False
    if _looks_like_prose_table_label(label):
        return False
    if ":" in label and _looks_like_table_value_cell(label.split(":", 1)[1]):
        # A complete colon-delimited row (``Participant count: 21,408``) is not split.
        return False
    if _metric_like_row_from_line(line) is not None:
        return False
    return not any(
        _looks_like_table_value_cell(cell) for cell in _TABLE_SPLIT_PATTERN.split(label)[1:]
    )


def _is_split_non_metric_label_line(line: str) -> bool:
    """Whether a line is the label cell of a split non-metric table row (``Covered payroll``).

    Rejoining these rows under multi-year headers keeps the row in the table, so the year
    headers stay active for the metric rows below it.
    """
    label = line.strip()
    if not label or not any(ch.isalpha() for ch in label):
        return False
    if _looks_like_metric_label(label) or _is_split_value_line(label):
        return False
    if len(_TABLE_SPLIT_PATTERN.split(label)) > 1 or ":" in label:
        return False
    return not _looks_like_prose_table_label(label)


def _looks_like_page_footer_line(line: str) -> bool:
    """Whether an extracted line is a ``Page N`` footer, not a table cell."""
    return _PAGE_FOOTER_LINE_PATTERN.fullmatch(line.strip()) is not None


def _split_label_line_has_blank_value(line: str) -> bool:
    """Whether a split label line marks the metric value as blank (placeholder only)."""
    stripped = line.strip()
    if not _is_split_label_line(stripped):
        return False
    trailing_token = stripped.rsplit(maxsplit=1)
    if len(trailing_token) != 2:
        return False
    return _looks_like_table_placeholder_cell(trailing_token[1])


@dataclass(frozen=True, slots=True)
class _LineRowPosition:
    """Page-space row coordinate and rendered font height for one extracted PDF line."""

    row_coord: float
    font_height: float
    row_axis: Literal["x", "y"] = "y"
    col_coord: float | None = None
    in_footer_zone: bool = False
    tail_col_coord: float | None = None


def _table_value_position_from_tail(
    position: _LineRowPosition | None,
) -> _LineRowPosition | None:
    """Value-column position from a complete row/header line's last chunk, when distinct."""
    if (
        position is None
        or position.col_coord is None
        or position.tail_col_coord is None
        or position.tail_col_coord == position.col_coord
    ):
        return None
    return _LineRowPosition(
        row_coord=position.row_coord,
        font_height=position.font_height,
        row_axis=position.row_axis,
        col_coord=position.tail_col_coord,
        in_footer_zone=position.in_footer_zone,
        tail_col_coord=position.tail_col_coord,
    )


def _extract_page_footer_bounds(page: Any) -> tuple[float, float, float, float, int] | None:
    """Return ``(left, bottom, right, top, rotation)`` in page space when available."""
    page_box = getattr(page, "cropbox", None) or getattr(page, "mediabox", None)
    if page_box is None:
        return None
    try:
        left = float(page_box.left)
        bottom = float(page_box.bottom)
        right = float(page_box.right)
        top = float(page_box.top)
        rotation = int(getattr(page, "rotation", 0) or 0) % 360
    except (AttributeError, TypeError, ValueError):
        return None
    if not all(isfinite(value) for value in (left, bottom, right, top)):
        return None
    if right <= left or top <= bottom:
        return None
    return (left, bottom, right, top, rotation)


def _is_in_page_footer_zone(
    *,
    row_coord: float,
    row_axis: Literal["x", "y"],
    page_bounds: tuple[float, float, float, float, int] | None,
) -> bool:
    """Whether ``row_coord`` lies inside the page's bottom running-footer margin."""
    if page_bounds is None:
        return False
    left, bottom, right, top, rotation = page_bounds
    page_width = right - left
    page_height = top - bottom
    if row_axis == "y":
        if rotation == 0:
            distance_from_bottom = row_coord - bottom
        elif rotation == 180:
            distance_from_bottom = top - row_coord
        else:
            return False
        footer_margin = max(72.0, 0.10 * page_height)
        return distance_from_bottom <= footer_margin
    if rotation == 90:
        distance_from_bottom = right - row_coord
    elif rotation == 270:
        distance_from_bottom = row_coord - left
    else:
        return False
    footer_margin = max(72.0, 0.10 * page_width)
    return distance_from_bottom <= footer_margin


def _looks_like_running_footer_title(label: str) -> bool:
    """Whether ``label`` is phrased like an ACFR running-footer section or schedule title."""
    without_parens = _PARENTHETICAL_SEGMENT_PATTERN.sub(" ", label)
    return _RUNNING_FOOTER_TITLE_PATTERN.search(without_parens) is not None


def _matches_table_value_column(
    candidate_position: _LineRowPosition,
    table_value_position: _LineRowPosition,
    *,
    max_font_height: float,
) -> bool:
    """Whether ``candidate_position`` aligns with the preceding split table's value column."""
    if (
        table_value_position.row_axis != candidate_position.row_axis
        or table_value_position.col_coord is None
        or candidate_position.col_coord is None
    ):
        return False
    col_delta = candidate_position.col_coord - table_value_position.col_coord
    max_left_shift = max(24.0, 2.5 * max_font_height)
    max_right_shift = max(72.0, 6.5 * max_font_height)
    return -max_left_shift <= col_delta <= max_right_shift


def _breaks_table_vertical_continuity(
    last_table_row_position: _LineRowPosition | None,
    current_position: _LineRowPosition | None,
) -> bool:
    """Whether ``current_position`` sits far enough from ``last_table_row_position`` to end a table."""
    if last_table_row_position is None or current_position is None:
        return False
    if last_table_row_position.row_axis != current_position.row_axis:
        return True
    max_font_height = max(last_table_row_position.font_height, current_position.font_height)
    max_row_gap = max(54.0, 4.5 * max_font_height)
    return abs(last_table_row_position.row_coord - current_position.row_coord) > max_row_gap


def _is_same_row_last_line_table_value(
    label_line: str,
    *,
    label_position: _LineRowPosition | None,
    candidate_position: _LineRowPosition | None,
    last_table_row_position: _LineRowPosition | None,
    last_table_label_col_coord: float | None,
    last_table_value_position: _LineRowPosition | None,
    last_non_empty_position: _LineRowPosition | None,
    has_preceding_content: bool,
) -> bool:
    """Whether a last-line bare integer on the same visual row as a split label is a table value.

    Only count metrics can legitimately end an unnumbered page with a bare 1-4 digit integer
    (#1185). To keep same-baseline running footers (section title + page number) out of table
    rows (#1201) without dropping genuine bottom-margin or short/prose-adjacent count rows:
    - Reject non-count labels and section/schedule footer titles (e.g. ``Schedule of ...``).
    - Inside the bottom footer margin, require positive proof of split-table continuation:
      tight vertical continuity, matching font size, label-column alignment when known, and
      value-column alignment with a preceding split table row.
    - Outside the bottom footer margin, allow either a contiguous/column-aligned table row
      or a standalone/prose-adjacent row that sits directly beneath the preceding content line
      (or is the sole row on the page).
    """
    if label_position is None or candidate_position is None:
        return False
    if not _is_same_visual_row(label_position, candidate_position):
        return False
    if not _matches_count_metric_hint(label_line):
        return False
    if _looks_like_running_footer_title(label_line):
        return False

    in_footer_zone = label_position.in_footer_zone or candidate_position.in_footer_zone
    if in_footer_zone:
        if last_table_row_position is None or last_table_value_position is None:
            return False
        if last_table_row_position.row_axis != label_position.row_axis:
            return False
        max_font_height = max(
            last_table_row_position.font_height,
            label_position.font_height,
            candidate_position.font_height,
        )
        max_footer_table_gap = max(36.0, 3.0 * max_font_height)
        if abs(last_table_row_position.row_coord - label_position.row_coord) > max_footer_table_gap:
            return False
        max_font_delta = max(1.5, 0.2 * last_table_row_position.font_height)
        if abs(label_position.font_height - last_table_row_position.font_height) > max_font_delta:
            return False
        if (
            last_table_label_col_coord is not None
            and label_position.col_coord is not None
            and abs(label_position.col_coord - last_table_label_col_coord)
            > max(24.0, 2.5 * max_font_height)
        ):
            return False
        return _matches_table_value_column(
            candidate_position,
            last_table_value_position,
            max_font_height=max_font_height,
        )

    if last_table_row_position is not None:
        max_font_height = max(
            last_table_row_position.font_height,
            label_position.font_height,
            candidate_position.font_height,
        )
        max_row_gap = max(54.0, 4.5 * max_font_height)
        stale_table_row = (
            last_table_row_position.row_axis != label_position.row_axis
            or abs(last_table_row_position.row_coord - label_position.row_coord) > max_row_gap
        )
        if not stale_table_row:
            if (
                last_table_value_position is not None
                and last_table_value_position.row_axis == candidate_position.row_axis
                and last_table_value_position.col_coord is not None
                and candidate_position.col_coord is not None
            ):
                return _matches_table_value_column(
                    candidate_position,
                    last_table_value_position,
                    max_font_height=max_font_height,
                )
            return True

    if not has_preceding_content:
        return True
    if last_non_empty_position is None:
        return False
    if last_non_empty_position.row_axis != label_position.row_axis:
        return False
    max_font_height = max(
        last_non_empty_position.font_height,
        label_position.font_height,
        candidate_position.font_height,
    )
    max_row_gap = max(54.0, 4.5 * max_font_height)
    return abs(last_non_empty_position.row_coord - label_position.row_coord) <= max_row_gap


def _same_visual_row_tolerance(
    label_position: _LineRowPosition,
    candidate_position: _LineRowPosition,
) -> float:
    """Maximum baseline offset (pt) to treat a last-line candidate as on the same visual row.

    Tied to the row-pitch ambiguity between the two fonts: at most half the larger font height
    (or 5.5pt when that half-step is tighter) and at most 0.75 of the smaller font height
    (roughly the smaller glyph's cap height, beyond which a lower footer line no longer
    vertically overlaps the label baseline). The 5.5pt floor preserves ordinary 3-5pt same-row
    baseline offsets for 8pt+8pt pairs (e.g. label y=590 vs value y=585) while keeping 5.5pt
    for 11pt+8pt so 6-7pt close footers below an empty row (e.g. y=57 vs y=50) stay rejected.
    Smaller fonts still scale down via 0.75 * min_font_height when below ~7.3pt.
    """
    max_font_height = max(0.0, label_position.font_height, candidate_position.font_height)
    min_font_height = max(0.0, min(label_position.font_height, candidate_position.font_height))
    return min(max(5.5, 0.5 * max_font_height), 0.75 * min_font_height)


def _is_same_visual_row(
    label_position: _LineRowPosition | None,
    candidate_position: _LineRowPosition | None,
) -> bool:
    """Whether both extracted PDF lines have coordinates on the same visual table row."""
    if label_position is None or candidate_position is None:
        return False
    if label_position.row_axis != candidate_position.row_axis:
        return False
    return abs(
        label_position.row_coord - candidate_position.row_coord
    ) <= _same_visual_row_tolerance(
        label_position,
        candidate_position,
    )


def _is_different_visual_row(
    label_position: _LineRowPosition | None,
    candidate_position: _LineRowPosition | None,
) -> bool:
    """Whether two extracted PDF lines sit on distinct visual rows (e.g. table row vs footer)."""
    if label_position is None or candidate_position is None:
        return False
    if label_position.row_axis != candidate_position.row_axis:
        return True
    row_tolerance = max(
        6.0,
        0.75 * max(label_position.font_height, candidate_position.font_height),
    )
    return abs(label_position.row_coord - candidate_position.row_coord) > row_tolerance


def _extract_pypdf_page_lines_with_positions(
    page: Any,
) -> tuple[list[str], list[_LineRowPosition | None] | None]:
    """Extract plain text lines and per-line visual row positions in one pypdf pass."""
    page_bounds = _extract_page_footer_bounds(page)
    chunks: list[tuple[int, int, _LineRowPosition | None]] = []
    chunk_texts: list[str] = []
    offset = 0

    def _visitor(
        text: str,
        cm: Sequence[float] | None,
        tm: Sequence[float] | None,
        _font_dict: object,
        font_size: float | None,
    ) -> None:
        nonlocal offset
        if not text:
            return
        start = offset
        offset += len(text)
        chunk_texts.append(text)
        position: _LineRowPosition | None = None
        if cm is not None and tm is not None and len(cm) >= 6 and len(tm) >= 6:
            try:
                cm0, cm1, cm2, cm3, cm4, cm5 = (float(cm[idx]) for idx in range(6))
                tm0, tm1, tm2, tm3, tm4, tm5 = (float(tm[idx]) for idx in range(6))
                x = cm0 * tm4 + cm2 * tm5 + cm4
                y = cm1 * tm4 + cm3 * tm5 + cm5
                baseline_dx = cm0 * tm0 + cm2 * tm1
                baseline_dy = cm1 * tm0 + cm3 * tm1
                is_vertical_text = abs(baseline_dy) > abs(baseline_dx)
                row_axis: Literal["x", "y"] = "x" if is_vertical_text else "y"
                row_coord = x if is_vertical_text else y
                col_coord = y if is_vertical_text else x
                up_dx = cm0 * tm2 + cm2 * tm3
                up_dy = cm1 * tm2 + cm3 * tm3
                scale = hypot(up_dx, up_dy)
                raw_font_size = abs(float(font_size)) if font_size else 11.0
                font_height = scale * raw_font_size if scale > 0 else raw_font_size
                if font_height <= 0:
                    font_height = 11.0
                if isfinite(row_coord) and isfinite(font_height):
                    position = _LineRowPosition(
                        row_coord=row_coord,
                        font_height=font_height,
                        row_axis=row_axis,
                        col_coord=col_coord if isfinite(col_coord) else None,
                        in_footer_zone=_is_in_page_footer_zone(
                            row_coord=row_coord,
                            row_axis=row_axis,
                            page_bounds=page_bounds,
                        ),
                    )
            except (TypeError, ValueError):
                position = None
        chunks.append((start, offset, position))

    raw_text = page.extract_text(visitor_text=_visitor) or ""
    lines = raw_text.splitlines()
    if not raw_text or "".join(chunk_texts) != raw_text:
        return lines, None

    raw_lines_with_ends = raw_text.splitlines(keepends=True)
    if len(raw_lines_with_ends) != len(lines):
        return lines, None

    positions: list[_LineRowPosition | None] = []
    line_offset = 0
    chunk_index = 0
    for raw_line in raw_lines_with_ends:
        stripped_leading = raw_line.lstrip()
        if not stripped_leading:
            positions.append(None)
        else:
            target_offset = line_offset + (len(raw_line) - len(stripped_leading))
            while chunk_index < len(chunks) and chunks[chunk_index][1] <= target_offset:
                chunk_index += 1
            if (
                chunk_index < len(chunks)
                and chunks[chunk_index][0] <= target_offset < chunks[chunk_index][1]
            ):
                first_position = chunks[chunk_index][2]
                if first_position is not None:
                    tail_col_coord: float | None = None
                    tail_index = chunk_index
                    line_end = line_offset + len(raw_line)
                    while tail_index < len(chunks) and chunks[tail_index][0] < line_end:
                        if chunks[tail_index][1] > line_offset and chunk_texts[tail_index].strip():
                            tail_position = chunks[tail_index][2]
                            if tail_position is not None and tail_position.col_coord is not None:
                                tail_col_coord = tail_position.col_coord
                        tail_index += 1
                    if tail_col_coord is not None:
                        first_position = _LineRowPosition(
                            row_coord=first_position.row_coord,
                            font_height=first_position.font_height,
                            row_axis=first_position.row_axis,
                            col_coord=first_position.col_coord,
                            in_footer_zone=first_position.in_footer_zone,
                            tail_col_coord=tail_col_coord,
                        )
                positions.append(first_position)
            else:
                positions.append(None)
        line_offset += len(raw_line)
    return lines, positions


def _extract_pypdf_line_positions_by_page(
    pdf_bytes: bytes,
) -> dict[int, tuple[tuple[str, ...], list[_LineRowPosition | None]]]:
    """Return 1-indexed page text lines and visual row positions when pypdf can read the PDF."""
    positions_by_page: dict[int, tuple[tuple[str, ...], list[_LineRowPosition | None]]] = {}
    try:
        reader = PdfReader(BytesIO(pdf_bytes), strict=False)
        for page_number, page in enumerate(reader.pages, start=1):
            lines, positions = _extract_pypdf_page_lines_with_positions(page)
            if positions is not None:
                positions_by_page[page_number] = (tuple(lines), positions)
    except Exception:  # noqa: BLE001 - non-PDF or OCR-only inputs simply omit row coordinates
        return {}
    return positions_by_page


def _align_line_positions_to_source_lines(
    source_lines: Sequence[str],
    pypdf_lines: Sequence[str],
    pypdf_positions: Sequence[_LineRowPosition | None],
) -> list[_LineRowPosition | None] | None:
    """Align pypdf line row positions to doc_lineage lines even when blank lines are dropped."""
    if len(pypdf_lines) == len(source_lines) and all(
        pypdf_line.strip() == source_line.strip()
        for pypdf_line, source_line in zip(pypdf_lines, source_lines, strict=True)
    ):
        return list(pypdf_positions)

    source_non_empty = [
        (idx, " ".join(line.split())) for idx, line in enumerate(source_lines) if line.strip()
    ]
    pypdf_non_empty = [
        (" ".join(line.split()), pos)
        for line, pos in zip(pypdf_lines, pypdf_positions, strict=True)
        if line.strip()
    ]
    if len(source_non_empty) != len(pypdf_non_empty):
        return None
    if any(
        source_text != pypdf_text
        for (_idx, source_text), (pypdf_text, _pos) in zip(
            source_non_empty, pypdf_non_empty, strict=True
        )
    ):
        return None

    aligned: list[_LineRowPosition | None] = [None] * len(source_lines)
    for (idx, _source_text), (_pypdf_text, pos) in zip(
        source_non_empty, pypdf_non_empty, strict=True
    ):
        aligned[idx] = pos
    return aligned


def _is_split_footer_line(
    line: str,
    *,
    first_value: str,
    is_last_line: bool,
    column_count: int,
    is_different_row: bool = False,
) -> bool:
    """Whether a bare integer following a split row label or first value is a page footer.

    A bare small integer on the page's last line or on a distinct visual row from the split
    label is treated as a page number even when no value has been collected yet, so an empty
    metric row never absorbs the page footer (including when later metrics are serialized after
    the footer in PDF content-stream order). A placeholder first value (``-``, ``N/A``)
    followed by a bare integer is a footer for single-column rows or on the page's last line,
    while a multi-year row may still rejoin a later column's real count. Once a row has a
    non-placeholder first value, a bare integer is also a footer when the first value is
    currency or a percent (``$1.2``, ``80.0%``), or is comma-grouped (``21,408``) while the
    integer has four digits and so would have been grouped too.
    """
    cell = line.strip()
    if re.fullmatch(r"\d{1,4}", cell) is None:
        return False
    if _looks_like_table_placeholder_cell(first_value):
        return column_count <= 1 or is_last_line or is_different_row
    if is_last_line or is_different_row or re.search(r"[$%]", first_value) is not None:
        return True
    return "," in first_value and len(cell) == 4


def _year_header_column_count(line: str) -> int | None:
    """Return the year-column count of a header line such as ``Fiscal year  2024  2023``."""
    # Pipe-delimited headers ("2024 | 2023") separate columns with "|", not just spaces.
    tokens = re.sub(r"(?i)\bfy\s+", "FY", line.replace("|", " ")).split()
    is_year = [_parse_year_header_token(token) is not None for token in tokens]
    if not any(is_year):
        return None
    first_year = is_year.index(True)
    # Years must be the trailing run after an optional label ("Fiscal year  2024  2023");
    # prose or headings that mention years ("Comparison of 2024 and 2023",
    # "2024 Annual Report") are not column headers.
    if not all(is_year[first_year:]):
        return None
    if any(any(ch.isdigit() for ch in token) for token in tokens[:first_year]):
        return None
    return len(tokens) - first_year


def _matches_count_metric_hint(label: str) -> bool:
    return any(
        hint in _COUNT_METRIC_HINTS and pattern.search(label) is not None
        for hint, pattern in _METRIC_HINT_PATTERNS
    )


def _is_complete_metric_row_line(line: str) -> bool:
    """Whether ``line`` is a complete single-line metric row, not a running footer."""
    stripped = line.strip()
    if not stripped or _looks_like_prose_line(stripped):
        return False
    columns = [cell.strip() for cell in _TABLE_SPLIT_PATTERN.split(stripped) if cell.strip()]
    if len(columns) >= 2:
        if (
            _looks_like_metric_label(columns[0])
            and not _looks_like_prose_table_label(columns[0], check_word_limit=False)
            and _has_valid_table_value_cells(columns[1:])
        ):
            value_cells = [cell for cell in columns[1:] if _looks_like_table_value_cell(cell)]
            # Without active multi-year headers, _extract_table_rows treats leading bare-year
            # cells as inline year headers and drops rows with no remaining value cells.
            return not all(_parse_year_header_token(cell) is not None for cell in value_cells)
        if all(_parse_year_header_token(cell) is not None for cell in columns[1:]):
            return False
    if ":" in stripped:
        left, right = stripped.split(":", 1)
        if (
            _looks_like_metric_label(left)
            and not _looks_like_prose_table_label(left)
            and _looks_like_table_value_cell(right)
        ):
            return not (
                _parse_year_header_token(right) is not None and not _matches_count_metric_hint(left)
            )
    return _metric_like_row_from_line(stripped) is not None


def _is_first_split_value_footer(
    lines: Sequence[str],
    value_index: int,
    *,
    first_value_hint: str,
    last_non_empty_index: int,
    column_count: int,
) -> bool:
    """Whether ``lines[value_index]`` (first candidate value of a split row) is a page footer."""
    cur_index = value_index
    cur_hint = first_value_hint
    while True:
        candidate = lines[cur_index]
        is_last_line = cur_index >= last_non_empty_index
        if cur_hint or is_last_line:
            return _is_split_footer_line(
                candidate,
                first_value=cur_hint,
                is_last_line=is_last_line,
                column_count=column_count,
            )
        next_line = lines[cur_index + 1]
        if (
            _is_split_value_line(next_line)
            or _is_complete_metric_row_line(next_line)
            or _looks_like_page_footer_line(next_line)
        ):
            return False
        # Bare integers with three or more digits before non-table lines are metrics (#1188).
        if not cur_hint and re.fullmatch(r"\d{1,2}", candidate.strip()) is None:
            return False
        if not _is_split_footer_line(
            candidate,
            first_value=cur_hint,
            is_last_line=True,
            column_count=column_count,
        ):
            return False
        # Empty split-row value with only a page number before non-table text (#1181, #1192).
        # A split-looking footer can repeat the page number. Only follow the chain if
        # the next candidate repeats this number, so a later footer can't discard a count.
        if (
            cur_index + 2 >= len(lines)
            or not _is_split_label_line(next_line)
            or not _is_split_value_line(lines[cur_index + 2])
        ):
            return True
        if lines[cur_index + 2].strip() != candidate.strip():
            return False
        cur_hint = "-" if _split_label_line_has_blank_value(next_line) else ""
        cur_index += 2


def _rejoin_split_label_value_lines(
    lines: Sequence[str],
    *,
    line_positions: Sequence[_LineRowPosition | None] | None = None,
) -> list[str]:
    """Rejoin table rows that pypdf 6.x+ plain extraction splits into one cell per line.

    Same-row cells at distant x positions (label at x=60, value at x=330) come back as
    ``"Funded ratio\\n80.0%"``; join a metric label with the value-only lines that follow it,
    and join runs of bare year lines back into one column-header line. A standalone
    1900–2099 integer is treated as a year header, so a participant count in that range
    cannot be recovered from split lines. A row takes at most one value per active year
    column (one value without year headers), so a trailing numeric footer or page number
    is never appended to the last row. When ``line_positions`` is supplied from pypdf, a bare
    integer on a different visual row than the split label is also treated as a footer rather
    than a same-row value, even when another metric row is serialized after the footer.
    """
    rejoined: list[str] = []
    column_count = 1
    orphan_split_label = False
    last_table_row_position: _LineRowPosition | None = None
    last_table_label_col_coord: float | None = None
    last_table_value_position: _LineRowPosition | None = None
    last_non_empty_position: _LineRowPosition | None = None
    has_preceding_content = False
    last_non_empty_index = max(
        (idx for idx, candidate in enumerate(lines) if candidate.strip()),
        default=-1,
    )
    index = 0
    while index < len(lines):
        label_index = index
        line = lines[index]
        index += 1
        label_position = (
            line_positions[label_index]
            if line_positions is not None and label_index < len(line_positions)
            else None
        )
        if _parse_year_header_token(line) is not None:
            if orphan_split_label and column_count > 1:
                rejoined.append(line.strip())
                orphan_split_label = False
                last_non_empty_position = label_position
                has_preceding_content = True
                continue
            years = [line.strip()]
            while index < len(lines) and _parse_year_header_token(lines[index]) is not None:
                years.append(lines[index].strip())
                index += 1
            rejoined.append("  ".join(years))
            column_count = len(years)
            orphan_split_label = False
            last_table_row_position = label_position
            last_table_label_col_coord = None
            last_table_value_position = _table_value_position_from_tail(label_position)
            last_non_empty_position = label_position
            has_preceding_content = True
            continue
        header_columns = _year_header_column_count(line)
        if header_columns is not None:
            # If this is a complete metric row (not a fiscal-year header), leave it unchanged.
            # _metric_like_row_from_line returns non-None for rows like "Participant count 2024"
            # but returns None for headers like "Fiscal year 2024 2023".
            if _metric_like_row_from_line(line) is not None:
                rejoined.append(line)
                orphan_split_label = False
                last_table_row_position = label_position
                last_table_label_col_coord = (
                    label_position.col_coord if label_position is not None else None
                )
                last_table_value_position = _table_value_position_from_tail(label_position)
                last_non_empty_position = label_position
                has_preceding_content = True
                continue
            column_count = header_columns
            has_header_label = False
            if header_columns >= 2 and "|" not in line:
                tokens = re.sub(r"(?i)\bfy\s+", "FY", line).split()
                label_tokens = [
                    token for token in tokens if _parse_year_header_token(token) is None
                ]
                year_tokens = [
                    token for token in tokens if _parse_year_header_token(token) is not None
                ]
                if label_tokens:
                    has_header_label = True
                    rejoined.append("  ".join([" ".join(label_tokens), *year_tokens]))
                else:
                    rejoined.append("  ".join(year_tokens))
            else:
                has_header_label = any(
                    _parse_year_header_token(token) is None
                    for token in re.sub(r"(?i)\bfy\s+", "FY", line.replace("|", " ")).split()
                )
                rejoined.append(line)
            orphan_split_label = False
            last_table_row_position = label_position
            last_table_label_col_coord = (
                label_position.col_coord
                if has_header_label and label_position is not None
                else None
            )
            last_table_value_position = _table_value_position_from_tail(label_position)
            last_non_empty_position = label_position
            has_preceding_content = True
            continue
        if not _is_split_label_line(line) and not (
            column_count > 1
            and index < len(lines)
            and _is_split_value_line(lines[index])
            and _is_split_non_metric_label_line(line)
        ):
            if line.strip():
                if _is_complete_metric_row_line(line):
                    last_table_row_position = label_position
                    last_table_label_col_coord = (
                        label_position.col_coord if label_position is not None else None
                    )
                    last_table_value_position = _table_value_position_from_tail(label_position)
                elif _looks_like_prose_line(line) or _breaks_table_vertical_continuity(
                    last_table_row_position,
                    label_position,
                ):
                    if _looks_like_prose_line(line):
                        column_count = 1
                    last_table_row_position = None
                    last_table_label_col_coord = None
                    last_table_value_position = None
                last_non_empty_position = label_position
                has_preceding_content = True
            rejoined.append(line)
            orphan_split_label = False
            continue
        first_value_hint = "-" if _split_label_line_has_blank_value(line) else ""
        values: list[str] = []
        first_value_position: _LineRowPosition | None = None
        while (
            index < len(lines) and len(values) < column_count and _is_split_value_line(lines[index])
        ):
            candidate_is_last_line = index >= last_non_empty_index
            candidate_position = (
                line_positions[index]
                if line_positions is not None and index < len(line_positions)
                else None
            )
            candidate_is_different_row = _is_different_visual_row(
                label_position,
                candidate_position,
            )
            first_value = values[0] if values else first_value_hint
            # With row coordinates, a last-line bare integer on the same row as a count label is
            # a table value (#1185) when it passes the running-footer structural guards (#1201);
            # otherwise keep the last-line footer heuristic.
            same_row_last_line_value = (
                not first_value
                and not first_value_hint
                and not values
                and candidate_is_last_line
                and _is_same_row_last_line_table_value(
                    line,
                    label_position=label_position,
                    candidate_position=candidate_position,
                    last_table_row_position=last_table_row_position,
                    last_table_label_col_coord=last_table_label_col_coord,
                    last_table_value_position=last_table_value_position,
                    last_non_empty_position=last_non_empty_position,
                    has_preceding_content=has_preceding_content,
                )
            )
            if same_row_last_line_value:
                skip_as_footer = False
            elif values or first_value_hint or candidate_is_last_line or candidate_is_different_row:
                skip_as_footer = _is_split_footer_line(
                    lines[index],
                    first_value=first_value,
                    is_last_line=candidate_is_last_line,
                    column_count=column_count,
                    is_different_row=candidate_is_different_row,
                )
            else:
                skip_as_footer = _is_first_split_value_footer(
                    lines,
                    index,
                    first_value_hint=first_value_hint,
                    last_non_empty_index=last_non_empty_index,
                    column_count=column_count,
                )
            if skip_as_footer:
                break
            if not values:
                first_value_position = candidate_position
            values.append(lines[index].strip())
            index += 1
        if any(_looks_like_table_value_cell(value) for value in values):
            rejoined.append("  ".join([line.strip(), *values]))
            orphan_split_label = False
            last_table_row_position = label_position
            last_table_label_col_coord = (
                label_position.col_coord if label_position is not None else None
            )
            last_table_value_position = first_value_position
        else:
            rejoined.append(line)
            rejoined.extend(values)
            orphan_split_label = True
        last_non_empty_position = label_position
        has_preceding_content = True
    return rejoined


def _cell_has_metric_value(value: str) -> bool:
    return (
        _VALUE_TOKEN_PATTERN.match(
            value.removeprefix(_leading_money_unit_annotation(value)).lstrip()
        )
        is not None
    )


def _is_known_metric_colon_row(line: str) -> bool:
    if ":" not in line:
        return False
    label, value = line.split(":", maxsplit=1)
    return _looks_like_metric_label(label) and _cell_has_metric_value(value)


def _trailing_columns_look_like_year_header(trailing_values: Sequence[str]) -> bool:
    """Recognize multiple leading years, optionally followed by text headings."""
    non_empty_values = [value.strip() for value in trailing_values if value.strip()]
    year_prefix_len = 0
    for value in non_empty_values:
        if _YEAR_HEADER_PATTERN.fullmatch(value):
            year_prefix_len += 1
        else:
            break
    if year_prefix_len < 2:
        return False
    suffix = non_empty_values[year_prefix_len:]
    return all(
        not _looks_like_table_value_cell(value) and not _looks_like_table_placeholder_cell(value)
        for value in suffix
    )


def _looks_like_money_unit_section_heading_line(line: str) -> bool:
    """Section titles that declare a unit but are not metric data rows."""
    stripped = line.strip()
    columns = [column.strip() for column in _TABLE_SPLIT_PATTERN.split(stripped) if column.strip()]
    if _TABLE_NUMBER_HEADING_PATTERN.match(stripped):
        if len(columns) >= 2:
            trailing_values = columns[1:]
            date_or_period_labels = {
                column
                for column in trailing_values
                if _TABLE_DATE_OR_PERIOD_HEADER_PATTERN.fullmatch(column)
            }
            metric_values = [
                column
                for column in trailing_values
                if column not in date_or_period_labels and _cell_has_metric_value(column)
            ]
            if metric_values and _looks_like_metric_label(columns[0]):
                return False
            if any(
                _table_cell_has_explicit_currency_value(column)
                or _YEAR_HEADER_PATTERN.fullmatch(column) is None
                for column in metric_values
            ):
                return False
            if date_or_period_labels:
                return True
            if any(_YEAR_HEADER_PATTERN.fullmatch(value) for value in trailing_values) and (
                detect_heading_money_scale(stripped) is not None
            ):
                label = _TABLE_NUMBER_HEADING_PATTERN.sub("", columns[0]).strip(" :-–—")
                if _trailing_columns_look_like_year_header(trailing_values):
                    return True
                label_without_parens = _PARENTHETICAL_SEGMENT_PATTERN.sub("", label).strip(" :-–—")
                if not label_without_parens:
                    return True
                if detect_heading_money_scale(label_without_parens) is not None:
                    return True
                return _MONEY_UNIT_HEADER_LABEL_PATTERN.fullmatch(label_without_parens) is not None
            return True
        return not (
            len(columns) == 1
            and (
                _is_known_metric_colon_row(stripped)
                or _metric_like_row_from_line(stripped) is not None
            )
        )
    without_parens = _PARENTHETICAL_SEGMENT_PATTERN.sub("", stripped).strip()
    if not without_parens:
        return False
    if len(columns) == 1 and _is_known_metric_colon_row(stripped):
        return False
    if len(columns) >= 2:
        label = columns[0]
        if _looks_like_metric_label(label):
            return False
        trailing_values = columns[1:]
        if any(_YEAR_HEADER_PATTERN.fullmatch(value) for value in trailing_values) and (
            detect_heading_money_scale(stripped) is not None
        ):
            if _trailing_columns_look_like_year_header(trailing_values):
                return True
            label_without_parens = _PARENTHETICAL_SEGMENT_PATTERN.sub("", label).strip(" :-–—")
            if not label_without_parens:
                return True
            if detect_heading_money_scale(label_without_parens) is not None:
                return True
            return _MONEY_UNIT_HEADER_LABEL_PATTERN.fullmatch(label_without_parens) is not None
    last_token = without_parens.rsplit(maxsplit=1)[-1]
    return _YEAR_HEADER_PATTERN.fullmatch(last_token) is not None


def _has_metric_value(line: str) -> bool:
    if _looks_like_money_unit_section_heading_line(line):
        return False
    columns = [column.strip() for column in _TABLE_SPLIT_PATTERN.split(line) if column.strip()]
    if not columns:
        return False
    if len(columns) == 1:
        columns = columns[0].split(":", maxsplit=1)
    if len(columns) == 1:
        return _metric_like_row_from_line(line) is not None
    _label, *values = columns
    return any(_cell_has_metric_value(value) for value in values)


def _page_line_money_scales(lines: Sequence[str]) -> list[UnitScale | None]:
    """Money unit declared by the table/section heading in scope for each line of a page.

    A declaration ("(in thousands)", "Dollar amounts in millions", "($000)") applies to the
    lines after it until the next declaration. Units in metric rows apply only to those rows.
    Lines above the first declaration inherit it only when it is the page's sole declared
    unit (a page-level note such as a footer). With conflicting declarations they stay unscoped.
    """
    scales: list[UnitScale | None] = []
    current: UnitScale | None = None
    declared: list[UnitScale] = []
    previous_unmatched_line = ""
    for line in lines:
        candidate_line = line
        heading_scale = detect_heading_money_scale(line)
        if heading_scale is None and previous_unmatched_line:
            stripped_line = line.lstrip()
            if not _heading_scale_narrative_prose(stripped_line):
                # PDF text extraction can wrap the unit phrase itself onto a second line.
                joined_line = f"{previous_unmatched_line} {line}"
                if not _heading_scale_narrative_prose(joined_line.lstrip()):
                    heading_scale = detect_heading_money_scale(joined_line)
                    if heading_scale is not None:
                        candidate_line = joined_line
        if heading_scale is not None and _has_metric_value(candidate_line):
            previous_unmatched_line = ""
            scales.append(current)
            continue
        if heading_scale is not None:
            current = heading_scale
            declared.append(heading_scale)
        previous_unmatched_line = line if heading_scale is None else ""
        scales.append(current)
    if declared and len(set(declared)) == 1:
        return [scale or declared[0] for scale in scales]
    return scales


_YEAR_IN_TOKEN_PATTERN = re.compile(r"\b((?:19|20)\d{2})\b")


def _parse_year_header_token(token: str) -> str | None:
    stripped = token.strip().rstrip(",")
    match = _YEAR_HEADER_PATTERN.fullmatch(stripped)
    if match is None:
        return None
    return match.group("year")


_MONTH_NAME_YEAR_HEADER_PATTERN = re.compile(
    r"(?i)\b(?:january|february|march|april|may|june|july|august|september|october|"
    r"november|december)\b"
)


def _extract_year_header_tokens_from_line(line: str) -> tuple[str, ...] | None:
    """Extract ordered fiscal years from date-style headers such as ``July 1, 2024 July 1, 2023``."""
    collapsed = _coerce_printable(line).strip()
    if not collapsed:
        return None
    first_word = collapsed.split(maxsplit=1)[0]
    if _looks_like_metric_label(collapsed) or _looks_like_metric_label(first_word):
        return None

    year_column_count = _year_header_column_count(collapsed)
    if year_column_count is not None:
        tokens = re.sub(r"(?i)\bfy\s+", "FY", collapsed.replace("|", " ")).split()
        is_year = [_parse_year_header_token(token) is not None for token in tokens]
        first_year = is_year.index(True)
        years = tuple(
            year
            for token in tokens[first_year:]
            if (year := _parse_year_header_token(token)) is not None
        )
        if len(years) >= 2 and len(set(years)) == len(years):
            return years
        return None

    if "% change" not in collapsed.lower():
        return None
    if _MONTH_NAME_YEAR_HEADER_PATTERN.search(collapsed) is None:
        return None
    tokens = collapsed.replace("|", " ").split()
    parsed_years = [
        year for token in tokens if (year := _parse_year_header_token(token)) is not None
    ]
    if len(parsed_years) < 2 or len(set(parsed_years)) != len(parsed_years):
        return None
    return tuple(parsed_years)


def _metric_label_embeds_table_value(label: str) -> bool:
    return _METRIC_LABEL_TRAILING_TABLE_VALUE_PATTERN.search(label.strip()) is not None


def _metric_row_prefers_inline_parser(
    *,
    collapsed_line: str,
    label_candidate: str,
) -> tuple[str, str] | None:
    if not _metric_label_embeds_table_value(label_candidate):
        return None
    return _metric_like_row_from_line(collapsed_line)


def _extract_year_header_line(columns: Sequence[str]) -> tuple[str, ...] | None:
    if len(columns) < 2 or _looks_like_metric_label(columns[0]):
        return None

    all_years = [_parse_year_header_token(column) for column in columns]
    if all(year is not None for year in all_years):
        years = tuple(year for year in all_years if year is not None)
        if len(years) >= 2 and len(set(years)) == len(years):
            return years
        return None

    if _VALUE_TOKEN_PATTERN.fullmatch(columns[0]):
        return None
    trailing_years = [_parse_year_header_token(column) for column in columns[1:]]
    if len(trailing_years) >= 2 and all(year is not None for year in trailing_years):
        years = tuple(year for year in trailing_years if year is not None)
        if len(set(years)) == len(years):
            return years
    return None


_COLUMN_HEADER_LABEL_PATTERN = re.compile(
    r"(?:assumption|category|(?:(?:asset|membership)\s+)?class|component|description|employer"
    r"|(?:employee\s+)?group|item|measure|metric|tier)s?"
    r"|(?:(?:benefit|pension|retirement)\s+)?(?:fund|plan|system)s?(?:\s+names?)?",
    re.IGNORECASE,
)
_COLUMN_HEADER_CELL_PATTERN = re.compile(
    r"\b(?:actual|amount|budget|change|current|expected|percent|previous|prior|projected|target"
    rf"|total|variance|{_FISCAL_YEAR_TOKEN})\b",
    re.IGNORECASE,
)
_ABBREVIATED_TABLE_PERIOD_PATTERN = re.compile(
    r"(?:fy\s*|(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[ -])\d{2}",
    re.IGNORECASE,
)


def _has_column_header_evidence(label: str, cells: Sequence[str]) -> bool:
    return _COLUMN_HEADER_LABEL_PATTERN.fullmatch(label) is not None or any(
        _COLUMN_HEADER_CELL_PATTERN.search(cell) is not None
        or _TABLE_DATE_OR_PERIOD_HEADER_PATTERN.fullmatch(cell) is not None
        or _ABBREVIATED_TABLE_PERIOD_PATTERN.fullmatch(cell) is not None
        for cell in cells
    )


def _looks_like_unmapped_column_header(label: str, cells: Sequence[str]) -> bool:
    if not label or _looks_like_metric_label(label) or _looks_like_prose_table_label(label):
        return False
    if len(cells) == 1:
        return _parse_year_header_token(cells[0]) is not None
    # Distinct headings signal a new table only when the label or a cell names a column
    # dimension, role or date. Damaged cells can be distinct words within an existing table.
    if not _has_column_header_evidence(label, cells):
        return False
    return len({cell.casefold() for cell in cells}) >= 2 and all(
        not _looks_like_table_placeholder_cell(cell)
        and (
            _parse_year_header_token(cell) is not None
            or (
                not _looks_like_table_value_cell(cell)
                and (
                    (cell[0].isalpha() and not _looks_like_prose_line(cell))
                    or _TABLE_DATE_OR_PERIOD_HEADER_PATTERN.fullmatch(cell) is not None
                )
            )
        )
        for cell in cells
    )


def _funded_ratio_label_conflict(
    label: str,
    year_value_map: Mapping[str, str],
    *,
    value: str,
    target_year: str | None,
    single_cell: str,
) -> str:
    if _FUNDED_RATIO_LABEL_PATTERN.search(label) is None:
        return ""
    for segment in _PARENTHETICAL_SEGMENT_PATTERN.finditer(label):
        for match in _PARENTHETICAL_YEAR_RATIO_PATTERN.finditer(segment[0]):
            year = (match["year"] or match["year_first"])[-4:]
            label_value = match["ratio"] or match["ratio_after_year"]
            cell = year_value_map.get(year, "")
            if not year_value_map and single_cell and single_cell == value and year == target_year:
                cell = single_cell
            if not _looks_like_table_value_cell(cell):
                if value and (target_year is None or year == target_year):
                    return (
                        f"funded ratio label gives {label_value} for FY{year}, "
                        "but no column value is identified for that year"
                    )
                continue
            label_ratio = to_ratio(parse_numeric_token(label_value), explicitly_percent=True)
            cell_ratio = to_ratio(
                parse_numeric_token(cell),
                explicitly_percent=("%" in cell or cell.lower().endswith(("percent", "pct"))),
            )
            if label_ratio != cell_ratio:
                return f"funded ratio label gives {label_value} for FY{year}, but the column gives {cell}"
    return ""


def _extract_table_rows(
    *,
    page_number: int,
    lines: Sequence[str],
    target_year: str | None = None,
    line_money_scales: Sequence[UnitScale | None] = (),
    text_block_offset: int | None = None,
) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    active_year_headers: tuple[str, ...] = ()
    prior_year_column_count = 0
    for line_index, line in enumerate(lines):
        # Pipe tables split on "|" only, so padding inside a blank cell stays one cell.
        raw_segments = line.split("|") if "|" in line else _TABLE_SPLIT_PATTERN.split(line)
        split_segments = [_coerce_printable(segment) for segment in raw_segments]
        use_pipe_position = bool(active_year_headers and "|" in line)
        if use_pipe_position:
            columns = split_segments
        else:
            columns = [segment for segment in split_segments if segment.strip()]
        header_years = _extract_year_header_line(
            [column.strip() for column in columns if column.strip()]
        )
        if header_years is None:
            header_years = _extract_year_header_tokens_from_line(line)
        if header_years is not None:
            active_year_headers = header_years
            prior_year_column_count = len(header_years)
            continue

        collapsed_line = _coerce_printable(line)
        is_parenthetical_note = collapsed_line.startswith("(") and collapsed_line.endswith(")")
        if is_parenthetical_note and not _looks_like_metric_label(collapsed_line):
            continue

        label = ""
        value = ""
        ambiguity = ""
        year_value_map: dict[str, str] = {}
        has_year_headers = False

        label_candidate = columns[0].strip() if columns else ""
        non_empty_value_cells = [column.strip() for column in columns[1:] if column.strip()]
        if active_year_headers and _looks_like_unmapped_column_header(
            label_candidate, non_empty_value_cells
        ):
            active_year_headers = ()
            if len(non_empty_value_cells) >= 2:
                prior_year_column_count = len(non_empty_value_cells)
            continue
        # A sentence split before its verb has whitespace segments rather than value columns.
        prose_tail = (
            "|" not in line
            and non_empty_value_cells
            and _PROSE_INDICATOR_PATTERN.match(non_empty_value_cells[0]) is not None
            and not any(_looks_like_table_value_cell(cell) for cell in non_empty_value_cells)
        )
        if not non_empty_value_cells or prose_tail:
            active_year_headers = ()
        if (
            len(columns) >= 2
            and active_year_headers
            and non_empty_value_cells
            and all(_looks_like_table_placeholder_cell(cell) for cell in non_empty_value_cells)
            and not _looks_like_prose_table_label(label_candidate, check_word_limit=False)
        ):
            # Placeholder-only row ("N/A | N/A"): skip it and keep the year headers.
            continue
        if len(columns) >= 2 and _looks_like_metric_label(label_candidate):
            # Durations describe the table structure but cannot supply a metric value.
            if any(_is_duration_table_cell(cell) for cell in non_empty_value_cells):
                continue
            inline_years: list[str] = []
            value_columns: list[str] = []
            if use_pipe_position:
                non_empty_pipe_cells = [column.strip() for column in columns[1:] if column.strip()]
                is_valid_table_row = not _looks_like_prose_table_label(
                    label_candidate, check_word_limit=False
                ) and _has_valid_table_value_cells(non_empty_pipe_cells)
            else:
                allow_inline_years = not active_year_headers or (
                    len(columns[1:]) > len(active_year_headers)
                )
                for column in columns[1:]:
                    parsed_year = _parse_year_header_token(column)
                    if allow_inline_years and parsed_year is not None and not value_columns:
                        inline_years.append(parsed_year)
                    else:
                        value_columns.append(column)
                is_valid_table_row = not _looks_like_prose_table_label(
                    label_candidate, check_word_limit=False
                ) and _has_valid_table_value_cells(value_columns)

            inline_metric_row = (
                _metric_row_prefers_inline_parser(
                    collapsed_line=collapsed_line,
                    label_candidate=label_candidate,
                )
                if is_valid_table_row
                else None
            )
            if inline_metric_row is not None:
                parsed_label, embedded_value = inline_metric_row
                label = parsed_label
                if active_year_headers and (value_columns or embedded_value):
                    has_year_headers = True
                    remaining_headers = list(active_year_headers)
                    if embedded_value and remaining_headers:
                        year_value_map[remaining_headers[0]] = embedded_value
                        remaining_headers = remaining_headers[1:]
                    for year, column_value in zip(remaining_headers, value_columns, strict=False):
                        if column_value.strip():
                            year_value_map[year] = column_value.strip()
                    if target_year is not None:
                        value = year_value_map.get(target_year, embedded_value)
                    elif year_value_map:
                        value = year_value_map[max(year_value_map, key=int)]
                    else:
                        value = embedded_value
                else:
                    value = embedded_value
            elif is_valid_table_row:
                label = label_candidate
                if use_pipe_position:
                    has_year_headers = True
                    for index, year in enumerate(active_year_headers):
                        column_index = index + 1
                        if column_index >= len(columns):
                            break
                        column_value = columns[column_index].strip()
                        if column_value:
                            year_value_map[year] = column_value
                else:
                    row_years: Sequence[str] = inline_years if inline_years else active_year_headers
                    if row_years:
                        has_year_headers = True
                        for year, column_value in zip(row_years, value_columns, strict=False):
                            if column_value.strip():
                                year_value_map[year] = column_value.strip()

                if year_value_map:
                    if target_year is not None:
                        value = year_value_map.get(target_year, "")
                    else:
                        value = year_value_map[max(year_value_map, key=int)]
                elif value_columns and len(value_columns) == prior_year_column_count:
                    ambiguity = "value columns match the prior table width but have no year headers"
                elif value_columns:
                    # Without year headers, select the rightmost numeric value column.
                    numeric_columns = [
                        column for column in value_columns if _looks_like_table_value_cell(column)
                    ]
                    value = numeric_columns[-1]
            elif not _looks_like_prose_line(collapsed_line) and ":" in collapsed_line:
                left, right = collapsed_line.split(":", 1)
                if (
                    _looks_like_metric_label(left)
                    and not _looks_like_prose_table_label(left)
                    and _looks_like_table_value_cell(right)
                    and not _is_duration_table_cell(right)
                ):
                    label, value = left.strip(), right.strip()
            else:
                if ":" not in collapsed_line:
                    metric_like_fallback = _metric_like_row_from_line(collapsed_line)
                    if metric_like_fallback is not None:
                        label, value = metric_like_fallback
        elif _looks_like_prose_line(collapsed_line) or (
            len(columns) >= 2
            and active_year_headers
            and not _looks_like_prose_table_label(label_candidate, check_word_limit=False)
            and _has_valid_table_value_cells(
                [column.strip() for column in columns[1:] if column.strip()]
                if use_pipe_position
                else columns[1:]
            )
        ):
            continue
        elif ":" in collapsed_line:
            left, right = collapsed_line.split(":", 1)
            if (
                _looks_like_metric_label(left)
                and not _looks_like_prose_table_label(left)
                and _looks_like_table_value_cell(right)
                and not _is_duration_table_cell(right)
            ):
                label, value = left.strip(), right.strip()
        else:
            metric_like_row = None
            if not (":" in collapsed_line and "(" in collapsed_line.split(":", maxsplit=1)[1]):
                metric_like_row = _metric_like_row_from_line(collapsed_line)
            if metric_like_row is not None:
                label, value = metric_like_row

        conflict = _funded_ratio_label_conflict(
            label_candidate,
            year_value_map,
            value=value,
            target_year=target_year,
            single_cell=non_empty_value_cells[0] if len(non_empty_value_cells) == 1 else "",
        )
        if conflict:
            label, value, ambiguity = label_candidate, "", conflict
        if not label or not (value or ambiguity):
            continue
        row = {
            "label": label,
            "value": value,
            "evidence_ref": f"p.{page_number}#table",
            "match_context": collapsed_line,
        }
        if ambiguity:
            row[TABLE_ROW_AMBIGUITY_KEY] = ambiguity
        elif has_year_headers:
            row["complex_table"] = "true"
            row["header_depth"] = "2"
            row.update(year_value_map)
            if use_pipe_position:
                for year in active_year_headers:
                    if year not in year_value_map:
                        row[year] = ""
        if text_block_offset is not None and (ambiguity or year_value_map):
            row[TABLE_ROW_SOURCE_INDEX_KEY] = str(text_block_offset + line_index)
        heading_scale = (
            line_money_scales[line_index] if line_index < len(line_money_scales) else None
        )
        if heading_scale is not None:
            row[TABLE_ROW_MONEY_SCALE_KEY] = heading_scale
        rows.append(row)
    return rows


def _extract_text_and_tables(
    *,
    page_texts: Sequence[str],
    stage_confidence: float,
    target_year: str | None = None,
) -> ParserStageOutput:
    text_blocks: list[str] = []
    text_block_refs: list[str] = []
    text_block_scales: list[UnitScale | None] = []
    table_rows: list[dict[str, str]] = []

    for page_number, page_text in enumerate(page_texts, start=1):
        lines = _extract_page_lines(page_text, preserve_column_spaces=True)
        line_scales = _page_line_money_scales(lines)
        for line in lines:
            text_blocks.append(_coerce_printable(line))
            text_block_refs.append(f"p.{page_number}#text")
        text_block_scales.extend(line_scales)
        table_rows.extend(
            _extract_table_rows(
                page_number=page_number,
                lines=lines,
                target_year=target_year,
                line_money_scales=line_scales,
                text_block_offset=len(text_blocks) - len(lines),
            )
        )

    return ParserStageOutput(
        text_blocks=tuple(text_blocks),
        text_block_evidence_refs=tuple(text_block_refs),
        table_rows=tuple(dict(row) for row in table_rows),
        stage_confidence=stage_confidence,
        text_block_money_scales=tuple(text_block_scales),
    )


def _evaluate_stage(
    input_payload: PDFParserInput, *, stage_name: str, output: ParserStageOutput
) -> _StageCandidate:
    raw = RawFundedActuarialInput(
        source_document_id=input_payload.source_document_id,
        source_url=input_payload.source_url,
        effective_date=input_payload.effective_date,
        ingestion_date=input_payload.ingestion_date,
        default_money_unit_scale=input_payload.default_money_unit_scale,
        text_blocks=output.text_blocks,
        table_rows=tuple(dict(row) for row in output.table_rows),
        text_block_evidence_refs=output.text_block_evidence_refs,
        text_block_money_scales=output.text_block_money_scales,
        money_scales_are_page_scoped=True,
        text_block_source_indexes=output.text_block_source_indexes,
    )
    facts, _diagnostics = extract_funded_and_actuarial_metrics(
        plan_id="parser_probe",
        plan_period=input_payload.plan_period or "parser_probe",
        raw=raw,
    )
    available_metrics = {fact.metric_name for fact in facts}
    missing_metrics = tuple(
        metric_name
        for metric_name in FUNDED_ACTUARIAL_REQUIRED_METRICS
        if metric_name not in available_metrics
    )
    return _StageCandidate(
        stage_name=stage_name,
        output=output,
        raw=raw,
        missing_metrics=missing_metrics,
    )


def _best_partial(stage_candidates: dict[str, _StageCandidate]) -> _StageCandidate | None:
    if not stage_candidates:
        return None
    ranked = sorted(
        stage_candidates.values(),
        key=lambda candidate: (
            len(candidate.missing_metrics),
            -candidate.output.stage_confidence,
            candidate.stage_name,
        ),
    )
    return ranked[0]


def _build_text_stage(input_payload: PDFParserInput) -> ParserStageOutput:
    page_texts: tuple[str, ...] = ()
    try:
        reader = PdfReader(BytesIO(input_payload.pdf_bytes), strict=False)
        rejoined_pages: list[str] = []
        for page in reader.pages:
            raw_lines, line_positions = _extract_pypdf_page_lines_with_positions(page)
            rejoined_pages.append(
                "\n".join(_rejoin_split_label_value_lines(raw_lines, line_positions=line_positions))
            )
        page_texts = tuple(rejoined_pages)
    except Exception:  # noqa: BLE001 - decoding/parsing errors should fall through to fallback path
        page_texts = ()

    if not any(text.strip() for text in page_texts):
        decoded = input_payload.pdf_bytes.decode("cp1252", errors="replace")
        page_texts = _split_pages(decoded)

    output = _extract_text_and_tables(
        page_texts=page_texts,
        stage_confidence=0.84,
        target_year=extract_plan_period_year(input_payload.plan_period),
    )
    if input_payload.ocr_extract is None:
        return output

    # Force OCR fallback for obviously low-quality or empty extraction from native text parsing.
    has_no_signal = not output.table_rows and not output.text_blocks
    likely_noisy_decode = not output.table_rows and len(output.text_blocks) > 4_000
    if has_no_signal or likely_noisy_decode:
        return ParserStageOutput(
            text_blocks=(),
            text_block_evidence_refs=(),
            table_rows=(),
            stage_confidence=0.35,
        )
    return output


def _build_doc_lineage_stage(input_payload: PDFParserInput) -> tuple[ParserStageOutput, int]:
    from pension_data.parser.doc_lineage_backend import extract

    document = extract(
        input_payload.pdf_bytes,
        enable_ocr=True,
        ocr_backend=input_payload.doc_lineage_ocr_backend,
    )
    target_year = extract_plan_period_year(input_payload.plan_period)
    text_blocks: list[str] = []
    refs: list[str] = []
    scales: list[UnitScale | None] = []
    table_rows: list[dict[str, str]] = []
    positions_by_page = _extract_pypdf_line_positions_by_page(input_payload.pdf_bytes)
    for page_number, source_lines in document.page_lines:
        page_positions: list[_LineRowPosition | None] | None = None
        pypdf_page = positions_by_page.get(page_number)
        if pypdf_page is not None:
            pypdf_lines, candidate_positions = pypdf_page
            page_positions = _align_line_positions_to_source_lines(
                source_lines,
                pypdf_lines,
                candidate_positions,
            )
        lines = _normalize_candidate_lines(
            _rejoin_split_label_value_lines(source_lines, line_positions=page_positions),
            preserve_column_spaces=True,
        )
        line_scales = _page_line_money_scales(lines)
        text_blocks.extend(_coerce_printable(line) for line in lines)
        refs.extend(f"p.{page_number}#text" for _ in lines)
        scales.extend(line_scales)
        table_rows.extend(
            _extract_table_rows(
                page_number=page_number,
                lines=lines,
                target_year=target_year,
                line_money_scales=line_scales,
                text_block_offset=len(text_blocks) - len(lines),
            )
        )
    return (
        ParserStageOutput(
            text_blocks=tuple(text_blocks),
            text_block_evidence_refs=tuple(refs),
            table_rows=tuple(table_rows),
            stage_confidence=0.94,
            text_block_money_scales=tuple(scales),
        ),
        document.pages_unreadable,
    )


def _money_context_text_blocks[BlockMetadata](
    text_blocks: Sequence[str],
    block_metadata: Sequence[BlockMetadata],
) -> tuple[tuple[str, ...], tuple[BlockMetadata, ...]]:
    """Keep currency headings and currency-bearing metric lines for table-only parses."""
    kept_blocks: list[str] = []
    kept_metadata: list[BlockMetadata] = []
    for block, metadata in zip(text_blocks, block_metadata, strict=True):
        has_currency = _MONEY_CONTEXT_LINE_PATTERN.search(block) is not None
        # Magnitude-only headings are already represented by the row and block scales.
        compact_metric_row = (
            "$" in block
            and _metric_like_row_from_line(block) is not None
            and not _looks_like_prose_line(block)
            and detect_heading_money_scale(block) is not None
        )
        if (
            (is_money_unit_heading(block) and (has_currency or "$" in block))
            or (has_currency and _looks_like_metric_label(block))
            or compact_metric_row
        ):
            kept_blocks.append(block)
            kept_metadata.append(metadata)
    return tuple(kept_blocks), tuple(kept_metadata)


def _build_table_only_stage(input_payload: PDFParserInput) -> ParserStageOutput:
    full = _build_text_stage(input_payload)
    context_blocks, context_metadata = _money_context_text_blocks(
        full.text_blocks,
        tuple(
            enumerate(zip(full.text_block_evidence_refs, full.text_block_money_scales, strict=True))
        ),
    )
    return ParserStageOutput(
        text_blocks=context_blocks,
        text_block_evidence_refs=tuple(ref for _, (ref, _) in context_metadata),
        table_rows=full.table_rows,
        stage_confidence=0.91,
        text_block_money_scales=tuple(scale for _, (_, scale) in context_metadata),
        text_block_source_indexes=tuple(index for index, _ in context_metadata),
    )


def _build_text_only_stage(input_payload: PDFParserInput) -> ParserStageOutput:
    full = _build_text_stage(input_payload)
    ambiguous_contexts = {
        (row["evidence_ref"], row["match_context"])
        for row in full.table_rows
        if TABLE_ROW_AMBIGUITY_KEY in row
    }
    # A matching year-mapped occurrence still needs its column mapping in text fallback.
    rows = tuple(
        row
        for row in full.table_rows
        if TABLE_ROW_AMBIGUITY_KEY in row
        or (
            row.get("complex_table") == "true"
            and (row["evidence_ref"], row["match_context"]) in ambiguous_contexts
        )
    )
    return ParserStageOutput(
        text_blocks=full.text_blocks,
        text_block_evidence_refs=full.text_block_evidence_refs,
        table_rows=rows,
        stage_confidence=0.86,
        text_block_money_scales=full.text_block_money_scales,
    )


def _build_ocr_stage(input_payload: PDFParserInput) -> ParserStageOutput:
    if input_payload.ocr_extract is None:
        raise ValueError("ocr_not_configured")
    page_texts = tuple(
        text.strip()
        for text in input_payload.ocr_extract(input_payload.pdf_bytes)
        if isinstance(text, str) and text.strip()
    )
    if not page_texts:
        raise ValueError("ocr_returned_no_text")
    return _extract_text_and_tables(
        page_texts=page_texts,
        stage_confidence=0.72,
        target_year=extract_plan_period_year(input_payload.plan_period),
    )


def _build_actionable_flags(
    *,
    attempts: Sequence[ParserAttempt],
    escalation: EscalationEvent | None,
    partial: _StageCandidate | None,
) -> tuple[str, ...]:
    flags: list[str] = []
    if escalation is not None:
        flags.append(escalation.reason)
    for attempt in attempts:
        if attempt.failure_reason is None:
            continue
        flags.append(f"{attempt.stage_name}:{attempt.failure_reason}")
    if partial is not None and partial.missing_metrics:
        flags.append("missing_required_metrics:" + ",".join(partial.missing_metrics))
    if any("ocr_not_configured" in flag for flag in flags):
        flags.append("configure_ocr_fallback")
    return _dedupe_non_empty(flags)


def _collect_provenance_refs(raw: RawFundedActuarialInput | None) -> tuple[str, ...]:
    if raw is None:
        return ()
    refs: list[str] = []
    refs.extend(raw.text_block_evidence_refs)
    for row in raw.table_rows:
        ref = row.get("evidence_ref", "").strip()
        if ref:
            refs.append(ref)
    return _dedupe_non_empty(refs)


def _run_optional_hybrid_backend(
    *,
    input_payload: PDFParserInput,
    raw: RawFundedActuarialInput | None,
) -> HybridBackendResult | None:
    if raw is None or input_payload.hybrid_config is None:
        return None
    if not input_payload.hybrid_config.enable_docling:
        return None
    return run_hybrid_table_extraction(
        plan_id=input_payload.source_document_id,
        plan_period=input_payload.plan_period or input_payload.effective_date,
        raw=raw,
        config=input_payload.hybrid_config,
        docling_backend=input_payload.docling_backend,
    )


def parse_pdf_to_funded_input(input_payload: PDFParserInput) -> PDFParserResult:
    """Parse pension PDF bytes into funded/actuarial extraction-ready structures."""
    stage_candidates: dict[str, _StageCandidate] = {}
    unreadable_pages = 0

    def _stage(
        name: str, parser_name: str, builder: Callable[[PDFParserInput], ParserStageOutput]
    ) -> ParserStage[_StageCandidate]:
        def _parse() -> _StageCandidate:
            candidate = _evaluate_stage(
                input_payload,
                stage_name=name,
                output=builder(input_payload),
            )
            stage_candidates[name] = candidate
            return candidate

        return ParserStage(stage_name=name, parser_name=parser_name, parse=_parse)

    legacy_stages = (
        _stage("table_primary", "pdf_table_primary", _build_table_only_stage),
        _stage("text_fallback", "pdf_text_fallback", _build_text_only_stage),
        _stage("full_fallback", "pdf_ocr_fallback", _build_ocr_stage),
    )

    def _doc_lineage_stage(payload: PDFParserInput) -> ParserStageOutput:
        nonlocal unreadable_pages
        output, unreadable_pages = _build_doc_lineage_stage(payload)
        return output

    available = find_spec("doc_lineage") is not None
    if input_payload.parser_backend == "doc-lineage" and not available:
        raise ValueError("Doc-Lineage backend requested but the doc_lineage extra is not installed")
    use_doc_lineage = input_payload.parser_backend != "legacy" and available
    doc_lineage_stage = _stage("doc_lineage", "doc_lineage_extract", _doc_lineage_stage)
    ordered_stages: tuple[ParserStage[_StageCandidate], ...]
    if input_payload.parser_backend == "doc-lineage":
        ordered_stages = (doc_lineage_stage,)
    elif use_doc_lineage:
        ordered_stages = (doc_lineage_stage,) + legacy_stages
    else:
        ordered_stages = legacy_stages
    outcome = run_fallback_chain(
        domain="funded",
        stages=ordered_stages,
        is_complete=lambda candidate: not candidate.missing_metrics
        and (candidate.stage_name != "doc_lineage" or unreadable_pages == 0),
    )
    selected = outcome.result if outcome.result is not None else _best_partial(stage_candidates)
    escalation = outcome.escalation
    selected_raw = selected.raw if selected is not None else None
    hybrid_result = _run_optional_hybrid_backend(input_payload=input_payload, raw=selected_raw)
    flags = list(
        _build_actionable_flags(
            attempts=outcome.attempts,
            escalation=escalation,
            partial=selected,
        )
    )
    if unreadable_pages:
        flags.append(f"doc_lineage_unreadable_pages:{unreadable_pages}")
    return PDFParserResult(
        raw=selected_raw,
        stage_name=selected.stage_name if selected is not None else None,
        stage_confidence=selected.output.stage_confidence if selected is not None else 0.0,
        attempts=outcome.attempts,
        escalation=escalation,
        escalation_required=escalation is not None or unreadable_pages > 0,
        missing_metrics=(
            selected.missing_metrics if selected is not None else FUNDED_ACTUARIAL_REQUIRED_METRICS
        ),
        actionable_flags=_dedupe_non_empty(flags),
        provenance_refs=_collect_provenance_refs(selected_raw),
        hybrid_result=hybrid_result,
    )
