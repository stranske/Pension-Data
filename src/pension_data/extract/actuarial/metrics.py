"""Funded/actuarial metric extraction with diagnostics and normalization."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Literal, cast, get_args

from pension_data.db.models.funded_actuarial import (
    FUNDED_ACTUARIAL_REQUIRED_METRICS,
    ExtractionDiagnostic,
    FundedActuarialMetricName,
    FundedActuarialStagingFact,
    MetricExtractionMethod,
)
from pension_data.extract.common.evidence import table_evidence_ref, text_block_evidence_ref
from pension_data.interop.manager_table import ManagerRow
from pension_data.normalize.financial_units import (
    UnitScale,
    currency_from_unit_scale,
    normalize_money_to_usd,
    replace_unit_scale_currency,
)
from pension_data.normalize.numeric_parsing import (
    _MONEY_UNIT_HEADING_PATTERN,
    _THOUSAND_ZEROS_PATTERN,
    _UNIT_CURRENCY_FRAGMENT,
    _first_metric_char_index,
    _has_parseable_metric_number,
)
from pension_data.normalize.numeric_parsing import (
    detect_currency as _detect_currency,
)
from pension_data.normalize.numeric_parsing import (
    detect_heading_money_scale as _detect_heading_money_scale,
)
from pension_data.normalize.numeric_parsing import (
    explicit_money_scale as _explicit_money_scale,
)
from pension_data.normalize.numeric_parsing import (
    extract_money_unit_context as _extract_money_unit_context,
)
from pension_data.normalize.numeric_parsing import (
    find_numeric_token as _find_numeric_token,
)
from pension_data.normalize.numeric_parsing import (
    parse_money_numeric_token as _parse_money_numeric_token,
)
from pension_data.normalize.numeric_parsing import (
    parse_numeric_token as _parse_numeric_token,
)
from pension_data.normalize.numeric_parsing import (
    truncate_at_sentence_boundary as _truncate_at_sentence_boundary,
)
from pension_data.normalize.ratio_normalization import to_ratio

ParserMetricKind = Literal["money", "ratio", "count"]
# Where a money value's unit scale came from: the value/row itself, the enclosing
# table or page heading, or the document-wide `default_money_unit_scale`.
MoneyScaleSource = Literal["explicit", "heading", "default"]

# Table-row key the parser uses to carry the unit declared by the enclosing
# table/page heading (e.g. "(in thousands)") to each row beneath it.
TABLE_ROW_MONEY_SCALE_KEY = "money_unit_scale"
TABLE_ROW_AMBIGUITY_KEY = "year_ambiguity"
TABLE_ROW_SOURCE_INDEX_KEY = "source_text_block_index"
DURATION_UNIT_SUFFIX_PATTERN = re.compile(r"\s*(?:years?|months?|weeks?|days?)\b", re.IGNORECASE)
_UNIT_SCALES: frozenset[str] = frozenset(get_args(UnitScale))

PARSER_VERSION = "funded_actuarial_v1"
_VALUE_TOLERANCE = 1e-9
_YEAR_KEY_PATTERN = re.compile(r"^(?:19|20)\d{2}$")
_YEAR_TOKEN_PATTERN = re.compile(r"(?<!\d)((?:19|20)\d{2})(?!\d)")
_TABLE_CHANGE_COLUMN_KEY_PATTERN = re.compile(r"(?i)^%?\s*change|change\s*%?$")
_VALUE_TRAILING_UNIT_PATTERN = re.compile(
    rf"(?:\s*(?:in\s+(?:{_UNIT_CURRENCY_FRAGMENT}\s+)?)?"
    r"(?:thousands?|millions?|billions?|bn|mm|k)\b"
    r"|\s+in\s+000(?:'?s)?(?![\w]|[,.]\d)"
    r"|\s*\(\s*\$?\s*(?:in\s+)?(?:thousands?|millions?|billions?|000(?:'?s)?)\s*\))?"
    r"(?:\s+(?:(?:in|of)\s+)?(?:canadian\s+dollars?|u\.?s\.?\s+dollars?|dollars?|"
    r"euros?|pounds?\s+sterling|cad|eur|gbp|usd)\b"
    r"|\s*\(\s*(?:cad|eur|gbp|usd|c\$|us\$|\$|€|£)\s*\))?",
    re.IGNORECASE,
)

_METRIC_DEFINITIONS: dict[FundedActuarialMetricName, tuple[ParserMetricKind, tuple[str, ...]]] = {
    "funded_ratio": ("ratio", ("funded ratio", "funding ratio")),
    "aal_usd": ("money", ("aal", "actuarial accrued liability")),
    "ava_usd": ("money", ("ava", "actuarial value of assets")),
    "discount_rate": ("ratio", ("discount rate", "assumed return")),
    "employer_contribution_rate": ("ratio", ("employer contribution rate", "adc rate")),
    "employee_contribution_rate": ("ratio", ("employee contribution rate",)),
    "participant_count": ("count", ("participant count", "active participants")),
}


@dataclass(frozen=True, slots=True)
class RawFundedActuarialInput:
    """Raw report fragments for funded/actuarial extraction."""

    source_document_id: str
    source_url: str
    effective_date: str
    ingestion_date: str
    default_money_unit_scale: UnitScale
    text_blocks: tuple[str, ...]
    table_rows: tuple[dict[str, str], ...]
    text_block_evidence_refs: tuple[str, ...] = ()
    # Parallel to `text_blocks`: the money unit declared by the enclosing table/page
    # heading for each block, or None when no heading declared one.
    text_block_money_scales: tuple[UnitScale | None, ...] = ()
    # The parser has already resolved heading scope for every row and text block.
    money_scales_are_page_scoped: bool = False
    manager_rows: tuple[ManagerRow, ...] = ()
    # Original block indexes when a parser stage keeps only a subset of the page text.
    text_block_source_indexes: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class _CandidateMetric:
    metric_name: FundedActuarialMetricName
    as_reported_value: float | None
    normalized_value: float | None
    as_reported_unit: str | None
    normalized_unit: str | None
    extraction_method: MetricExtractionMethod
    confidence: float
    evidence_ref: str
    money_scale_source: MoneyScaleSource | None = None
    match_context: str = ""


def _extract_numeric_and_window_after_alias(
    *,
    text: str,
    aliases: tuple[str, ...],
    metric_kind: ParserMetricKind,
    clause_allowed: Callable[[str], bool] | None = None,
) -> tuple[float, str, str] | None:
    lowered = text.lower()
    candidates: list[tuple[int, float, str, str]] = []
    for alias in aliases:
        start_index = 0
        while True:
            match_index = lowered.find(alias, start_index)
            if match_index == -1:
                break
            search_start = match_index + len(alias)
            window = text[search_start : search_start + 96]
            # Do not let the value search cross a sentence boundary: an alias with no
            # value ("Funded ratio not disclosed.") must not capture the next
            # sentence's number (a nearby AAL figure).
            window = _truncate_at_sentence_boundary(window)
            parsed = _find_numeric_token(window, skip_money_unit_annotations=metric_kind == "money")
            if parsed is not None:
                value, value_end = parsed
                if DURATION_UNIT_SUFFIX_PATTERN.match(window, value_end):
                    start_index = search_start
                    continue
                trailing = _VALUE_TRAILING_UNIT_PATTERN.match(window, value_end)
                local_span = window[: trailing.end() if trailing is not None else value_end]
                prefix = text[:match_index]
                sentence_start = 0
                for boundary in re.finditer(r"(?<!\b[A-Za-z])[.;!?](?:\s|$)", prefix):
                    sentence_start = boundary.end()
                clause = text[sentence_start : search_start + len(local_span)].strip()
                if clause_allowed is not None and not clause_allowed(clause):
                    start_index = match_index + len(alias)
                    continue
                candidates.append((search_start, value, local_span, clause))
            start_index = match_index + len(alias)

    if candidates:
        _, value, window, sentence = sorted(candidates, key=lambda row: row[0])[0]
        return value, window, sentence
    # Alias present but no value within its sentence-bounded window: treat as
    # "not disclosed" rather than grabbing an unrelated number elsewhere in the text
    # (which let a nearby AAL figure become the funded ratio). #637
    return None


def _coerce_unit_scale(value: object) -> UnitScale | None:
    if isinstance(value, str) and value in _UNIT_SCALES:
        return cast(UnitScale, value)
    return None


def _resolve_money_scale(
    *,
    raw_text: str,
    heading_money_scale: UnitScale | None,
    fallback_money_scale: UnitScale,
    currency_context: str = "",
    row_context: str = "",
    row_label_money_scale: UnitScale | None = None,
) -> tuple[UnitScale, MoneyScaleSource]:
    """Resolve scale as (1) row/cell explicit unit, (2) heading unit, (3) fallback.

    The magnitude tier follows that precedence; the currency comes from explicit
    ISO-4217 tokens in ``currency_context`` (page/table headings, row label) or the
    value itself, else from the heading or fallback scale.
    """
    tier: UnitScale
    source: MoneyScaleSource
    explicit = (
        _explicit_money_scale(raw_text)
        or row_label_money_scale
        or _detect_heading_money_scale(row_context)
    )
    if explicit is not None:
        tier, source = explicit, "explicit"
    elif heading_money_scale is not None:
        tier, source = heading_money_scale, "heading"
    else:
        tier, source = fallback_money_scale, "default"
    currency = _detect_currency(
        f"{currency_context} {row_context}",
        fallback=currency_from_unit_scale(heading_money_scale or fallback_money_scale),
        hint=raw_text,
    )
    return replace_unit_scale_currency(tier, currency=currency), source


_PLAN_TYPE_K_PATTERN = re.compile(r"\d+\s*\(k\)", re.IGNORECASE)
_HEADING_SENTENCE_SPLIT_PATTERN = re.compile(r"(?<!\b[A-Za-z])[.;!?](?:\s|$)")
_EVIDENCE_PAGE_KEY_PATTERN = re.compile(r"^p\.(\d+)", re.IGNORECASE)


def _iter_document_heading_segments(block: str) -> Iterator[str]:
    """Split a block into heading-scope segments without breaking wrapped unit declarations."""
    for sentence in _HEADING_SENTENCE_SPLIT_PATTERN.split(block):
        lines = [line.strip() for line in sentence.splitlines() if line.strip()]
        line_index = 0
        while line_index < len(lines):
            segment = lines[line_index]
            line_index += 1
            balance = segment.count("(") - segment.count(")")
            if balance > 0:
                # Consume at most two continuation lines, and only after finding a close.
                for next_index in range(line_index, min(line_index + 2, len(lines))):
                    continuation = lines[next_index]
                    before_close = continuation
                    for paren in re.finditer(r"[()]", continuation):
                        balance += 1 if paren.group() == "(" else -1
                        if balance == 0:
                            before_close = continuation[: paren.start()]
                            break
                    if _has_parseable_metric_number(before_close):
                        # Join a metric-bearing continuation only when the wrapped unit
                        # declaration closes on it and precedes its first figure.
                        metric_start = _first_metric_char_index(continuation)
                        unit_prefix = "\n".join(
                            [segment, *lines[line_index:next_index], continuation[:metric_start]]
                        )
                        if balance != 0 or _detect_heading_money_scale(unit_prefix) is None:
                            break
                    if balance == 0:
                        segment = "\n".join([segment, *lines[line_index : next_index + 1]])
                        line_index = next_index + 1
                        break
            yield segment


def _leading_parenthetical_money_unit_scope(cleaned: str) -> str | None:
    """Return a leading ``(...)`` fragment when it alone declares a money unit."""
    stripped = cleaned.lstrip()
    if not stripped.startswith("("):
        return None
    depth = 0
    for index, char in enumerate(stripped):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                candidate = stripped[: index + 1]
                metric_start = _first_metric_char_index(candidate)
                scope = candidate[:metric_start] if metric_start is not None else candidate
                return scope if _detect_heading_money_scale(scope) is not None else None
    return None


def _page_key_from_evidence_ref(evidence_ref: str) -> str:
    if not evidence_ref:
        return ""
    match = _EVIDENCE_PAGE_KEY_PATTERN.match(evidence_ref.strip())
    if match is None:
        return ""
    return f"p.{match.group(1)}"


def _money_unit_context_by_page(
    text_blocks: tuple[str, ...],
    text_block_evidence_refs: tuple[str, ...],
) -> dict[str, str]:
    blocks_by_page: dict[str, list[str]] = {}
    for index, block in enumerate(text_blocks):
        page_key = ""
        if index < len(text_block_evidence_refs):
            page_key = _page_key_from_evidence_ref(text_block_evidence_refs[index])
        blocks_by_page.setdefault(page_key, []).append(block)
    return {
        page_key: _extract_money_unit_context(tuple(blocks))
        for page_key, blocks in blocks_by_page.items()
    }


def _table_row_label_money_scale(label: str) -> UnitScale | None:
    """Unit a table row's label states, including abbreviations such as "($mm)" or "($bn)".

    Plan-type names such as "457(k)" are not units and are ignored.
    """
    return _explicit_money_scale(_PLAN_TYPE_K_PATTERN.sub(" ", label)) or (
        _detect_heading_money_scale(label)
    )


def _document_heading_money_scale(text_blocks: tuple[str, ...]) -> UnitScale | None:
    """Return the unit the document's headings declare when they all agree, else None.

    Used for values whose row/block carries no heading scale of its own (for example
    inputs built without the parser's per-line scoping); conflicting declarations
    leave such values unscoped rather than guess.
    """
    declared: set[UnitScale] = set()
    for block in text_blocks:
        for sentence in _HEADING_SENTENCE_SPLIT_PATTERN.split(block):
            follows_metric = False
            for segment in _iter_document_heading_segments(sentence):
                cleaned = segment.strip()
                if not cleaned:
                    continue
                if follows_metric and not _has_parseable_metric_number(cleaned):
                    # A unit fragment trailing a metric line in the same sentence scopes
                    # that metric only; it does not declare a document-wide scale.
                    continue
                if _has_parseable_metric_number(cleaned):
                    follows_metric = True
                    scale = None
                    parenthetical_scope = _leading_parenthetical_money_unit_scope(cleaned)
                    if _MONEY_UNIT_HEADING_PATTERN.match(cleaned) or _THOUSAND_ZEROS_PATTERN.match(
                        cleaned.lstrip()
                    ):
                        metric_start = _first_metric_char_index(cleaned)
                        scope_text = (
                            cleaned[:metric_start].strip() if metric_start is not None else cleaned
                        )
                        scale = _detect_heading_money_scale(scope_text) if scope_text else None
                    elif parenthetical_scope is not None:
                        scale = _detect_heading_money_scale(parenthetical_scope)
                else:
                    scale = _detect_heading_money_scale(cleaned)
                if scale is not None:
                    declared.add(scale)
    if len(declared) == 1:
        return next(iter(declared))
    return None


def _normalize_metric_value(
    *,
    metric_kind: ParserMetricKind,
    raw_text: str,
    raw_value: float,
    fallback_money_scale: UnitScale,
    heading_money_scale: UnitScale | None = None,
    unit_context: str = "",
    row_context: str = "",
    row_label_money_scale: UnitScale | None = None,
) -> tuple[float, float, str, str, MoneyScaleSource | None]:
    lowered = raw_text.lower()
    if metric_kind == "money":
        scale, scale_source = _resolve_money_scale(
            raw_text=raw_text,
            heading_money_scale=heading_money_scale,
            fallback_money_scale=fallback_money_scale,
            currency_context=unit_context,
            row_context=row_context,
            row_label_money_scale=row_label_money_scale,
        )
        normalized = normalize_money_to_usd(raw_value, unit_scale=scale)
        if normalized is None:
            raise ValueError("money normalization unexpectedly returned None")
        return raw_value, normalized, scale, currency_from_unit_scale(scale), scale_source

    if metric_kind == "ratio":
        if "%" in raw_text or "percent" in lowered:
            normalized = to_ratio(raw_value, explicitly_percent=True)
            if normalized is None:
                raise ValueError("ratio normalization unexpectedly returned None")
            return raw_value, normalized, "percent", "ratio", None
        normalized = to_ratio(raw_value)
        if normalized is None:
            raise ValueError("ratio normalization unexpectedly returned None")
        if raw_value > 1.0:
            return raw_value, normalized, "percent_assumed", "ratio", None
        return raw_value, normalized, "ratio", "ratio", None

    return raw_value, float(int(round(raw_value))), "count", "count", None


def _find_candidate_in_text(
    *,
    metric_name: FundedActuarialMetricName,
    metric_kind: ParserMetricKind,
    aliases: tuple[str, ...],
    text: str,
    evidence_ref: str,
    fallback_money_scale: UnitScale,
    heading_money_scale: UnitScale | None = None,
    unit_context: str = "",
) -> _CandidateMetric | None:
    lowered = text.lower()
    if not any(alias in lowered for alias in aliases):
        return None
    clause_allowed: Callable[[str], bool] | None = (
        _aal_clause_allowed if metric_name == "aal_usd" else None
    )
    matched = _extract_numeric_and_window_after_alias(
        text=text,
        aliases=aliases,
        metric_kind=metric_kind,
        clause_allowed=clause_allowed,
    )
    if matched is None:
        return None
    numeric, value_window, sentence = matched
    as_reported, normalized, as_unit, normalized_unit, scale_source = _normalize_metric_value(
        metric_kind=metric_kind,
        raw_text=value_window if metric_kind == "money" else text,
        raw_value=numeric,
        fallback_money_scale=fallback_money_scale,
        heading_money_scale=heading_money_scale,
        unit_context=unit_context,
        row_context=sentence if metric_kind == "money" else "",
    )
    return _CandidateMetric(
        metric_name=metric_name,
        as_reported_value=as_reported,
        normalized_value=normalized,
        as_reported_unit=as_unit,
        normalized_unit=normalized_unit,
        extraction_method="text_pattern",
        confidence=0.84,
        evidence_ref=evidence_ref,
        money_scale_source=scale_source,
        match_context=sentence,
    )


def extract_plan_period_year(plan_period: str | None) -> str | None:
    """Return the 4-digit year encoded in a plan period string (e.g. 'FY2024' -> '2024')."""
    if not plan_period:
        return None
    matches = list(_YEAR_TOKEN_PATTERN.finditer(plan_period))
    if not matches:
        return None
    return matches[-1].group(1)


def _select_table_row_value(row: dict[str, str], *, target_year: str | None) -> str:
    year_keys_in_row = {
        key.strip()
        for key in row
        if _YEAR_KEY_PATTERN.fullmatch(key.strip())
        and not _TABLE_CHANGE_COLUMN_KEY_PATTERN.fullmatch(key.strip())
    }
    year_values = {
        key.strip(): raw_value.strip()
        for key, raw_value in row.items()
        if _YEAR_KEY_PATTERN.fullmatch(key.strip())
        and not _TABLE_CHANGE_COLUMN_KEY_PATTERN.fullmatch(key.strip())
        and raw_value.strip()
    }
    if year_keys_in_row or year_values:
        ordered_years = sorted(year_values, key=int, reverse=True)
        if target_year is not None:
            if target_year in year_keys_in_row:
                return year_values.get(target_year, "")
            if ordered_years:
                return year_values[ordered_years[0]]
            return row.get("value", "").strip()
        if ordered_years:
            return year_values[ordered_years[0]]
    return row.get("value", "").strip()


def _aal_alias_match_disallowed(*, label: str) -> bool:
    return "unfunded" in label


def _aal_clause_allowed(clause: str) -> bool:
    return not _aal_alias_match_disallowed(label=clause.lower())


def _discount_rate_rank_context(candidate: _CandidateMetric) -> str:
    if candidate.extraction_method == "table_lookup":
        context = candidate.match_context
        return context.split("|", 1)[0].strip()
    return candidate.match_context


def _evidence_ref_page_sort_key(evidence_ref: str) -> tuple[int, str]:
    page_match = re.search(r"^p\.(\d+)", evidence_ref.strip())
    page_number = int(page_match.group(1)) if page_match is not None else 0
    return (page_number, evidence_ref)


def _discount_rate_candidate_rank(
    candidate: _CandidateMetric,
) -> tuple[int, float, tuple[int, str]]:
    """Lower sort key ranks earlier (preferred)."""
    lowered = _discount_rate_rank_context(candidate).lower()
    if "ldrom" in lowered:
        rank = 2
    elif "gasb" in lowered or "funding" in lowered:
        rank = 0
    else:
        rank = 1
    return (
        rank,
        -candidate.confidence,
        _evidence_ref_page_sort_key(candidate.evidence_ref),
    )


def _find_candidate_in_table_row(
    *,
    metric_name: FundedActuarialMetricName,
    metric_kind: ParserMetricKind,
    aliases: tuple[str, ...],
    row: dict[str, str],
    fallback_money_scale: UnitScale,
    unit_context: str = "",
    document_heading_money_scale: UnitScale | None = None,
    target_year: str | None = None,
) -> _CandidateMetric | None:
    label = row.get("label", "").strip().lower()
    if not label:
        return None
    if not any(alias in label for alias in aliases):
        return None
    if metric_name == "aal_usd" and _aal_alias_match_disallowed(label=label):
        return None
    value_text = _select_table_row_value(row, target_year=target_year)
    if not value_text:
        return None
    parse_value = _parse_money_numeric_token if metric_kind == "money" else _parse_numeric_token
    numeric = parse_value(value_text)
    if numeric is None:
        return None
    match_context = row.get("match_context", label).strip() or label
    label_money_scale = _table_row_label_money_scale(label)
    heading_money_scale = (
        _coerce_unit_scale(row.get(TABLE_ROW_MONEY_SCALE_KEY)) or document_heading_money_scale
    )
    as_reported, normalized, as_unit, normalized_unit, scale_source = _normalize_metric_value(
        metric_kind=metric_kind,
        raw_text=value_text,
        raw_value=numeric,
        fallback_money_scale=fallback_money_scale,
        heading_money_scale=heading_money_scale,
        unit_context=unit_context,
        row_context=label,
        row_label_money_scale=label_money_scale,
    )
    evidence_ref = table_evidence_ref(row.get("evidence_ref"))
    return _CandidateMetric(
        metric_name=metric_name,
        as_reported_value=as_reported,
        normalized_value=normalized,
        as_reported_unit=as_unit,
        normalized_unit=normalized_unit,
        extraction_method="table_lookup",
        confidence=0.93,
        evidence_ref=evidence_ref,
        money_scale_source=scale_source,
        match_context=match_context,
    )


def _resolve_candidates(
    *,
    metric_name: FundedActuarialMetricName,
    candidates: list[_CandidateMetric],
    ambiguous_rows: list[dict[str, str]],
) -> tuple[_CandidateMetric | None, list[ExtractionDiagnostic]]:
    # Review rows are keyed by metric and code, so one diagnostic carries every ambiguity.
    ambiguity_messages: list[str] = []
    ambiguity_refs: list[str] = []
    for row in ambiguous_rows:
        evidence_ref = table_evidence_ref(row.get("evidence_ref"))
        row_text = row.get("match_context") or row.get("label", "")
        ambiguity_messages.append(f"{row[TABLE_ROW_AMBIGUITY_KEY]}: '{row_text}' ({evidence_ref})")
        ambiguity_refs.append(evidence_ref)

    unique_values = sorted(
        {
            round(candidate.normalized_value or 0.0, 9)
            for candidate in candidates
            if candidate.normalized_value is not None
        }
    )
    if len(unique_values) > 1 and max(unique_values) - min(unique_values) > _VALUE_TOLERANCE:
        ambiguity_messages.append(
            f"multiple normalized values found for '{metric_name}': "
            + ", ".join(str(value) for value in unique_values)
        )
        ambiguity_refs.extend(candidate.evidence_ref for candidate in candidates)

    diagnostics: list[ExtractionDiagnostic] = []
    if ambiguity_messages:
        diagnostics.append(
            ExtractionDiagnostic(
                code="ambiguous_metric",
                severity="warning",
                metric_name=metric_name,
                message="; ".join(dict.fromkeys(ambiguity_messages)),
                evidence_refs=tuple(dict.fromkeys(ambiguity_refs)),
            )
        )
    if not candidates:
        diagnostics.append(
            ExtractionDiagnostic(
                code="missing_metric",
                severity="warning",
                metric_name=metric_name,
                message=f"required metric '{metric_name}' was not found in text or tables",
                evidence_refs=(),
            )
        )
        return None, diagnostics

    if metric_name == "discount_rate":
        chosen = sorted(candidates, key=_discount_rate_candidate_rank)[0]
    else:
        chosen = sorted(
            candidates,
            key=lambda item: (
                item.confidence,
                item.extraction_method == "table_lookup",
                item.evidence_ref,
            ),
            reverse=True,
        )[0]
    return chosen, diagnostics


def extract_funded_and_actuarial_metrics(
    *,
    plan_id: str,
    plan_period: str,
    raw: RawFundedActuarialInput,
) -> tuple[list[FundedActuarialStagingFact], list[ExtractionDiagnostic]]:
    """Extract required funded/actuarial fields with diagnostics and confidence scores."""
    candidates_by_metric: dict[FundedActuarialMetricName, list[_CandidateMetric]] = {
        metric_name: [] for metric_name in FUNDED_ACTUARIAL_REQUIRED_METRICS
    }
    unit_context_by_page = _money_unit_context_by_page(
        raw.text_blocks,
        raw.text_block_evidence_refs,
    )
    document_unit_context = _extract_money_unit_context(raw.text_blocks)
    document_heading_money_scale = (
        None if raw.money_scales_are_page_scoped else _document_heading_money_scale(raw.text_blocks)
    )
    ambiguous_rows_by_metric: dict[FundedActuarialMetricName, list[dict[str, str]]] = {
        metric_name: [] for metric_name in FUNDED_ACTUARIAL_REQUIRED_METRICS
    }
    target_year = extract_plan_period_year(plan_period)
    ambiguous_rows = [row for row in raw.table_rows if TABLE_ROW_AMBIGUITY_KEY in row]

    for metric_name, (metric_kind, aliases) in _METRIC_DEFINITIONS.items():
        ambiguous_blocks: set[tuple[str, str, str | None]] = set()
        for row in ambiguous_rows:
            label = row.get("label", "").lower()
            if metric_name == "aal_usd" and _aal_alias_match_disallowed(label=label):
                continue
            if any(alias in label for alias in aliases):
                evidence_ref = table_evidence_ref(row.get("evidence_ref"))
                text_ref = evidence_ref.removesuffix("#table") + "#text"
                ambiguous_blocks.add(
                    (text_ref, row.get("match_context", ""), row.get(TABLE_ROW_SOURCE_INDEX_KEY))
                )
                ambiguous_rows_by_metric[metric_name].append(row)
        if ambiguous_blocks:
            ambiguous_contexts = {(ref, block) for ref, block, _ in ambiguous_blocks}
            for row in raw.table_rows:
                if row.get("complex_table") != "true" or TABLE_ROW_SOURCE_INDEX_KEY not in row:
                    continue
                text_ref = (
                    table_evidence_ref(row.get("evidence_ref")).removesuffix("#table") + "#text"
                )
                context = row.get("match_context", "")
                if (text_ref, context) in ambiguous_contexts:
                    # Read this occurrence through its mapped columns instead of its raw text.
                    ambiguous_blocks.add((text_ref, context, row[TABLE_ROW_SOURCE_INDEX_KEY]))
        for index, block in enumerate(raw.text_blocks):
            provided_ref = (
                raw.text_block_evidence_refs[index]
                if index < len(raw.text_block_evidence_refs)
                else ""
            )
            source_index = (
                raw.text_block_source_indexes[index] if raw.text_block_source_indexes else index
            )
            source_block = (provided_ref, block, str(source_index))
            if source_block in ambiguous_blocks or (provided_ref, block, None) in ambiguous_blocks:
                continue
            page_key = _page_key_from_evidence_ref(provided_ref)
            candidate = _find_candidate_in_text(
                metric_name=metric_name,
                metric_kind=metric_kind,
                aliases=aliases,
                text=block,
                evidence_ref=provided_ref or text_block_evidence_ref(index),
                fallback_money_scale=raw.default_money_unit_scale,
                heading_money_scale=(
                    raw.text_block_money_scales[index]
                    if index < len(raw.text_block_money_scales)
                    else None
                )
                or document_heading_money_scale,
                unit_context=(
                    (unit_context_by_page.get(page_key) if page_key else None)
                    or document_unit_context
                ),
            )
            if candidate is not None:
                candidates_by_metric[metric_name].append(candidate)
        for row in raw.table_rows:
            if TABLE_ROW_AMBIGUITY_KEY in row:
                continue
            row_page_key = _page_key_from_evidence_ref(table_evidence_ref(row.get("evidence_ref")))
            candidate = _find_candidate_in_table_row(
                metric_name=metric_name,
                metric_kind=metric_kind,
                aliases=aliases,
                row=row,
                fallback_money_scale=raw.default_money_unit_scale,
                unit_context=(
                    (unit_context_by_page.get(row_page_key) if row_page_key else None)
                    or document_unit_context
                ),
                document_heading_money_scale=document_heading_money_scale,
                target_year=target_year,
            )
            if candidate is not None:
                candidates_by_metric[metric_name].append(candidate)

    staging_facts: list[FundedActuarialStagingFact] = []
    diagnostics: list[ExtractionDiagnostic] = []
    for metric_name in FUNDED_ACTUARIAL_REQUIRED_METRICS:
        selected, metric_diagnostics = _resolve_candidates(
            metric_name=metric_name,
            candidates=candidates_by_metric[metric_name],
            ambiguous_rows=ambiguous_rows_by_metric[metric_name],
        )
        diagnostics.extend(metric_diagnostics)
        if selected is None:
            continue
        if selected.money_scale_source == "default":
            diagnostics.append(
                ExtractionDiagnostic(
                    code="money_unit_assumed",
                    severity="warning",
                    metric_name=metric_name,
                    message=(
                        f"no row-level or table/page-heading unit declared for '{metric_name}'; "
                        f"assumed default_money_unit_scale '{raw.default_money_unit_scale}'"
                    ),
                    evidence_refs=(selected.evidence_ref,),
                )
            )
        if (
            selected.metric_name in {"aal_usd", "ava_usd"}
            and selected.normalized_unit is not None
            and selected.normalized_unit != "usd"
        ):
            diagnostics.append(
                ExtractionDiagnostic(
                    code="non_usd_currency",
                    severity="warning",
                    metric_name=metric_name,
                    message=(
                        f"metric '{metric_name}' is reported in "
                        f"{selected.normalized_unit.upper()}, not USD"
                    ),
                    evidence_refs=(selected.evidence_ref,),
                )
            )
        staging_facts.append(
            FundedActuarialStagingFact(
                plan_id=plan_id,
                plan_period=plan_period,
                metric_name=metric_name,
                as_reported_value=selected.as_reported_value,
                normalized_value=selected.normalized_value,
                as_reported_unit=selected.as_reported_unit,
                normalized_unit=selected.normalized_unit,
                effective_date=raw.effective_date,
                ingestion_date=raw.ingestion_date,
                source_document_id=raw.source_document_id,
                source_url=raw.source_url,
                extraction_method=selected.extraction_method,
                confidence=selected.confidence,
                parser_version=PARSER_VERSION,
                evidence_refs=(selected.evidence_ref,),
            )
        )

    staging_facts.sort(key=lambda row: row.metric_name)
    diagnostics.sort(key=lambda item: (item.metric_name, item.code, item.message))
    return staging_facts, diagnostics
