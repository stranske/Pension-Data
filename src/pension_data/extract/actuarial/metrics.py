"""Funded/actuarial metric extraction with diagnostics and normalization."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

from pension_data.db.models.funded_actuarial import (
    FUNDED_ACTUARIAL_REQUIRED_METRICS,
    ExtractionDiagnostic,
    FundedActuarialMetricName,
    FundedActuarialStagingFact,
    MetricExtractionMethod,
)
from pension_data.extract.common.evidence import table_evidence_ref, text_block_evidence_ref
from pension_data.normalize.financial_units import (
    UnitScale,
    currency_from_unit_scale,
    normalize_money_to_usd,
)
from pension_data.normalize.numeric_parsing import (
    NUMBER_PATTERN as _NUMBER_PATTERN,
)
from pension_data.normalize.numeric_parsing import (
    detect_money_scale as _detect_money_scale,
)
from pension_data.normalize.numeric_parsing import (
    extract_money_unit_context as _extract_money_unit_context,
)
from pension_data.normalize.numeric_parsing import (
    is_year_like_token as _is_year_like_token,
)
from pension_data.normalize.numeric_parsing import (
    parse_numeric_token as _parse_numeric_token,
)
from pension_data.normalize.numeric_parsing import (
    truncate_at_sentence_boundary as _truncate_at_sentence_boundary,
)
from pension_data.normalize.ratio_normalization import to_ratio

ParserMetricKind = Literal["money", "ratio", "count"]

PARSER_VERSION = "funded_actuarial_v1"
_VALUE_TOLERANCE = 1e-9
_YEAR_KEY_PATTERN = re.compile(r"(?:19|20)\d{2}")
_YEAR_TOKEN_PATTERN = re.compile(r"(?<!\d)((?:19|20)\d{2})(?!\d)")
_VALUE_TRAILING_UNIT_PATTERN = re.compile(
    r"^(?:\s*(?:thousands?|millions?|billions?|bn|mm|k)\b)?"
    r"(?:\s+(?:of\s+)?(?:canadian\s+dollars?|u\.?s\.?\s+dollars?|dollars?|"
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


def _local_money_value_span(window: str) -> str:
    """Return the portion of ``window`` up through the matched number and its unit suffix."""
    for match in _NUMBER_PATTERN.finditer(window):
        token = match.group(0)
        if _is_year_like_token(token):
            continue
        if _parse_numeric_token(token, skip_year_like=False) is None:
            continue
        trailing = _VALUE_TRAILING_UNIT_PATTERN.match(window[match.end() :])
        end_index = match.end() + (trailing.end() if trailing is not None else 0)
        return window[:end_index]
    return window


def _extract_numeric_and_window_after_alias(
    *, text: str, aliases: tuple[str, ...]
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
            parsed = _parse_numeric_token(window)
            if parsed is not None:
                local_span = _local_money_value_span(window)
                prefix = text[:match_index]
                sentence_start = 0
                for boundary in re.finditer(r"(?<!\b[A-Za-z])[.;!?](?:\s|$)", prefix):
                    sentence_start = boundary.end()
                clause = text[sentence_start : search_start + len(local_span)].strip()
                candidates.append((search_start, parsed, local_span, clause))
            start_index = match_index + len(alias)

    if candidates:
        _, value, window, sentence = sorted(candidates, key=lambda row: row[0])[0]
        return value, window, sentence
    # Alias present but no value within its sentence-bounded window: treat as
    # "not disclosed" rather than grabbing an unrelated number elsewhere in the text
    # (which let a nearby AAL figure become the funded ratio). #637
    return None


def _parse_numeric_token_after_alias(*, text: str, aliases: tuple[str, ...]) -> float | None:
    matched = _extract_numeric_and_window_after_alias(text=text, aliases=aliases)
    return matched[0] if matched is not None else None


def _normalize_metric_value(
    *,
    metric_kind: ParserMetricKind,
    raw_text: str,
    raw_value: float,
    fallback_money_scale: UnitScale,
    unit_context: str = "",
    magnitude_hint: str | None = None,
) -> tuple[float, float, str, str]:
    lowered = raw_text.lower()
    if metric_kind == "money":
        scale_context = f"{unit_context} {raw_text}".strip()
        scale = _detect_money_scale(
            scale_context,
            fallback=fallback_money_scale,
            magnitude_hint=magnitude_hint if magnitude_hint is not None else raw_text,
        )
        normalized = normalize_money_to_usd(raw_value, unit_scale=scale)
        if normalized is None:
            raise ValueError("money normalization unexpectedly returned None")
        currency = currency_from_unit_scale(scale)
        return raw_value, normalized, scale, currency

    if metric_kind == "ratio":
        if "%" in raw_text or "percent" in lowered:
            normalized = to_ratio(raw_value, explicitly_percent=True)
            if normalized is None:
                raise ValueError("ratio normalization unexpectedly returned None")
            return raw_value, normalized, "percent", "ratio"
        normalized = to_ratio(raw_value)
        if normalized is None:
            raise ValueError("ratio normalization unexpectedly returned None")
        if raw_value > 1.0:
            return raw_value, normalized, "percent_assumed", "ratio"
        return raw_value, normalized, "ratio", "ratio"

    return raw_value, float(int(round(raw_value))), "count", "count"


def _find_candidate_in_text(
    *,
    metric_name: FundedActuarialMetricName,
    metric_kind: ParserMetricKind,
    aliases: tuple[str, ...],
    text: str,
    evidence_ref: str,
    fallback_money_scale: UnitScale,
    unit_context: str = "",
) -> _CandidateMetric | None:
    lowered = text.lower()
    if not any(alias in lowered for alias in aliases):
        return None
    matched = _extract_numeric_and_window_after_alias(text=text, aliases=aliases)
    if matched is None:
        return None
    numeric, value_window, sentence = matched
    as_reported, normalized, as_unit, normalized_unit = _normalize_metric_value(
        metric_kind=metric_kind,
        raw_text=sentence if metric_kind == "money" else text,
        raw_value=numeric,
        fallback_money_scale=fallback_money_scale,
        unit_context=unit_context,
        magnitude_hint=value_window if metric_kind == "money" else None,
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
    year_keys_in_row = {key.strip() for key in row if _YEAR_KEY_PATTERN.fullmatch(key.strip())}
    year_values = {
        key.strip(): raw_value.strip()
        for key, raw_value in row.items()
        if _YEAR_KEY_PATTERN.fullmatch(key.strip()) and raw_value.strip()
    }
    if year_keys_in_row or year_values:
        if target_year is not None:
            if target_year in year_keys_in_row:
                return year_values.get(target_year, "")
            if year_values:
                return year_values[max(year_values, key=int)]
            return row.get("value", "").strip()
        if year_values:
            return year_values[max(year_values, key=int)]
    return row.get("value", "").strip()


def _find_candidate_in_table_row(
    *,
    metric_name: FundedActuarialMetricName,
    metric_kind: ParserMetricKind,
    aliases: tuple[str, ...],
    row: dict[str, str],
    fallback_money_scale: UnitScale,
    unit_context: str = "",
    target_year: str | None = None,
) -> _CandidateMetric | None:
    label = row.get("label", "").strip().lower()
    if not label:
        return None
    if not any(alias in label for alias in aliases):
        return None
    value_text = _select_table_row_value(row, target_year=target_year)
    if not value_text:
        return None
    numeric = _parse_numeric_token(value_text)
    if numeric is None:
        return None
    as_reported, normalized, as_unit, normalized_unit = _normalize_metric_value(
        metric_kind=metric_kind,
        raw_text=value_text,
        raw_value=numeric,
        fallback_money_scale=fallback_money_scale,
        unit_context=f"{unit_context} {label}".strip(),
        magnitude_hint=value_text,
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
    )


def _resolve_candidates(
    *,
    metric_name: FundedActuarialMetricName,
    candidates: list[_CandidateMetric],
) -> tuple[_CandidateMetric | None, list[ExtractionDiagnostic]]:
    if not candidates:
        return (
            None,
            [
                ExtractionDiagnostic(
                    code="missing_metric",
                    severity="warning",
                    metric_name=metric_name,
                    message=f"required metric '{metric_name}' was not found in text or tables",
                    evidence_refs=(),
                )
            ],
        )

    diagnostics: list[ExtractionDiagnostic] = []
    unique_values = sorted(
        {
            round(candidate.normalized_value or 0.0, 9)
            for candidate in candidates
            if candidate.normalized_value is not None
        }
    )
    if len(unique_values) > 1 and max(unique_values) - min(unique_values) > _VALUE_TOLERANCE:
        diagnostics.append(
            ExtractionDiagnostic(
                code="ambiguous_metric",
                severity="warning",
                metric_name=metric_name,
                message=(
                    f"multiple normalized values found for '{metric_name}': "
                    + ", ".join(str(value) for value in unique_values)
                ),
                evidence_refs=tuple(candidate.evidence_ref for candidate in candidates),
            )
        )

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
    page_money_context = _extract_money_unit_context(raw.text_blocks)
    target_year = extract_plan_period_year(plan_period)

    for metric_name, (metric_kind, aliases) in _METRIC_DEFINITIONS.items():
        for index, block in enumerate(raw.text_blocks):
            provided_ref = (
                raw.text_block_evidence_refs[index]
                if index < len(raw.text_block_evidence_refs)
                else ""
            )
            candidate = _find_candidate_in_text(
                metric_name=metric_name,
                metric_kind=metric_kind,
                aliases=aliases,
                text=block,
                evidence_ref=provided_ref or text_block_evidence_ref(index),
                fallback_money_scale=raw.default_money_unit_scale,
                unit_context=page_money_context,
            )
            if candidate is not None:
                candidates_by_metric[metric_name].append(candidate)
        for row in raw.table_rows:
            candidate = _find_candidate_in_table_row(
                metric_name=metric_name,
                metric_kind=metric_kind,
                aliases=aliases,
                row=row,
                fallback_money_scale=raw.default_money_unit_scale,
                unit_context=page_money_context,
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
        )
        diagnostics.extend(metric_diagnostics)
        if selected is None:
            continue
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
