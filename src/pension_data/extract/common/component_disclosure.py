"""Shared rules for what counts as disclosed when reporting component coverage.

Extractors emit placeholder rows when they find nothing, so a row's existence does
not show that the document disclosed anything. Both component-coverage builders use
these rules, so they agree on which rows count and on when a zero count may be
reported as a non-disclosure.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields, is_dataclass
from typing import Literal

from pension_data.extract.governance.consultants import is_disclosed_name

ComponentDatasetStatus = Literal["present", "partial", "not_disclosed", "not_extracted"]

NOT_DISCLOSED_NOTE = "explicit non-disclosure marker found in document"
NOT_EXTRACTED_NOTE = "no rows extracted for component; document disclosure is unknown"

# The extractors' fallback for an absent field. Text quoted from a document
# ("Not disclosed", "N/A") keeps its original spelling and so differs from it.
_FIELD_FALLBACK = "not_disclosed"

# "N/A" and "none" are left out: for a money or rate cell they can mean "does not
# apply" or zero, which is not the plan withholding a figure.
_NON_DISCLOSURE_PATTERN = re.compile(r"\b(?:not[\s_]+disclosed|undisclosed)\b", re.IGNORECASE)
# Key set in a cash-flow or risk row's `source_metadata` when the document withholds the figure.
NON_DISCLOSURE_KEY = "explicit_not_disclosed"

_FLOW_VALUE_FIELDS = (
    "beginning_aum_usd",
    "ending_aum_usd",
    "employer_contributions_usd",
    "employee_contributions_usd",
    "benefit_payments_usd",
    "refunds_usd",
    "net_external_cash_flow_usd",
)
_RISK_VALUE_FIELDS = ("value_usd", "value_ratio")
# Text that carries each consultant component's own content. A consultant's name
# alone does not disclose a recommendation or an attributed outcome.
_TEXT_FIELDS_BY_COMPONENT: dict[str, tuple[str, ...]] = {
    "consultant_entity": ("consultant_name",),
    "plan_consultant_engagement": ("consultant_name",),
    "consultant_recommendation": ("topic", "recommendation_text"),
    "consultant_attribution_observation": ("recommendation_topic", "observed_outcome"),
}


@dataclass(frozen=True, slots=True)
class ComponentDisclosure:
    """Disclosed-row count and supporting evidence for one schema component."""

    row_count: int
    marker_found: bool
    evidence_refs: tuple[str, ...]


def has_non_disclosure_marker(text: str) -> bool:
    """Whether document text states that a figure is not disclosed."""
    return _NON_DISCLOSURE_PATTERN.search(text) is not None


def is_withheld_value(text: str) -> bool:
    """Whether a value cell opens with the marker, so a later number is not the figure.

    "Not disclosed (see Note 7)" has no figure; "$18 million (timing not disclosed)" does.
    """
    return _NON_DISCLOSURE_PATTERN.match(text.lstrip(" \t([*\"'")) is not None


def _as_mapping(row: object) -> Mapping[str, object]:
    """View a domain dataclass or its serialized dictionary as one mapping shape."""
    if isinstance(row, Mapping):
        return row
    if is_dataclass(row) and not isinstance(row, type):
        return {item.name: getattr(row, item.name) for item in fields(row)}
    raise TypeError(f"unsupported component row type: {type(row).__name__}")


def _row_refs(row: Mapping[str, object]) -> tuple[str, ...]:
    values = row.get("evidence_refs")
    if not isinstance(values, (list, tuple)):
        return ()
    return tuple(value.strip() for value in values if isinstance(value, str) and value.strip())


def _texts(component: str, row: Mapping[str, object]) -> list[str]:
    values = (row.get(name) for name in _TEXT_FIELDS_BY_COMPONENT[component])
    return [value for value in values if isinstance(value, str) and value.strip()]


def _is_disclosed(component: str, row: Mapping[str, object]) -> bool:
    if component == "plan_financial_flow":
        return any(row.get(name) is not None for name in _FLOW_VALUE_FIELDS)
    if component == "risk_exposure_observation":
        return row.get("observation_kind") != "not_disclosed" and any(
            row.get(name) is not None for name in _RISK_VALUE_FIELDS
        )
    return any(is_disclosed_name(value) for value in _texts(component, row))


def _is_document_marker(component: str, row: Mapping[str, object]) -> bool:
    """Whether the document itself withheld a value-free row's content.

    Evidence refs do not show that: a cited engagement with no consultant name is an
    extraction gap, not a statement that the plan withheld the name.
    """
    if component in ("plan_financial_flow", "risk_exposure_observation"):
        metadata = row.get("source_metadata")
        return isinstance(metadata, Mapping) and metadata.get(NON_DISCLOSURE_KEY) == "true"
    return component in _TEXT_FIELDS_BY_COMPONENT and any(
        value.strip() != _FIELD_FALLBACK and not is_disclosed_name(value)
        for value in _texts(component, row)
    )


def summarize_component_rows(component: str, rows: Sequence[object]) -> ComponentDisclosure:
    """Count a component's disclosed rows and detect document non-disclosure markers."""
    mappings = [_as_mapping(row) for row in rows]
    disclosed = [row for row in mappings if _is_disclosed(component, row)]
    return ComponentDisclosure(
        row_count=len(disclosed),
        marker_found=any(
            _is_document_marker(component, row)
            for row in mappings
            if not _is_disclosed(component, row)
        ),
        evidence_refs=tuple(sorted({ref for row in disclosed for ref in _row_refs(row)})),
    )


def union_evidence_refs(
    refs: Sequence[str], disclosures: Iterable[ComponentDisclosure]
) -> tuple[str, ...]:
    """Unique references across persisted rows and the disclosed domain rows."""
    return tuple(sorted({*refs, *(ref for item in disclosures for ref in item.evidence_refs)}))


def is_disclosed_relationship(row: Mapping[str, object]) -> bool:
    """A position counts unless it is undisclosed; known-not-invested is an explicit zero."""
    return row.get("relationship_completeness") != "not_disclosed" or bool(
        row.get("known_not_invested")
    )


def count_investment_exposures(
    core_metrics: Sequence[Mapping[str, object]], *, disclosed_positions: int
) -> int:
    """Exposure is disclosed by allocation metrics and by manager positions alike."""
    return disclosed_positions + sum(
        row.get("metric_family") == "allocation" for row in core_metrics
    )


def has_fee_non_disclosure(warning_rows: Sequence[Mapping[str, object]]) -> bool:
    """Undisclosed fee lines persist only as warnings, so the marker is read from there."""
    return any(
        row.get("warning_domain") == "investment_fee" and row.get("code") == "non_disclosure"
        for row in warning_rows
    )


def unreported_status(*, marker_found: bool) -> tuple[ComponentDatasetStatus, str]:
    """Status and note for a component that has no disclosed rows."""
    if marker_found:
        return "not_disclosed", NOT_DISCLOSED_NOTE
    return "not_extracted", NOT_EXTRACTED_NOTE
