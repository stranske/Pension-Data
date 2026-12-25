"""Shared deterministic numeric-token parsing helpers."""

from __future__ import annotations

import re
from collections.abc import Sequence

from pension_data.normalize.financial_units import (
    CurrencyCode,
    UnitScale,
    currency_from_unit_scale,
    replace_unit_scale_currency,
)

# Capture numbers using EITHER separator so European ("1.234,56") and US ("1,234.56")
# groupings both match; locale disambiguation happens in _token_to_float.
NUMBER_PATTERN = re.compile(r"[-+]?\d[\d.,]*\d|[-+]?\d")
_BILLION_ABBREVIATION_PATTERN = re.compile(r"(?<![a-z])bn\b")
_MILLION_ABBREVIATION_PATTERN = re.compile(r"(?<![a-z])mm\b")
_THOUSAND_ABBREVIATION_PATTERN = re.compile(r"(?<![a-z])k\b")
_CAD_TOKEN_PATTERN = re.compile(r"\bcad\b|c\$|canadian\s+dollars?")
_EUR_TOKEN_PATTERN = re.compile(r"\beur\b|\beuros?\b|€")
_GBP_TOKEN_PATTERN = re.compile(r"\bgbp\b|\bpounds?\s+sterling\b|£")
_USD_TOKEN_PATTERN = re.compile(r"\busd\b|us\$|u\.?s\.?\s+dollars?")
_BARE_DOLLAR_PATTERN = re.compile(r"(?<![a-z])\$")

_UNIT_SCALE_NOUN_FRAGMENT = r"(?:thousands?|millions?|billions?)"
_UNIT_CURRENCY_FRAGMENT = (
    r"(?:\bcanadian\s+dollars?\b|\bu\.?s\.?\s+dollars?\b|\bdollars?\b|"
    r"\beuros?\b|\bpounds?\s+sterling\b|\bcad\b|\beur\b|\bgbp\b|\busd\b|c\$|us\$|\$|€|£)"
)
_UNIT_SCALE_OR_CURRENCY_FRAGMENT = (
    rf"(?:{_UNIT_CURRENCY_FRAGMENT}\s+{_UNIT_SCALE_NOUN_FRAGMENT}\b"
    rf"|(?:{_UNIT_SCALE_NOUN_FRAGMENT}(?:\s+of)?\s+)?{_UNIT_CURRENCY_FRAGMENT}"
    rf"|{_UNIT_SCALE_NOUN_FRAGMENT}\b)"
)
_UNIT_LEADIN_FRAGMENT = (
    r"(?:amounts?|values?|figures?|balances?|expressed|reported|stated|presented)"
)
_MONEY_UNIT_HEADING_PATTERN = re.compile(
    rf"(?:^\s*\b{_UNIT_LEADIN_FRAGMENT}\b(?:\s+(?:are|shown))?"
    rf"\s+(?:(?:expressed|reported|stated|presented)\s+)?in\s+"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT})"
    rf"|(?:^\s*(?:in\s+)?{_UNIT_SCALE_NOUN_FRAGMENT}\s+of\s+{_UNIT_CURRENCY_FRAGMENT}\s*\.?\s*$)"
    rf"|(?:\(\s*(?:{_UNIT_CURRENCY_FRAGMENT}\s+)?in\s+"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT}\s*\))"
    rf"|(?:\(\s*{_UNIT_SCALE_NOUN_FRAGMENT}\s+of\s+{_UNIT_CURRENCY_FRAGMENT}\s*\))"
    rf"|(?:\(\s*{_UNIT_CURRENCY_FRAGMENT}\s+{_UNIT_SCALE_NOUN_FRAGMENT}\s*\))"
    rf"|(?:\(\s*(?:c\$|us\$|\$|€|£)\s*000s?\s*\))"
    rf"|(?:^\s*in\s+{_UNIT_SCALE_OR_CURRENCY_FRAGMENT}\s*\.?\s*$)"
    rf"|(?:^\s*(?:reporting\s+currency|functional\s+currency|currency|units?)\s*:\s*"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT})",
    re.IGNORECASE,
)
_HEADING_SENTENCE_SPLIT_PATTERN = re.compile(r"(?<!\b[A-Za-z])[.;!?](?:\s|$)")


def is_year_like_token(token: str) -> bool:
    """Return true for plain four-digit year tokens that should not be metric values."""
    cleaned = token.replace(",", "").replace(".", "")
    return cleaned.isdigit() and len(cleaned) == 4 and cleaned.startswith(("19", "20"))


def _token_to_float(token: str) -> float | None:
    """Parse one numeric token, inferring US vs European separator convention.

    - both `.` and `,`: the RIGHTMOST is the decimal separator, the other is grouping.
    - only `,`: decimal when a single group with 1-2 trailing digits ("81,2"), else grouping.
    - only `.`: decimal, EXCEPT a single "...NNN" group of three trailing ZEROS is grouping
      ("325.000" -> 325000) so European thousands don't collapse to a fraction; a genuine
      three-decimal value ("7.125") stays a decimal.
    """
    sign = -1.0 if token.strip().startswith("-") else 1.0
    body = token.strip().lstrip("+-")
    has_dot = "." in body
    has_comma = "," in body
    try:
        if has_dot and has_comma:
            if body.rfind(".") > body.rfind(","):
                cleaned = body.replace(",", "")
            else:
                cleaned = body.replace(".", "").replace(",", ".")
        elif has_comma:
            parts = body.split(",")
            if len(parts) == 2 and 1 <= len(parts[1]) <= 2:
                cleaned = body.replace(",", ".")
            else:
                cleaned = body.replace(",", "")
        elif has_dot:
            parts = body.split(".")
            if len(parts) > 2:
                cleaned = body.replace(".", "")  # multiple dots = European grouping
            elif len(parts) == 2 and parts[1] == "000":
                cleaned = body.replace(".", "")  # "325.000" thousands, not a fraction
            else:
                cleaned = body  # single dot with a real fraction ("78.4", "7.125")
        else:
            cleaned = body
        return sign * float(cleaned)
    except ValueError:
        return None


def parse_numeric_token(text: str, *, skip_year_like: bool = True) -> float | None:
    """Parse the first numeric token, optionally skipping standalone year-like tokens."""
    for match in NUMBER_PATTERN.finditer(text):
        token = match.group(0)
        if skip_year_like and is_year_like_token(token):
            continue
        value = _token_to_float(token)
        if value is not None:
            return value
    return None


_SENTENCE_BOUNDARY_PATTERN = re.compile(r"[.;!?](?:\s|$)")


def truncate_at_sentence_boundary(text: str) -> str:
    """Cut text at the first sentence terminator (`. `/`; `/newline/end).

    Keeps an alias-anchored value search from crossing into the next sentence — e.g.
    "Funded ratio not disclosed. AAL was $410.5 million." must not let the AAL figure
    become the funded ratio. A period inside a number ("78.4") is not a boundary
    because it is not followed by whitespace.
    """
    match = _SENTENCE_BOUNDARY_PATTERN.search(text)
    return text[: match.start()] if match else text


def is_money_unit_heading(text: str) -> bool:
    """Return true when ``text`` declares a reporting currency or money scale heading."""
    return _MONEY_UNIT_HEADING_PATTERN.search(text) is not None


def extract_money_unit_context(text_blocks: Sequence[str]) -> str:
    """Collect reporting-unit heading clauses from page text blocks."""
    heading_fragments: list[str] = []
    for block in text_blocks:
        for segment in _HEADING_SENTENCE_SPLIT_PATTERN.split(block):
            cleaned = segment.strip()
            if cleaned and is_money_unit_heading(cleaned):
                heading_fragments.append(cleaned)
    return " ".join(heading_fragments)


def _detect_explicit_currency(text: str) -> CurrencyCode | None:
    """Return an unambiguous currency code if present in ``text``, else None."""
    lowered = text.lower()
    if _CAD_TOKEN_PATTERN.search(lowered):
        return "cad"
    if _EUR_TOKEN_PATTERN.search(lowered):
        return "eur"
    if _GBP_TOKEN_PATTERN.search(lowered):
        return "gbp"
    if _USD_TOKEN_PATTERN.search(lowered):
        return "usd"
    return None


def detect_currency(text: str, *, fallback: CurrencyCode = "usd") -> CurrencyCode:
    """Infer ISO-4217 currency from explicit tokens in row or heading context."""
    explicit = _detect_explicit_currency(text)
    if explicit is not None:
        return explicit
    if _BARE_DOLLAR_PATTERN.search(text.lower()):
        return "usd"
    return fallback


def _detect_currency_with_hint(
    text: str,
    *,
    fallback: CurrencyCode,
    hint: str | None,
) -> CurrencyCode:
    """Prefer local cell/row currency cues in ``hint`` over wider page context."""
    if hint is not None:
        explicit_in_hint = _detect_explicit_currency(hint)
        if explicit_in_hint is not None:
            return explicit_in_hint
        if _BARE_DOLLAR_PATTERN.search(hint.lower()):
            # A bare "$" on the value itself denotes a dollar currency (USD or CAD),
            # never EUR or GBP. Only CAD context may disambiguate bare "$".
            if _CAD_TOKEN_PATTERN.search(text.lower()):
                return "cad"
            return "usd"
    return detect_currency(text, fallback=fallback)


def _money_scale_tier_source(text: str, magnitude_hint: str | None) -> str:
    """Prefer per-cell scale keywords; otherwise use page/heading context in ``text``."""
    if magnitude_hint is None:
        return text
    lowered_hint = magnitude_hint.lower()
    if (
        "billion" in lowered_hint
        or "million" in lowered_hint
        or "thousand" in lowered_hint
        or _BILLION_ABBREVIATION_PATTERN.search(lowered_hint)
        or _MILLION_ABBREVIATION_PATTERN.search(lowered_hint)
        or _THOUSAND_ABBREVIATION_PATTERN.search(lowered_hint)
    ):
        return magnitude_hint
    return text


def detect_money_scale(
    text: str,
    *,
    fallback: UnitScale,
    magnitude_hint: str | None = None,
    currency_hint: str | None = None,
) -> UnitScale:
    """Infer the money unit scale (magnitude tier and currency) from nearby text.

    ``text`` may include page or table headings for currency and scale fallback.
    Pass ``magnitude_hint`` (and optionally ``currency_hint``) so per-row cell
    values take precedence over wider page context when they carry explicit
    currency or magnitude cues.
    """
    effective_currency_hint = currency_hint if currency_hint is not None else magnitude_hint
    currency = _detect_currency_with_hint(
        text,
        fallback=currency_from_unit_scale(fallback),
        hint=effective_currency_hint,
    )
    lowered = _money_scale_tier_source(text, magnitude_hint).lower()
    if "billion" in lowered or _BILLION_ABBREVIATION_PATTERN.search(lowered):
        return replace_unit_scale_currency("billion_usd", currency=currency)
    if "million" in lowered or _MILLION_ABBREVIATION_PATTERN.search(lowered):
        return replace_unit_scale_currency("million_usd", currency=currency)
    if "thousand" in lowered or _THOUSAND_ABBREVIATION_PATTERN.search(lowered):
        return replace_unit_scale_currency("thousand_usd", currency=currency)
    return replace_unit_scale_currency(fallback, currency=currency)
