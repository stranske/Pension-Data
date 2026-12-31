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
# Unit annotations such as "($000)", "(000s)" and "in 000's".
_THOUSAND_ZEROS_PATTERN = re.compile(
    r"\(\s*(?:(?:c\$|us\$|\$|€|£)\s*)?(?:in\s+)?000(?:'?s)?\s*\)"
    r"|\bin\s+000(?:'?s)?(?![\w]|[,.]\d)",
    re.IGNORECASE,
)
_INLINE_HEADING_SCALE_PATTERN = re.compile(
    r"\bin\s+(?:thousands|millions|billions)\b"
    r"|\b(?:thousands|millions|billions)\s+of\s+(?:(?:us|canadian)\s+)?dollars?\b",
    re.IGNORECASE,
)

_UNIT_SCALE_NOUN_FRAGMENT = r"(?:thousands?|millions?|billions?)"
_UNIT_CURRENCY_FRAGMENT = (
    r"(?:\bcanadian\s+dollars?\b|\bu\.?s\.?\s+dollars?\b|\bdollars?\b|"
    r"\beuros?\b|\bpounds?\s+sterling\b|\bcad\b|\beur\b|\bgbp\b|\busd\b|c\$|us\$|\$|€|£)"
)
_INLINE_OF_CURRENCY_PATTERN = re.compile(
    rf"\s+of\s+(?:{_UNIT_CURRENCY_FRAGMENT})(.*)",
    re.IGNORECASE,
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
    rf"(?:\b{_UNIT_LEADIN_FRAGMENT}\b(?:\s+(?:are|shown))?"
    rf"\s+(?:(?:expressed|reported|stated|presented)\s+)?in\s+"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT})"
    rf"|(?:(?:^\s*|[:–—-]\s+)(?:in\s+)?{_UNIT_SCALE_NOUN_FRAGMENT}\s+of\s+"
    rf"{_UNIT_CURRENCY_FRAGMENT}\s*\.?\s*$)"
    rf"|(?:\(\s*(?:{_UNIT_CURRENCY_FRAGMENT}\s+)?in\s+"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT}\s*\))"
    rf"|(?:\(\s*{_UNIT_SCALE_NOUN_FRAGMENT}\s+of\s+{_UNIT_CURRENCY_FRAGMENT}\s*\))"
    rf"|(?:\(\s*{_UNIT_CURRENCY_FRAGMENT}\s+{_UNIT_SCALE_NOUN_FRAGMENT}\s*\))"
    rf"|(?:\(\s*{_UNIT_SCALE_NOUN_FRAGMENT}\s*\))"
    rf"|(?:^\s*in\s+{_UNIT_SCALE_OR_CURRENCY_FRAGMENT}\s*\.?\s*$)"
    rf"|(?:^\s*(?:reporting\s+currency|functional\s+currency|currency|units?)\s*:\s*"
    rf"{_UNIT_SCALE_OR_CURRENCY_FRAGMENT})",
    re.IGNORECASE,
)
_HEADING_SENTENCE_SPLIT_PATTERN = re.compile(r"(?<!\b[A-Za-z])[.;!?](?:\s|$)")
_HEADING_PLACEHOLDER_NUMBER_PATTERN = re.compile(
    r"(?:(?:c\$|us\$|\$|€|£)\s*000s?\b"
    r"|(?<![\d.,])000s?\b"
    r"|\b(?:note|table|schedule|exhibit|section|item|page)\s+\d+\b"
    r"|\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|"
    r"dec(?:ember)?)\.?\s+\d{1,2}(?:,?\s+\d{4})?\b"
    r"|\b\d{1,2}\s+(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|"
    r"jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|"
    r"nov(?:ember)?|dec(?:ember)?)\s+\d{4}\b"
    r"|\b\d{1,2}/\d{1,2}/\d{2,4}\b"
    r"|\b\d{4}-\d{2}-\d{2}\b)",
    re.IGNORECASE,
)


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


def find_numeric_token(
    text: str, *, skip_year_like: bool = True, skip_money_unit_annotations: bool = False
) -> tuple[float, int] | None:
    """Return the first numeric value and its end offset in the original text."""
    search_text = text
    if skip_money_unit_annotations:
        search_text = _THOUSAND_ZEROS_PATTERN.sub(lambda match: " " * len(match[0]), text)
    for match in NUMBER_PATTERN.finditer(search_text):
        token = match.group(0)
        if skip_year_like and is_year_like_token(token):
            continue
        value = _token_to_float(token)
        if value is not None:
            return value, match.end()
    return None


def parse_numeric_token(text: str, *, skip_year_like: bool = True) -> float | None:
    """Parse the first numeric token, optionally skipping standalone year-like tokens."""
    match = find_numeric_token(text, skip_year_like=skip_year_like)
    return match[0] if match is not None else None


def parse_money_numeric_token(text: str) -> float | None:
    """Parse an amount while skipping zeros used to declare the unit scale."""
    match = find_numeric_token(text, skip_money_unit_annotations=True)
    return match[0] if match is not None else None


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


def _has_parseable_metric_number(text: str) -> bool:
    """Return true when ``text`` carries a numeric figure rather than heading placeholders."""
    stripped = _HEADING_PLACEHOLDER_NUMBER_PATTERN.sub("", text)
    return parse_numeric_token(stripped, skip_year_like=True) is not None


def _first_metric_char_index(text: str) -> int | None:
    """Return the index of the first metric figure, ignoring heading placeholders."""
    masked = _HEADING_PLACEHOLDER_NUMBER_PATTERN.sub(
        lambda match: " " * (match.end() - match.start()),
        text,
    )
    for metric_match in NUMBER_PATTERN.finditer(masked):
        token = metric_match.group(0)
        if is_year_like_token(token):
            continue
        if _token_to_float(token) is None:
            continue
        return metric_match.start()
    return None


_HEADING_SCALE_LEADIN_PATTERN = re.compile(rf"\b{_UNIT_LEADIN_FRAGMENT}\b", re.IGNORECASE)
_HEADING_SCALE_NARRATIVE_PROSE_PATTERN = re.compile(
    r"(?:^|\b)(?:note\s*:(?!\s*(?:all\s+)?dollars?\s*$)"
    r"|the\s+(?:plan|system|fund)\s+(?:manages?|managed|invests?|invested|pays?|paid|holds?|held)\b)",
    re.IGNORECASE,
)
_HEADING_REPORTING_UNIT_NOTE_PATTERN = re.compile(
    rf"note\s*:\s*amounts\s+are\s+expressed\s+in\s+{_UNIT_SCALE_NOUN_FRAGMENT}\s*\.?",
    re.IGNORECASE,
)
_HEADING_DATE_FRAGMENT = (
    r"(?:(?:as\s+of|(?:for\s+the\s+)?(?:fiscal\s+)?years?\s+end(?:ed|ing))\s+)?"
    r"(?:(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d{1,2},?\s+\d{4}"
    r"|\d{1,2}\s+[a-z]+\s+\d{4}|\d{4}-\d{2}-\d{2})"
)
_HEADING_QUALIFIER_FRAGMENT = (
    rf"(?:(?:un)?audited|(?:as\s+)?restated|continued|{_HEADING_DATE_FRAGMENT})"
)
_HEADING_EXCEPTION_FRAGMENT = (
    r"except\s+(?:for\s+)?(?:per[\s-]+(?:share|unit|member|capita)"
    r"(?:\s+(?:data|amounts?|figures?|values?))?"
    r"|percent(?:ages?)?|ratios?|as\s+(?:otherwise\s+)?(?:noted|indicated))"
)
# Closed vocabulary, so prose after the scale ("in thousands, according to ...") never qualifies.
_HEADING_TITLE_QUALIFIERS_PATTERN = re.compile(
    rf"(?:\s*(?:\(\s*{_HEADING_QUALIFIER_FRAGMENT}\s*\)"
    rf"|(?:[,;–—-]\s*)?{_HEADING_QUALIFIER_FRAGMENT}))*"
    rf"(?:\s*[(,;–—-]?\s*{_HEADING_EXCEPTION_FRAGMENT})?\s*\)?\s*\.?",
    re.IGNORECASE,
)
_HEADING_COMMA_SCALE_TITLE_PREFIX_PATTERN = re.compile(
    r"(?:^(?:schedule|statement)\b|^\(|^note:\s*(?:all\s+)?dollars?\b)",
    re.IGNORECASE,
)
_HEADING_COMMA_SCALE_TITLE_SUFFIX_PATTERN = re.compile(
    r"\b(?:summary|schedule|statement)\s*,?\s*$",
    re.IGNORECASE,
)


def _heading_comma_scale_title_prefix(prefix: str) -> bool:
    """True when ``prefix`` looks like a table title before comma-led ``in <scale> (...)``."""
    trimmed = prefix.strip()
    if _HEADING_COMMA_SCALE_TITLE_PREFIX_PATTERN.match(trimmed) is not None:
        return True
    return _HEADING_COMMA_SCALE_TITLE_SUFFIX_PATTERN.search(trimmed) is not None


def _heading_scale_narrative_prose(text: str) -> bool:
    """Return true when ``text`` is narrative prose, not a table or page heading."""
    if _HEADING_REPORTING_UNIT_NOTE_PATTERN.fullmatch(text.strip()):
        return False
    return _HEADING_SCALE_NARRATIVE_PROSE_PATTERN.search(text) is not None


def _heading_scale_leadin_prose(text: str) -> bool:
    """Return true when ``text`` uses narrative lead-ins rather than row/table unit annotations."""
    return _HEADING_SCALE_LEADIN_PATTERN.search(text) is not None


def _inline_scale_of_currency_tail_ok(cleaned: str, match_start: int, tail: str) -> bool:
    """True when text after ``of <currency>`` is empty or a title qualifier, not more prose."""
    trimmed = tail.strip()
    if _HEADING_TITLE_QUALIFIERS_PATTERN.fullmatch(trimmed):
        return True
    qualifier = re.fullmatch(r"\(\s*(?:as\s+of\s+)?([^)]+)\)", trimmed, re.IGNORECASE)
    return bool(
        qualifier
        and not re.search(r"\bof\b", qualifier.group(1), re.IGNORECASE)
        and re.search(r",\s*$", cleaned[:match_start])
    )


def explicit_money_scale(text: str) -> UnitScale | None:
    """Return the magnitude tier the text states itself, or None when it states none.

    The returned scale is USD-denominated; callers apply the detected currency with
    `replace_unit_scale_currency`.
    """
    lowered = text.lower()
    if "billion" in lowered or _BILLION_ABBREVIATION_PATTERN.search(lowered):
        return "billion_usd"
    if "million" in lowered or _MILLION_ABBREVIATION_PATTERN.search(lowered):
        return "million_usd"
    if (
        "thousand" in lowered
        or _THOUSAND_ABBREVIATION_PATTERN.search(lowered)
        or _THOUSAND_ZEROS_PATTERN.search(lowered)
    ):
        return "thousand_usd"
    return None


def detect_heading_money_scale(text: str) -> UnitScale | None:
    """Return the magnitude tier a table/page heading declares, or None when it declares none.

    Stricter than `explicit_money_scale`: a value such as "AAL $410.5 million" carries its
    own unit but is not a declaration, so only scoping phrases ("in thousands",
    "($ in millions)", "(000s)", "($000)", "thousands of dollars") count. Like
    `explicit_money_scale`, the result is USD-denominated; currency is detected separately.
    """
    for segment in _HEADING_SENTENCE_SPLIT_PATTERN.split(text):
        cleaned = segment.strip()
        if not cleaned:
            continue
        has_metric = _has_parseable_metric_number(cleaned)
        metric_start = _first_metric_char_index(cleaned) if has_metric else None
        for match in _MONEY_UNIT_HEADING_PATTERN.finditer(cleaned):
            if (
                has_metric
                and _heading_scale_leadin_prose(match.group(0))
                and explicit_money_scale(match.group(0)) is None
            ):
                # "Amounts in thousands" is a row/table declaration even though it uses a lead-in
                # word; only skip when the matched fragment carries no explicit magnitude tier.
                continue
            if (scale := explicit_money_scale(match.group(0))) is not None:
                return scale
        if not has_metric:
            for match in _INLINE_HEADING_SCALE_PATTERN.finditer(cleaned):
                fragment = match.group(0)
                if not is_money_unit_heading(cleaned):
                    fragment_lower = fragment.lower()
                    prefix = cleaned[: match.start()]
                    if _heading_scale_narrative_prose(prefix):
                        continue
                    if re.match(r"in\s", fragment_lower):
                        after = cleaned[match.end() :]
                        if re.match(r"\s+of\b", after, re.IGNORECASE):
                            of_currency = _INLINE_OF_CURRENCY_PATTERN.match(after)
                            if of_currency is None or not _inline_scale_of_currency_tail_ok(
                                cleaned, match.start(), of_currency.group(1)
                            ):
                                # "in millions of shares" or "in billions of dollars of equities".
                                continue
                        else:
                            after_stripped = after.strip()
                            unlisted_parenthetical = re.fullmatch(r"\(([^)]+)\)\.?", after_stripped)
                            if not _HEADING_TITLE_QUALIFIERS_PATTERN.fullmatch(
                                after_stripped
                            ) and not (
                                unlisted_parenthetical is not None
                                and re.search(r",\s*$", prefix)
                                and _heading_comma_scale_title_prefix(prefix)
                                and not re.search(
                                    r"\bof\b",
                                    unlisted_parenthetical.group(1),
                                    re.IGNORECASE,
                                )
                            ):
                                # "in thousands across the state" vs ", in thousands (unaudited)".
                                continue
                    elif re.search(
                        rf"of\s+(?:{_UNIT_CURRENCY_FRAGMENT})\b", fragment_lower
                    ) and re.search(r",\s*$", prefix):
                        if not _inline_scale_of_currency_tail_ok(
                            cleaned, match.start(), cleaned[match.end() :]
                        ):
                            # ", billions of dollars were invested ..." vs title qualifiers.
                            continue
                    else:
                        # Bare "billions of dollars" in prose vs ", thousands of dollars" titles.
                        continue
                if (scale := explicit_money_scale(fragment)) is not None:
                    return scale
        else:
            for match in _INLINE_HEADING_SCALE_PATTERN.finditer(cleaned):
                if metric_start is not None and match.start() >= metric_start:
                    continue
                if _heading_scale_leadin_prose(cleaned[: match.start()]):
                    continue
                if (scale := explicit_money_scale(match.group(0))) is not None:
                    return scale
        if _THOUSAND_ZEROS_PATTERN.search(cleaned):
            return "thousand_usd"
    return None


def is_money_unit_heading(text: str) -> bool:
    """Return true when ``text`` declares a reporting currency or money scale heading."""
    if _has_parseable_metric_number(text):
        return False
    return bool(_MONEY_UNIT_HEADING_PATTERN.search(text) or _THOUSAND_ZEROS_PATTERN.search(text))


def extract_money_unit_context(text_blocks: Sequence[str]) -> str:
    """Collect reporting-unit heading clauses from page text blocks."""
    heading_fragments: list[str] = []
    for block in text_blocks:
        for segment in _HEADING_SENTENCE_SPLIT_PATTERN.split(block):
            cleaned = segment.strip()
            if not cleaned:
                continue
            if is_money_unit_heading(cleaned):
                heading_fragments.append(cleaned)
                continue
            if _has_parseable_metric_number(cleaned):
                match = _MONEY_UNIT_HEADING_PATTERN.match(cleaned) or _THOUSAND_ZEROS_PATTERN.match(
                    cleaned.lstrip()
                )
                metric_start = _first_metric_char_index(cleaned)
                if match is not None and (metric_start is None or match.end() <= metric_start):
                    heading_fragments.append(match.group(0).strip())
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


def detect_currency(
    text: str, *, fallback: CurrencyCode = "usd", hint: str | None = None
) -> CurrencyCode:
    """Prefer currency cues in the local hint, then infer from the wider context."""
    if hint is not None:
        explicit_in_hint = _detect_explicit_currency(hint)
        if explicit_in_hint is not None:
            return explicit_in_hint
        if _BARE_DOLLAR_PATTERN.search(hint.lower()):
            # CAD context can disambiguate a bare dollar sign.
            if _CAD_TOKEN_PATTERN.search(text.lower()):
                return "cad"
            return "usd"
    explicit = _detect_explicit_currency(text)
    if explicit is not None:
        return explicit
    if _BARE_DOLLAR_PATTERN.search(text.lower()):
        return "usd"
    return fallback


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
    currency = detect_currency(
        text,
        fallback=currency_from_unit_scale(fallback),
        hint=effective_currency_hint,
    )
    tier = explicit_money_scale(magnitude_hint) if magnitude_hint is not None else None
    return replace_unit_scale_currency(
        tier or explicit_money_scale(text) or fallback, currency=currency
    )
