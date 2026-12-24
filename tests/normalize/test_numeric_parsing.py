"""Tests for shared numeric parsing helpers."""

from __future__ import annotations

import pytest

from pension_data.normalize.numeric_parsing import (
    detect_currency,
    detect_heading_money_scale,
    detect_money_scale,
    explicit_money_scale,
    parse_numeric_token,
)


def test_parse_numeric_token_skips_year_like_tokens_by_default() -> None:
    assert parse_numeric_token("FY 2024 funded ratio 77.5%") == 77.5


def test_parse_numeric_token_can_parse_year_like_tokens_when_requested() -> None:
    assert parse_numeric_token("FY 2024 funded ratio 77.5%", skip_year_like=False) == 2024.0


def test_parse_numeric_token_handles_commas() -> None:
    assert parse_numeric_token("assets 1,234.56 million") == 1234.56


def test_detect_money_scale_preserves_existing_keywords() -> None:
    assert detect_money_scale("assets in billions", fallback="million_usd") == "billion_usd"
    assert detect_money_scale("assets in bn", fallback="million_usd") == "billion_usd"
    assert detect_money_scale("assets in mm", fallback="thousand_usd") == "million_usd"
    assert detect_money_scale("assets in k", fallback="million_usd") == "thousand_usd"
    assert detect_money_scale("assets", fallback="million_usd") == "million_usd"


def test_detect_currency_recognizes_explicit_tokens() -> None:
    assert detect_currency("C$900,000") == "cad"
    assert detect_currency("CAD 500 million") == "cad"
    assert detect_currency("Amounts in Canadian dollars") == "cad"
    assert detect_currency("€250 million") == "eur"
    assert detect_currency("EUR 1.2 billion") == "eur"
    assert detect_currency("£80 million") == "gbp"
    assert detect_currency("GBP 12 mm") == "gbp"
    assert detect_currency("US$ 40 million") == "usd"
    assert detect_currency("USD 25k") == "usd"
    assert detect_currency("$40 million") == "usd"
    assert detect_currency("assets 40 million", fallback="cad") == "cad"


def test_detect_money_scale_applies_detected_currency() -> None:
    assert (
        detect_money_scale(
            "Amounts in thousands of Canadian dollars C$900,000",
            fallback="million_usd",
        )
        == "thousand_cad"
    )
    assert detect_money_scale("AAL €250 million", fallback="usd") == "million_eur"
    assert detect_money_scale("assets in bn GBP", fallback="million_usd") == "billion_gbp"


def test_detect_money_scale_handles_adjacent_abbreviations() -> None:
    assert detect_money_scale("$1bn", fallback="million_usd") == "billion_usd"
    assert detect_money_scale("$5mm", fallback="thousand_usd") == "million_usd"
    assert detect_money_scale("$7k", fallback="million_usd") == "thousand_usd"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("(in thousands)", "thousand_usd"),
        ("in thousands", "thousand_usd"),
        ("($ in thousands)", "thousand_usd"),
        ("(000s)", "thousand_usd"),
        ("($000)", "thousand_usd"),
        ("($ in 000s)", "thousand_usd"),
        ("in millions", "million_usd"),
        ("(in billions)", "billion_usd"),
    ],
)
def test_detect_money_scale_recognizes_table_header_unit_phrases(text: str, expected: str) -> None:
    assert detect_money_scale(text, fallback="usd") == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Schedule of Funding Progress (in thousands)", "thousand_usd"),
        ("Dollar amounts in thousands", "thousand_usd"),
        ("($ in thousands)", "thousand_usd"),
        ("Amounts in millions", "million_usd"),
        ("(in billions)", "billion_usd"),
        ("($ millions)", "million_usd"),
        ("Thousands of dollars", "thousand_usd"),
        ("(000s)", "thousand_usd"),
        ("($000)", "thousand_usd"),
        ("($ in 000s)", "thousand_usd"),
        ("Amounts in 000's.", "thousand_usd"),
    ],
)
def test_detect_heading_money_scale_recognizes_scope_declarations(text: str, expected: str) -> None:
    assert detect_heading_money_scale(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "AAL $410.5 million",  # a value's own unit is not a heading declaration
        "AVA was $1.2 billion",
        "Schedule of Funding Progress",
        "Contributions of $1,000",
        "in 000,123",
    ],
)
def test_detect_heading_money_scale_ignores_values_and_plain_text(text: str) -> None:
    assert detect_heading_money_scale(text) is None


def test_explicit_money_scale_returns_none_without_a_unit() -> None:
    assert explicit_money_scale("$612,345") is None
    assert explicit_money_scale("$1,000") is None
    assert explicit_money_scale("$612.3 million") == "million_usd"


def test_detect_money_scale_falls_back_to_page_context_when_cell_has_no_tier() -> None:
    heading = "Amounts in thousands of Canadian dollars"
    cell = "C$900,000"
    assert (
        detect_money_scale(
            f"{heading} Actuarial Accrued Liability {cell}",
            fallback="usd",
            magnitude_hint=cell,
        )
        == "thousand_cad"
    )


def test_detect_money_scale_uses_heading_currency_when_cell_omits_symbol() -> None:
    heading = "Amounts in thousands of Canadian dollars"
    cell = "900,000"
    assert (
        detect_money_scale(
            f"{heading} Actuarial Accrued Liability {cell}",
            fallback="usd",
            magnitude_hint=cell,
        )
        == "thousand_cad"
    )


def test_detect_money_scale_uses_magnitude_hint_over_page_context() -> None:
    page = "AAL $600 million AVA $0.5 billion"
    assert (
        detect_money_scale(
            page,
            fallback="million_usd",
            magnitude_hint="$600 million",
        )
        == "million_usd"
    )
    assert (
        detect_money_scale(
            page,
            fallback="million_usd",
            magnitude_hint="$0.5 billion",
        )
        == "billion_usd"
    )
