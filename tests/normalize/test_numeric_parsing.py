"""Tests for shared numeric parsing helpers."""

from __future__ import annotations

from pension_data.normalize.numeric_parsing import (
    detect_currency,
    detect_money_scale,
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
    assert detect_currency("Amounts in euro") == "eur"
    assert detect_currency("Amounts in thousands of euros") == "eur"
    assert detect_currency("£80 million") == "gbp"
    assert detect_currency("GBP 12 mm") == "gbp"
    assert detect_currency("Amounts in pound sterling") == "gbp"
    assert detect_currency("Amounts in thousands of pounds sterling") == "gbp"
    assert detect_currency("Weighs 200 pounds") == "usd"
    assert detect_currency("European pension fund 40 million") == "usd"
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
