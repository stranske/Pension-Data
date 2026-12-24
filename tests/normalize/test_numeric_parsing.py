"""Tests for shared numeric parsing helpers."""

from __future__ import annotations

import pytest

from pension_data.normalize.numeric_parsing import (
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
