"""Tests for shared numeric parsing helpers."""

from __future__ import annotations

import pytest

from pension_data.normalize.financial_units import normalize_money_to_usd
from pension_data.normalize.numeric_parsing import (
    _has_parseable_metric_number,
    detect_currency,
    detect_heading_money_scale,
    detect_money_scale,
    explicit_money_scale,
    extract_money_unit_context,
    is_money_unit_heading,
    parse_money_numeric_token,
    parse_numeric_token,
)
from pension_data.parser.pdf_pipeline import _page_line_money_scales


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
        ("Schedule of Funding Progress, in thousands", "thousand_usd"),
        ("Financial information in millions", "million_usd"),
        ("Dollar amounts in thousands", "thousand_usd"),
        ("($ in thousands)", "thousand_usd"),
        ("Amounts in millions", "million_usd"),
        ("(in billions)", "billion_usd"),
        ("($ millions)", "million_usd"),
        ("Thousands of dollars", "thousand_usd"),
        ("Funding progress - Thousands of Canadian dollars", "thousand_usd"),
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


def test_detect_heading_money_scale_skips_leading_year() -> None:
    assert detect_heading_money_scale("2024 AAL in millions $410") == "million_usd"


def test_detect_heading_money_scale_c_prefix_thousands_before_metric() -> None:
    # #1152: inline "(C$ in thousands)" before a liability amount is a scope declaration.
    assert (
        detect_heading_money_scale("(C$ in thousands) Actuarial accrued liability 900,000")
        == "thousand_usd"
    )


@pytest.mark.parametrize(
    "text",
    [
        "Amounts in thousands - Actuarial accrued liability 900,000",
        "Amounts in thousands, AAL 900,000",
    ],
)
def test_detect_heading_money_scale_table_row_without_sentence_break(text: str) -> None:
    # User review (#1172): declaration and first row on one line must still declare scope.
    assert detect_heading_money_scale(text) == "thousand_usd"


def test_detect_heading_money_scale_prefers_heading_scope_over_later_value_magnitude() -> None:
    # #1152: heading sentence scope wins; the AVA magnitude is not a declaration.
    assert (
        detect_heading_money_scale(
            "Amounts in thousands of Canadian dollars. AVA was $500 million."
        )
        == "thousand_usd"
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Financial information in millions", False),
        ("Amounts in thousands of Canadian dollars.", False),
        ("AAL was $410.", True),
        ("(C$ in thousands) Actuarial accrued liability 900,000", True),
        ("Note 5 schedule of funding progress", False),
        ("Funding update 2024-01-15", False),
        ("Balance as of 31/12/2024", False),
    ],
)
def test_has_parseable_metric_number_ignores_placeholders(text: str, expected: bool) -> None:
    # #1152: metrics._document_heading_money_scale skips segments with real figures.
    assert _has_parseable_metric_number(text) is expected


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
    assert (
        detect_money_scale(
            "Amounts in millions of euros",
            fallback="million_usd",
            magnitude_hint="(C$ in 000s) 900,000",
        )
        == "thousand_cad"
    )


def test_detect_money_scale_prefers_cell_currency_over_competing_page_context() -> None:
    assert (
        detect_money_scale(
            "Foreign currency exposure: Euro Actuarial Accrued Liability $900,000",
            fallback="million_usd",
            magnitude_hint="$900,000",
        )
        == "million_usd"
    )
    assert (
        detect_money_scale(
            "Investments in British pounds sterling Actuarial Accrued Liability $900,000",
            fallback="million_usd",
            magnitude_hint="$900,000",
        )
        == "million_usd"
    )
    assert (
        detect_money_scale(
            "Foreign currency exposure: EUR €50M £20M Actuarial Accrued Liability $900,000",
            fallback="million_usd",
            magnitude_hint="$900,000",
        )
        == "million_usd"
    )
    assert (
        detect_money_scale(
            "Amounts in thousands of Canadian dollars Actuarial Accrued Liability $900,000",
            fallback="million_usd",
            magnitude_hint="$900,000",
        )
        == "thousand_cad"
    )
    assert (
        detect_money_scale(
            "Amounts in thousands of Canadian dollars Actuarial Accrued Liability US$900,000",
            fallback="million_usd",
            magnitude_hint="US$900,000",
        )
        == "thousand_usd"
    )
    assert (
        detect_money_scale(
            "Foreign currency exposure: Canadian dollars Actuarial Accrued Liability €900,000",
            fallback="million_usd",
            magnitude_hint="€900,000",
        )
        == "million_eur"
    )
    assert (
        detect_money_scale(
            "Foreign currency exposure: Euro Actuarial Accrued Liability £900,000",
            fallback="million_usd",
            magnitude_hint="£900,000",
        )
        == "million_gbp"
    )


def test_is_money_unit_heading_accepts_headings_and_rejects_narrative_currency_lines() -> None:
    for heading in (
        "Amounts in thousands",
        "Amounts in thousands of Canadian dollars",
        "Amounts in thousands of euros",
        "Amounts in thousands of pounds sterling",
        "Amounts in € thousands",
        "Amounts in EUR millions",
        "Amounts in euro",
        "Amounts in pound sterling",
        "Amounts in U.S. dollars",
        "Thousands of Canadian dollars",
        "(thousands of euros)",
        "(in thousands of EUR)",
        "(in € thousands)",
        "($ in thousands)",
        "(€ millions)",
        "In thousands",
        "Reporting currency: GBP",
    ):
        assert is_money_unit_heading(heading), f"expected heading match for {heading!r}"

    for narrative in (
        "Foreign currency exposure: Euro",
        "Investments in British pounds sterling",
        "Foreign currency exposure: EUR 50 million",
        "Foreign currency exposure: €50 million",
        "Holdings in £20 million UK gilts",
        "Foreign currency exposure: Canadian dollars",
        "The fund holds millions of euros in European sovereign debt",
        "The plan invested thousands of pounds sterling in UK gilts",
        "Weighs 200 pounds",
        "European pension fund",
        "Amounts in European equities",
    ):
        assert not is_money_unit_heading(narrative), f"unexpected heading match for {narrative!r}"

    assert (
        extract_money_unit_context(
            (
                "Foreign currency exposure: Euro. Amounts in U.S. dollars.",
                "Investments in British pounds sterling",
                "Amounts in thousands",
            )
        )
        == "Amounts in U.S. dollars Amounts in thousands"
    )


def test_detect_money_scale_currency_from_hint_precedence() -> None:
    """Currency in magnitude_hint takes precedence over page context."""
    # CAD value with its own tier keyword in a USD page context
    assert (
        detect_money_scale(
            "Page context: Amounts in USD millions",
            fallback="usd",
            magnitude_hint="C$900,000 thousand",
        )
        == "thousand_cad"
    )
    # EUR value with its own tier keyword in a CAD page context
    assert (
        detect_money_scale(
            "Page context: Amounts in thousands of Canadian dollars",
            fallback="usd",
            magnitude_hint="€250 million",
        )
        == "million_eur"
    )
    # GBP value with its own tier keyword in a USD page context
    assert (
        detect_money_scale(
            "Page context: Amounts in USD",
            fallback="usd",
            magnitude_hint="£80 million",
        )
        == "million_gbp"
    )


def test_detect_money_scale_hint_without_tier_uses_heading() -> None:
    """When magnitude_hint lacks tier keyword, tier is derived from heading context."""
    # CAD heading + value without tier keyword
    assert (
        detect_money_scale(
            "Amounts in thousands of Canadian dollars",
            fallback="usd",
            magnitude_hint="C$900,000",
        )
        == "thousand_cad"
    )
    # EUR heading + value without tier keyword
    assert (
        detect_money_scale(
            "Amounts in millions of euros",
            fallback="usd",
            magnitude_hint="€500",
        )
        == "million_eur"
    )


def test_detect_money_scale_hint_with_currency_overrides_heading() -> None:
    """Currency in hint overrides heading currency when hint has no tier."""
    # CAD heading but USD value
    assert (
        detect_money_scale(
            "Amounts in thousands of Canadian dollars",
            fallback="usd",
            magnitude_hint="US$900,000",
        )
        == "thousand_usd"
    )
    # EUR heading but CAD value
    assert (
        detect_money_scale(
            "Amounts in millions of euros",
            fallback="usd",
            magnitude_hint="CAD 500",
        )
        == "million_cad"
    )


def test_detect_currency_prefers_hint_over_page_context() -> None:
    """Explicit currency tokens in hint override competing page context."""
    assert (
        detect_currency(
            "Note: Canadian affiliate values reported in CAD",
            hint="US$250 million",
        )
        == "usd"
    )
    assert (
        detect_currency(
            "Amounts in U.S. dollars",
            hint="C$900,000",
        )
        == "cad"
    )
    assert (
        detect_currency(
            "Amounts in thousands of Canadian dollars",
            hint="€250 million",
        )
        == "eur"
    )
    assert (
        detect_currency(
            "Amounts in thousands of Canadian dollars",
            hint="$900,000",
        )
        == "cad"
    )


def test_is_money_unit_heading_rejects_metric_lines_and_keeps_prefixed_headings() -> None:
    """Heading detection ignores metric-bearing clauses while preserving unit headings."""
    for heading in (
        "All amounts in thousands of Canadian dollars",
        "Note 4: Amounts in thousands of Canadian dollars",
        "Amounts in thousands as of June 30, 2024",
        "Amounts in thousands as of 30 June 2024",
        "Amounts in thousands as of 2024-06-30",
        "($000s)",
    ):
        assert is_money_unit_heading(heading), f"expected heading match for {heading!r}"

    for metric_line in (
        "Actuarial value of assets reported in millions of Canadian dollars: 500",
        "Actuarial value of assets (in millions of CAD): 500",
        "Actuarial accrued liability (C$ in thousands) 900,000",
    ):
        assert not is_money_unit_heading(metric_line), f"unexpected match: {metric_line!r}"

    assert (
        extract_money_unit_context(
            (
                "Amounts in thousands of Canadian dollars",
                "Actuarial accrued liability was C$900,000.",
                "Actuarial value of assets reported in millions of Canadian dollars: 500.",
            )
        )
        == "Amounts in thousands of Canadian dollars"
    )


def test_prose_note_does_not_change_money_scale() -> None:
    """#1220: narrative 'billions of dollars' prose must not declare table money scale."""
    prose_note = "Note: The system manages billions of dollars in global equities."
    assert detect_heading_money_scale(prose_note) is None
    assert (
        detect_heading_money_scale(
            "Note: The plan invests in billions of dollars of global equities."
        )
        is None
    )
    assert detect_heading_money_scale("Holdings are measured in millions of shares.") is None

    prose_in_scale_lines = (
        "Note: Members attended in thousands across the state.",
        "The system manages assets in billions across global equities.",
        "Note: On average, billions of dollars were invested in global equities.",
        "Over the past decade, billions of dollars were paid to retirees.",
        "The plan invests in equities, in billions of dollars (approx).",
        "Membership increased in thousands across the state.",
        "Over the past decade, billions of dollars went to retirees.",
        "Membership grew in thousands, according to the report.",
        "Over the past decade, billions of dollars, mostly equities, were paid.",
        "Membership increased in thousands except in rural areas.",
        "The trustees estimated future payments, in billions (the estimate remains preliminary).",
    )
    for line in prose_in_scale_lines:
        assert detect_heading_money_scale(line) is None, f"prose falsely scaled: {line!r}"
        scaled = _page_line_money_scales(["(in thousands)", "AVA $510,000", line, "AVA $520,000"])
        assert scaled[1] == scaled[3] == "thousand_usd", f"active scale changed by {line!r}"
        assert _page_line_money_scales(["AVA $510,000", line, "AVA $520,000"]) == [None] * 3, line

    in_billions_note = "Note: The plan invests in billions of dollars of global equities."
    heading_lines = ["(in thousands)", "AVA $510,000", prose_note, "AVA $520,000"]
    scales = _page_line_money_scales(heading_lines)
    assert scales[1] == "thousand_usd"
    assert scales[3] == "thousand_usd"
    in_billions_lines = ["(in thousands)", "AVA $510,000", in_billions_note, "AVA $520,000"]
    assert _page_line_money_scales(in_billions_lines)[3] == "thousand_usd"
    amount = parse_money_numeric_token(heading_lines[1])
    assert amount == 510_000.0
    assert normalize_money_to_usd(amount, unit_scale=scales[1]) == 510_000_000.0

    retro_lines = ["AAL $612,345", "AVA $510,000", prose_note]
    retro_scales = _page_line_money_scales(retro_lines)
    assert retro_scales == [None, None, None]

    schedule_lines = ["Schedule of Funding Progress, in thousands", "AVA $510,000"]
    assert _page_line_money_scales(schedule_lines)[1] == "thousand_usd"

    for title in (
        "Schedule of Funding Progress, in thousands of dollars",
        "Statement of Net Position, thousands of dollars",
    ):
        assert detect_heading_money_scale(title) == "thousand_usd"
        assert _page_line_money_scales([title, "AVA $510,000"])[1] == "thousand_usd"

    unaudited_title = "Schedule of Funding Progress, in thousands of dollars (unaudited)"
    assert detect_heading_money_scale(unaudited_title) == "thousand_usd"
    assert _page_line_money_scales([unaudited_title, "AVA $510,000"])[1] == "thousand_usd"
    assert detect_heading_money_scale("The plan invests in billions of dollars (approx).") is None

    assert detect_heading_money_scale("Schedule, in\tmillions") == "million_usd"
    euros_title = "Schedule of Funding Progress, in thousands of euros"
    assert detect_heading_money_scale(euros_title) == "thousand_usd"
    assert _page_line_money_scales([euros_title, "AVA $510,000"])[1] == "thousand_usd"


@pytest.mark.parametrize(
    ("title", "scale"),
    [
        ("Schedule of Benefits Paid, in thousands", "thousand_usd"),
        ("Statement of Net Position, thousands of dollars (as of June 30, 2024)", "thousand_usd"),
        ("Schedule, in millions of $", "million_usd"),
        ("Schedule of Funding Progress, in thousands, unaudited", "thousand_usd"),
        ("Statement of Net Position, in thousands - June 30, 2024", "thousand_usd"),
        ("Statement of Net Position, in thousands as of June 30, 2024", "thousand_usd"),
        ("Schedule of Benefits Paid, in thousands (unaudited) (restated)", "thousand_usd"),
        ("Schedule of Benefits Paid in thousands (unaudited)", "thousand_usd"),
        ("Statement of Net Position, thousands of dollars, unaudited", "thousand_usd"),
        ("(Unaudited, in thousands)", "thousand_usd"),
        ("(Dollars in millions, except per share)", "million_usd"),
        ("Note: Dollars in thousands", "thousand_usd"),
    ],
)
def test_heading_money_scale_keeps_title_qualifiers(title: str, scale: str) -> None:
    assert detect_heading_money_scale(title) == scale
    assert _page_line_money_scales([title, "AVA $510,000"])[1] == scale


@pytest.mark.parametrize("verb", ["holds", "held"])
def test_heading_money_scale_rejects_narrative_asset_holdings(verb: str) -> None:
    prose = f"The system {verb} assets in billions (unaudited)."
    assert detect_heading_money_scale(prose) is None
    scales = _page_line_money_scales(["(in thousands)", "AVA $510,000", prose, "AVA $520,000"])
    assert scales[1] == scales[3] == "thousand_usd"


def test_page_line_money_scales_ignores_wrapped_prose_note_after_unmatched_line() -> None:
    lines = [
        "(in thousands)",
        "AVA $510,000",
        "Investment activity",
        "Note: The system manages assets in billions (unaudited).",
        "AVA $520,000",
    ]
    scales = _page_line_money_scales(lines)
    assert scales[1] == scales[3] == "thousand_usd"


@pytest.mark.parametrize("initial_heading", [(), ("(in thousands)",)])
@pytest.mark.parametrize(
    "declaration",
    [("Note: Amounts are expressed in millions",), ("Note: Amounts are expressed in", "millions")],
    ids=["complete", "wrapped"],
)
def test_page_line_money_scales_accepts_reporting_unit_note(
    initial_heading: tuple[str, ...], declaration: tuple[str, ...]
) -> None:
    lines = [*initial_heading, "AVA $510,000", *declaration, "AVA $520,000"]
    scales = _page_line_money_scales(lines)
    assert scales[len(initial_heading)] == ("thousand_usd" if initial_heading else "million_usd")
    assert scales[-1] == "million_usd"


def test_page_line_money_scales_rejects_prose_after_wrapped_reporting_unit_stub() -> None:
    lines = [
        "(in thousands)",
        "Note: Amounts are expressed in",
        "billions of shares.",
        "AVA $520,000",
    ]
    assert _page_line_money_scales(lines)[-1] == "thousand_usd"


def test_heading_money_scale_rejects_narrative_except_clause() -> None:
    prose = "Benefits were paid in millions, except per-capita payments remained flat."
    assert detect_heading_money_scale(prose) is None
    scaled = _page_line_money_scales(["(in thousands)", "AVA $510,000", prose, "AVA $520,000"])
    assert scaled[1] == scaled[3] == "thousand_usd"


@pytest.mark.parametrize(
    ("title", "scale"),
    [
        ("Schedule, in millions of dollars (approx)", "million_usd"),
        ("Schedule in millions of dollars (approx)", None),
        ("Schedule, in millions of dollars (share of assets)", None),
        ("Schedule, in millions (approx)", "million_usd"),
        ("Schedule in millions (approx)", None),
    ],
)
def test_heading_money_scale_unlisted_parenthetical_comma_rule(
    title: str, scale: str | None
) -> None:
    assert detect_heading_money_scale(title) == scale
    page_scale = _page_line_money_scales([title, "AVA $510,000"])[1]
    assert page_scale == scale


def test_heading_money_scale_actuarial_summary_comma_approx() -> None:
    title = "Actuarial Valuation Summary, in thousands (approx)"
    assert detect_heading_money_scale(title) == "thousand_usd"
    scales = _page_line_money_scales(["(in millions)", title, "AVA $510,000", "AVA $520,000"])
    assert scales[2] == scales[3] == "thousand_usd"
    trustees = (
        "The trustees estimated future payments, in billions (the estimate remains preliminary)."
    )
    assert detect_heading_money_scale(trustees) is None


def test_extract_money_unit_context_keeps_leading_declaration_before_comma_metric() -> None:
    # #1211: comma-separated segment mixes heading clause with a funded-ratio metric.
    assert (
        extract_money_unit_context(
            ("Amounts in thousands of Canadian dollars, Funded ratio 78.4%",)
        )
        == "Amounts in thousands of Canadian dollars"
    )
