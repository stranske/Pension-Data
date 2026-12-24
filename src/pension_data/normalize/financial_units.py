"""Financial unit and sign-convention normalization for flow extraction."""

from __future__ import annotations

from typing import Literal

from pension_data.finite_guards import require_finite

CurrencyCode = Literal["usd", "cad", "eur", "gbp"]

UnitScale = Literal[
    "usd",
    "thousand_usd",
    "million_usd",
    "billion_usd",
    "cad",
    "thousand_cad",
    "million_cad",
    "billion_cad",
    "eur",
    "thousand_eur",
    "million_eur",
    "billion_eur",
    "gbp",
    "thousand_gbp",
    "million_gbp",
    "billion_gbp",
]
FlowDirection = Literal["inflow", "outflow", "balance"]

_SCALE_MULTIPLIER: dict[str, float] = {
    "usd": 1.0,
    "thousand_usd": 1_000.0,
    "million_usd": 1_000_000.0,
    "billion_usd": 1_000_000_000.0,
    "cad": 1.0,
    "thousand_cad": 1_000.0,
    "million_cad": 1_000_000.0,
    "billion_cad": 1_000_000_000.0,
    "eur": 1.0,
    "thousand_eur": 1_000.0,
    "million_eur": 1_000_000.0,
    "billion_eur": 1_000_000_000.0,
    "gbp": 1.0,
    "thousand_gbp": 1_000.0,
    "million_gbp": 1_000_000.0,
    "billion_gbp": 1_000_000_000.0,
}


def currency_from_unit_scale(unit_scale: UnitScale) -> CurrencyCode:
    """Return the ISO-4217 currency encoded in a money unit scale."""
    if unit_scale.endswith("_usd"):
        return "usd"
    if unit_scale.endswith("_cad"):
        return "cad"
    if unit_scale.endswith("_eur"):
        return "eur"
    if unit_scale.endswith("_gbp"):
        return "gbp"
    return unit_scale  # type: ignore[return-value]


def replace_unit_scale_currency(unit_scale: UnitScale, *, currency: CurrencyCode) -> UnitScale:
    """Swap the currency suffix on a scale token, preserving magnitude tier."""
    if unit_scale in ("usd", "cad", "eur", "gbp"):
        return currency  # type: ignore[return-value]
    prefix, _sep, _old = unit_scale.partition("_")
    if prefix in {"thousand", "million", "billion"}:
        return f"{prefix}_{currency}"  # type: ignore[return-value]
    return unit_scale


def normalize_money_to_usd(amount: float | None, *, unit_scale: UnitScale) -> float | None:
    """Normalize a reported amount into base currency units based on declared unit scale.

    Rejects a non-finite amount (NaN/inf) rather than storing it: a normalized money
    value is a product fact, and ``round(nan * mult, 6)`` is silently ``nan``.
    """
    if amount is None:
        return None
    require_finite(amount, field="amount")
    multiplier = _SCALE_MULTIPLIER.get(unit_scale)
    if multiplier is None:
        raise ValueError(f"unsupported money unit scale: {unit_scale}")
    return round(amount * multiplier, 6)


def normalize_flow_sign(
    amount_usd: float | None,
    *,
    direction: FlowDirection,
    outflows_reported_as_negative: bool,
) -> float | None:
    """Normalize component sign conventions to a deterministic representation.

    Inflows are always positive, outflows are always negative, balances keep raw sign.
    """
    if amount_usd is None:
        return None
    if direction == "balance":
        return amount_usd

    magnitude = abs(amount_usd)
    if direction == "inflow":
        return magnitude

    if outflows_reported_as_negative:
        return amount_usd if amount_usd <= 0 else -magnitude
    return -magnitude
