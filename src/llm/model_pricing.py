from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Literal


PriceSource = Literal["manual", "provider", "openrouter_ref", "unknown"]


@dataclass(frozen=True)
class PriceResolution:
    amount: float | None
    source: PriceSource


def _valid_price(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(Decimal(str(value)))
    except (InvalidOperation, TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number) or number < 0:
        return None
    return number


def resolve_price(
    *,
    manual_price: object = None,
    provider_price: object = None,
    openrouter_ref_price: object = None,
    openrouter_reference_enabled: bool = True,
) -> PriceResolution:
    if manual_price is not None:
        manual = _valid_price(manual_price)
        if manual is None:
            raise ValueError("manual price must be finite and non-negative")
        return PriceResolution(manual, "manual")

    provider = _valid_price(provider_price)
    if provider is not None:
        return PriceResolution(provider, "provider")

    if openrouter_reference_enabled:
        reference = _valid_price(openrouter_ref_price)
        if reference is not None:
            return PriceResolution(reference, "openrouter_ref")

    return PriceResolution(None, "unknown")


def calculate_call_cost(
    input_rate_per_million: object,
    output_rate_per_million: object,
    input_tokens: object,
    output_tokens: object,
) -> float | None:
    """Return USD only when every token-bearing side has a known rate."""
    try:
        counts = (int(input_tokens), int(output_tokens))
    except (TypeError, ValueError, OverflowError):
        return None
    if any(count < 0 for count in counts):
        return None
    rates = (
        _valid_price(input_rate_per_million),
        _valid_price(output_rate_per_million),
    )
    if any(count > 0 and rate is None for count, rate in zip(counts, rates)):
        return None
    cost = sum(
        Decimal(str(rate or 0)) * Decimal(count) / Decimal(1_000_000)
        for count, rate in zip(counts, rates)
    )
    return float(cost)


def reported_call_cost(usage: object) -> float | None:
    cost = (
        usage.get("cost") if isinstance(usage, dict) else getattr(usage, "cost", None)
    )
    total = (
        cost.get("total_cost")
        if isinstance(cost, dict)
        else getattr(cost, "total_cost", None)
    )
    return _valid_price(total)
