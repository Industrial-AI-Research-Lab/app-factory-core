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
