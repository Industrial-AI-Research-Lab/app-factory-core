from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

from bson.decimal128 import Decimal128


def normalize_spend_limit_usd(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        if isinstance(value, Decimal128):
            limit = value.to_decimal()
        elif isinstance(value, Decimal):
            limit = value
        else:
            limit = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError("spend_limit_usd must be a positive number") from exc
    if limit <= 0:
        raise ValueError("spend_limit_usd must be greater than zero")
    return limit


def known_exceeds_limit(known_usd: Decimal, limit_usd: Decimal | None) -> bool:
    """known == limit still allows the next charge; only known > limit soft-stops."""
    if limit_usd is None:
        return False
    return known_usd > limit_usd


def spend_limit_for_storage(value: Any) -> Decimal128 | None:
    limit = normalize_spend_limit_usd(value)
    return None if limit is None else Decimal128(limit)


def spend_limit_for_api(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(normalize_spend_limit_usd(value))
    except ValueError:
        return None
