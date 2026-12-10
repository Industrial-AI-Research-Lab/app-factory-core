from __future__ import annotations

import json
from typing import Any

SHOWN_BOUND_CHARS = 120


def json_path(parts) -> str:
    return "$" + "".join(
        f"[{part}]" if isinstance(part, int) else f".{part}" for part in parts
    )


def schema_bound(value: Any) -> str:
    if isinstance(value, bool) or value is None or isinstance(value, dict):
        return ""
    if isinstance(value, list):
        if any(isinstance(item, (dict, list)) for item in value):
            return ""
        value = json.dumps(value, ensure_ascii=False)
    text = str(value)
    if len(text) > SHOWN_BOUND_CHARS:
        text = text[:SHOWN_BOUND_CHARS] + "…"
    return f" {text}"


def describe_violation(error) -> tuple[str, str, str]:
    """(expected, got, phrase). The rejected value is never quoted, keeping
    private content out of feedback; the schema's bound is, because without
    it a light model repeats the same rejected value on every retry."""
    got = type(error.instance).__name__
    if error.validator == "type":
        expected = (
            error.validator_value
            if isinstance(error.validator_value, str)
            else str(error.validator_value)
        )
        return expected, got, f"expected type {expected}, got {got}"
    expected = str(error.validator)
    bound = schema_bound(error.validator_value)
    return expected, got, f"failed '{expected}' constraint{bound}, got {got}"
