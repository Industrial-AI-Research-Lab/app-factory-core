"""Strict JSON parsing for complete LLM responses."""

from __future__ import annotations

import json
import re
from typing import Any


class LlmJsonParseError(ValueError):
    pass


_COMPLETE_JSON_FENCE = re.compile(
    r"\A```(?:json)?[ \t]*\r?\n(?P<body>[\s\S]*?)\r?\n?```[ \t]*\Z",
    re.IGNORECASE,
)


def _reject_non_json_constant(_value: str) -> None:
    raise LlmJsonParseError("LLM response is not valid JSON")


def parse_llm_json_value(text: Any) -> Any:
    """Parse one complete JSON value, optionally enclosed in a Markdown fence.

    The parser deliberately does not search prose for JSON fragments: callers
    receive either the entire model response as a JSON value or a parse error.
    """
    if not isinstance(text, str):
        raise LlmJsonParseError("LLM JSON response must be a string")
    cleaned = text.strip()
    if cleaned.startswith("```"):
        match = _COMPLETE_JSON_FENCE.fullmatch(cleaned)
        if not match:
            raise LlmJsonParseError("LLM JSON fence must contain the entire response")
        cleaned = match.group("body").strip()
    try:
        return json.loads(cleaned, parse_constant=_reject_non_json_constant)
    except json.JSONDecodeError as exc:
        raise LlmJsonParseError("LLM response is not valid JSON") from exc


def parse_llm_json_object(text: Any) -> dict:
    parsed = parse_llm_json_value(text)
    if not isinstance(parsed, dict):
        raise LlmJsonParseError("LLM JSON response must be an object")
    return parsed
