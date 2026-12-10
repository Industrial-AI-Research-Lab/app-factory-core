"""Reasoning a chat-completions stream delivered, counted so the reply's token
bill can be checked against what actually arrived."""

from __future__ import annotations

from typing import Any, Dict


class ReasoningTally:
    def __init__(self) -> None:
        self.reasoning_tokens = 0
        self.detail_items = 0
        self.encrypted_items = 0
        self._plain_text_chars = 0
        self._detail_text_chars = 0

    def add_delta(self, delta: Any) -> None:
        # Bifrost sends the same text under both names; count it once.
        piece = getattr(delta, "reasoning", None) or getattr(
            delta, "reasoning_content", None
        )
        if isinstance(piece, str):
            self._plain_text_chars += len(piece)
        for item in getattr(delta, "reasoning_details", None) or ():
            if not isinstance(item, dict):
                continue
            self.detail_items += 1
            if item.get("type") == "reasoning.encrypted":
                self.encrypted_items += 1
            text = item.get("text") or item.get("summary")
            if isinstance(text, str):
                self._detail_text_chars += len(text)

    def add_usage(self, usage: Any) -> None:
        details = getattr(usage, "completion_tokens_details", None)
        self.reasoning_tokens = getattr(details, "reasoning_tokens", None) or 0

    def as_dict(self) -> Dict[str, int]:
        return {
            "reasoning_tokens": self.reasoning_tokens,
            # Details usually repeat the plain text; fall back to them only
            # when no plain reasoning arrived.
            "text_chars": self._plain_text_chars or self._detail_text_chars,
            "detail_items": self.detail_items,
            "encrypted_items": self.encrypted_items,
        }
