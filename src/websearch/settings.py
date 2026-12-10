from __future__ import annotations

import math
import os
from dataclasses import dataclass


def _positive(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number")
    return value


@dataclass(frozen=True)
class WebSearchSettings:
    query_timeout_seconds: float = 40.0
    search_batch_budget_seconds: float = 300.0
    extract_batch_budget_seconds: float = 480.0
    request_timeout_seconds: float = 120.0
    concurrency: int = 4
    extract_chunk: int = 20

    @classmethod
    def from_env(cls) -> WebSearchSettings:
        return cls(
            query_timeout_seconds=_positive("WEB_SEARCH_QUERY_TIMEOUT_SECONDS", 40.0),
            search_batch_budget_seconds=_positive(
                "WEB_SEARCH_BATCH_BUDGET_SECONDS", 300.0
            ),
            extract_batch_budget_seconds=_positive(
                "WEB_EXTRACT_BATCH_BUDGET_SECONDS", 480.0
            ),
            request_timeout_seconds=_positive(
                "WEB_SEARCH_REQUEST_TIMEOUT_SECONDS", 120.0
            ),
        )
