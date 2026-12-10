from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from websearch.models import ExtractResponse, SearchRequest, SearchResponse
from websearch.provider import Charge

DEFAULT_TAVILY_USD_PER_CREDIT = Decimal("0.008")
SEARCH_CREDITS = {"basic": 1, "advanced": 2}
EXTRACT_CREDITS_PER_BATCH = {"basic": 1, "advanced": 2}
EXTRACT_BATCH_URLS = 5


@dataclass(frozen=True)
class TavilyTariff:
    usd_per_credit: Decimal

    def _charge(self, credits: int) -> Charge:
        return Charge(credits, Decimal(credits) * self.usd_per_credit)

    def charge_search(self, request: SearchRequest, response: SearchResponse) -> Charge:
        return self._charge(SEARCH_CREDITS[request.search_depth])

    def charge_extract(self, extract_depth: str, response: ExtractResponse) -> Charge:
        batches = -(-len(response.results) // EXTRACT_BATCH_URLS)
        return self._charge(batches * EXTRACT_CREDITS_PER_BATCH[extract_depth])
