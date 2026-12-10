from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from websearch.models import (
    ExtractRequest,
    ExtractResponse,
    SearchRequest,
    SearchResponse,
)


@dataclass(frozen=True)
class Charge:
    credits: int
    usd: Decimal

    def __add__(self, other: Charge) -> Charge:
        return Charge(self.credits + other.credits, self.usd + other.usd)

    def as_json(self) -> dict:
        return {"credits": self.credits, "usd": str(self.usd)}


ZERO_CHARGE = Charge(0, Decimal("0"))


class Tariff(Protocol):
    def charge_search(self, request: SearchRequest, response: SearchResponse) -> Charge:
        ...

    def charge_extract(self, extract_depth: str, response: ExtractResponse) -> Charge:
        ...


class WebSearchProvider(Protocol):
    name: str
    tariff: Tariff

    async def search(
        self, request: SearchRequest, *, request_id: str
    ) -> SearchResponse:
        ...

    async def extract(
        self, request: ExtractRequest, *, request_id: str
    ) -> ExtractResponse:
        ...
