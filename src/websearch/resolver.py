from __future__ import annotations

import os
from decimal import Decimal, InvalidOperation
from typing import Any

import httpx

from websearch.errors import ProviderFailure
from websearch.profile import SearchProviderProfile
from websearch.provider import WebSearchProvider
from websearch.settings import WebSearchSettings
from websearch.tavily import DEFAULT_TAVILY_USD_PER_CREDIT, TavilyProvider, TavilyTariff

UNCONFIGURED = "SEARCH_PROVIDER_UNCONFIGURED"
DEFAULT_TAVILY_BASE_URL = "https://api.tavily.com"


def _rate() -> tuple[Decimal, str]:
    raw = os.getenv("TAVILY_USD_PER_CREDIT")
    if raw is None or not raw.strip():
        return DEFAULT_TAVILY_USD_PER_CREDIT, "default"
    try:
        rate = Decimal(raw.strip())
    except (InvalidOperation, ValueError):
        rate = None
    if rate is None or not rate.is_finite() or rate < 0:
        raise ProviderFailure(
            UNCONFIGURED, "TAVILY_USD_PER_CREDIT must be a non-negative decimal"
        )
    return rate, "env"


async def resolve_search_provider(
    storage: Any,
    tenant_id: str,
    *,
    client: httpx.AsyncClient,
    settings: WebSearchSettings,
) -> tuple[SearchProviderProfile, WebSearchProvider]:
    """`storage` and `tenant_id` are the seam for tenant-level profiles; today
    the only source is the process environment."""
    provider_type = (os.getenv("WEB_SEARCH_PROVIDER") or "tavily").strip().casefold()
    if provider_type != "tavily":
        raise ProviderFailure(
            UNCONFIGURED, f"Unknown web search provider '{provider_type}'"
        )
    api_key = (os.getenv("TAVILY_API_KEY") or "").strip()
    if not api_key:
        raise ProviderFailure(UNCONFIGURED, "TAVILY_API_KEY is not set")
    usd_per_credit, rate_source = _rate()
    profile = SearchProviderProfile(
        tenant_id=tenant_id,
        slug="system",
        provider_type="tavily",
        api_key=api_key,
        base_url=(os.getenv("TAVILY_BASE_URL") or DEFAULT_TAVILY_BASE_URL).rstrip("/"),
        usd_per_credit=usd_per_credit,
        rate_source=rate_source,
    )
    provider = TavilyProvider(
        api_key=api_key,
        base_url=profile.base_url,
        client=client,
        tariff=TavilyTariff(usd_per_credit),
        request_timeout_seconds=settings.request_timeout_seconds,
    )
    return profile, provider
