from __future__ import annotations

import json
import logging
import time

import httpx

from websearch.errors import ProviderFailure
from websearch.models import (
    ExtractRequest,
    ExtractResponse,
    SearchRequest,
    SearchResponse,
)
from websearch.tavily.extract import pages_from_provider
from websearch.tavily.response import ProviderResponse, provider_rows
from websearch.tavily.tariff import TavilyTariff
from websearch.tavily.transport import tavily_post

logger = logging.getLogger(__name__)
MAX_SEARCH_RESPONSE_BYTES = 1_048_576
MAX_EXTRACT_RESPONSE_BYTES = 10_485_760


class TavilyProvider:
    name = "tavily"

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str,
        client: httpx.AsyncClient,
        tariff: TavilyTariff,
        request_timeout_seconds: float = 120.0,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._client = client
        self.tariff = tariff
        self._timeout = request_timeout_seconds

    async def search(
        self, request: SearchRequest, *, request_id: str
    ) -> SearchResponse:
        started = time.monotonic()
        payload = request.model_dump(mode="json", exclude_none=True)
        payload["query"] = request.provider_query()
        payload["include_raw_content"] = False
        # Tavily's own date filter drops rows that have no publication date;
        # request dates separately so undated sources remain in the results.
        payload["filter_by_published_date"] = False
        payload["include_published_date"] = True
        body = await tavily_post(
            self._client,
            f"{self._base_url}/search",
            api_key=self._api_key,
            json=payload,
            max_bytes=MAX_SEARCH_RESPONSE_BYTES,
            timeout_seconds=self._timeout,
            tag="WEB_SEARCH",
            request_id=request_id,
        )
        try:
            provider = ProviderResponse.model_validate_json(body)
        except (TypeError, ValueError):
            raise self._invalid(request_id, started) from None
        results, skipped = provider_rows(provider, request)
        if provider.results and skipped == len(provider.results):
            raise self._invalid(request_id, started)
        if skipped:
            logger.warning(
                "[WEB_SEARCH] request_id=%s provider=tavily skipped=%d"
                " — malformed rows dropped",
                request_id,
                skipped,
            )
        logger.info(
            "[WEB_SEARCH] request_id=%s provider=tavily provider_request_id=%s"
            " duration_ms=%d result_count=%d — completed",
            request_id,
            provider.request_id or "-",
            int((time.monotonic() - started) * 1000),
            len(results),
        )
        return SearchResponse(
            request_id=request_id,
            provider_request_id=provider.request_id,
            results=results,
        )

    async def extract(
        self, request: ExtractRequest, *, request_id: str
    ) -> ExtractResponse:
        body = await tavily_post(
            self._client,
            f"{self._base_url}/extract",
            api_key=self._api_key,
            json={"urls": list(request.urls), "extract_depth": request.extract_depth},
            max_bytes=MAX_EXTRACT_RESPONSE_BYTES,
            timeout_seconds=self._timeout,
            tag="WEB_EXTRACT",
            request_id=request_id,
        )
        try:
            decoded = json.loads(body)
        except (RecursionError, TypeError, UnicodeDecodeError, ValueError):
            decoded = None
        if not isinstance(decoded, dict):
            logger.warning(
                "[WEB_EXTRACT] request_id=%s code=PROVIDER_RESPONSE_INVALID"
                " — provider response is not an object",
                request_id,
            )
            raise ProviderFailure(
                "PROVIDER_RESPONSE_INVALID",
                "Extract provider returned an invalid response",
            )
        pages, failed = pages_from_provider(
            decoded, request.urls, request_id=request_id
        )
        return ExtractResponse(request_id=request_id, results=pages, failed=failed)

    @staticmethod
    def _invalid(request_id: str, started: float) -> ProviderFailure:
        logger.warning(
            "[WEB_SEARCH] request_id=%s provider=tavily duration_ms=%d"
            " code=PROVIDER_RESPONSE_INVALID — provider response is invalid",
            request_id,
            int((time.monotonic() - started) * 1000),
        )
        return ProviderFailure(
            "PROVIDER_RESPONSE_INVALID", "Search provider returned an invalid response"
        )
