from __future__ import annotations

import asyncio
import logging
from collections import Counter

import httpx

from websearch.errors import ProviderFailure
from websearch.models import (
    MAX_SEARCH_URL_CHARS,
    ExtractedPage,
    ExtractFailure,
    ExtractRequest,
)
from websearch.provider import WebSearchProvider
from websearch.search_batch import ACCOUNT_FAILURES
from websearch.settings import WebSearchSettings
from websearch.tavily.response import canonical_url

logger = logging.getLogger(__name__)
EXTRACT_DEPTHS = ("basic", "advanced")


def prepare_extract_urls(urls: object, extract_depth: object) -> list[str]:
    """The canonical, de-duplicated URL list one extract batch sends, or
    INPUT_INVALID before anything is paid for."""
    if extract_depth not in EXTRACT_DEPTHS:
        raise ProviderFailure(
            "INPUT_INVALID", "extract_depth must be basic or advanced"
        )
    if not isinstance(urls, list) or not urls:
        raise ProviderFailure("INPUT_INVALID", "urls must be a non-empty list")
    prepared: list[str] = []
    for index, url in enumerate(urls):
        if not isinstance(url, str) or not url or len(url) > MAX_SEARCH_URL_CHARS:
            raise ProviderFailure("INPUT_INVALID", f"urls[{index}] is not a usable URL")
        try:
            canonical = canonical_url(url)
        except (httpx.InvalidURL, TypeError, UnicodeError, ValueError):
            raise ProviderFailure(
                "INPUT_INVALID", f"urls[{index}] is not an absolute HTTP(S) URL"
            ) from None
        if canonical in prepared:
            raise ProviderFailure(
                "INPUT_INVALID", f"urls[{index}] repeats an earlier URL"
            )
        prepared.append(canonical)
    return prepared


async def run_extracts(
    provider: WebSearchProvider,
    urls: list[str],
    extract_depth: str,
    request_id: str,
    settings: WebSearchSettings,
) -> tuple[list[ExtractedPage], list[ExtractFailure]]:
    """An auth or rate-limit refusal stops the batch: the next chunk would get
    the same answer, and pages from earlier chunks are already paid for, so
    they are returned, not raised away."""
    pages: list[ExtractedPage] = []
    failed: list[ExtractFailure] = []
    chunk = settings.extract_chunk
    loop = asyncio.get_running_loop()
    deadline = loop.time() + settings.extract_batch_budget_seconds
    for start in range(0, len(urls), chunk):
        rest = urls[start:]
        part = rest[:chunk]
        if loop.time() >= deadline:
            failed += [ExtractFailure(url=url, code="BUDGET_EXCEEDED") for url in rest]
            break
        request = ExtractRequest(urls=part, extract_depth=extract_depth)
        try:
            async with asyncio.timeout_at(deadline):
                response = await provider.extract(
                    request, request_id=f"{request_id}.{start // chunk}"
                )
        except TimeoutError:
            logger.warning(
                "[WEB_EXTRACT] request_id=%s remaining_urls=%d code=BUDGET_EXCEEDED"
                " — batch budget ran out",
                request_id,
                len(rest),
            )
            failed += [ExtractFailure(url=url, code="BUDGET_EXCEEDED") for url in rest]
            break
        except ProviderFailure as failure:
            if failure.code in ACCOUNT_FAILURES:
                logger.warning(
                    "[WEB_EXTRACT] request_id=%s remaining_urls=%d code=%s"
                    " — provider refused the account; batch stopped",
                    request_id,
                    len(rest),
                    failure.code,
                )
                failed += [
                    ExtractFailure(
                        url=url, code=failure.code, detail=failure.public_message
                    )
                    for url in rest
                ]
                break
            logger.warning(
                "[WEB_EXTRACT] request_id=%s chunk_urls=%d code=%s — chunk failed",
                request_id,
                len(part),
                failure.code,
            )
            failed += [
                ExtractFailure(
                    url=url, code=failure.code, detail=failure.public_message
                )
                for url in part
            ]
            continue
        pages += response.results
        failed += response.failed
    return pages, failed


def nothing_extracted(request_id: str, failed: list[ExtractFailure]) -> ProviderFailure:
    counts = Counter(item.code for item in failed)
    common = (
        min(counts, key=lambda code: (-counts[code], code))
        if counts
        else "PROVIDER_FAILED"
    )
    logger.warning(
        "[WEB_EXTRACT] request_id=%s url_count=%d code=EXTRACTION_ALL_FAILED"
        " — no page was extracted",
        request_id,
        len(failed),
    )
    if common in ACCOUNT_FAILURES:
        return ProviderFailure(common, "Extract provider refused every request")
    return ProviderFailure(
        "EXTRACTION_ALL_FAILED",
        "Extract provider returned no usable pages",
        detail=common,
    )
