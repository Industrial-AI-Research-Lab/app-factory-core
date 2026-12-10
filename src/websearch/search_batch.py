from __future__ import annotations

import asyncio
import logging
from collections import Counter
from collections.abc import Awaitable, Callable

from websearch.artifacts import SearchOutcome
from websearch.batch import PlannedSearch
from websearch.errors import ProviderFailure
from websearch.provider import WebSearchProvider
from websearch.settings import WebSearchSettings

logger = logging.getLogger(__name__)
# Retrying these on another query repeats the same refusal, so when they sink
# every query they are the answer, not a detail of a generic failure.
ACCOUNT_FAILURES = frozenset({"PROVIDER_AUTH", "PROVIDER_RATE_LIMIT"})
OnCancel = Callable[[list[SearchOutcome]], Awaitable[None]]


async def run_searches(
    provider: WebSearchProvider,
    searches: list[PlannedSearch],
    request_id: str,
    settings: WebSearchSettings,
    *,
    on_cancel: OnCancel,
) -> list[SearchOutcome]:
    """Every planned search gets an outcome: a response, the provider's failure
    code, PROVIDER_TIMEOUT past the per-query limit, or BUDGET_EXCEEDED when the
    batch budget ran out first. `on_cancel` receives the finished outcomes when
    the caller is cancelled mid-batch, before the rest is torn down."""
    semaphore = asyncio.Semaphore(settings.concurrency)

    async def run(search: PlannedSearch) -> SearchOutcome:
        search_request_id = search.request_id(request_id)
        async with semaphore:
            try:
                async with asyncio.timeout(settings.query_timeout_seconds):
                    response = await provider.search(
                        search.request, request_id=search_request_id
                    )
            except TimeoutError:
                logger.warning(
                    "[WEB_SEARCH] request_id=%s code=PROVIDER_TIMEOUT"
                    " — query exceeded its time limit",
                    search_request_id,
                )
                return SearchOutcome(
                    search, search_request_id, None, "PROVIDER_TIMEOUT"
                )
            except ProviderFailure as failure:
                return SearchOutcome(search, search_request_id, None, failure.code)
        return SearchOutcome(search, search_request_id, response, None)

    tasks = [asyncio.create_task(run(search)) for search in searches]
    try:
        done, pending = await asyncio.wait(
            tasks, timeout=settings.search_batch_budget_seconds
        )
    except asyncio.CancelledError:
        finished = [
            task.result()
            for task in tasks
            if task.done() and not task.cancelled() and task.exception() is None
        ]
        await on_cancel(finished)
        raise
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if pending:
        logger.warning(
            "[WEB_SEARCH] request_id=%s unfinished=%d budget_seconds=%s"
            " code=BUDGET_EXCEEDED — batch budget ran out",
            request_id,
            len(pending),
            settings.search_batch_budget_seconds,
        )
    return [
        task.result()
        if task in done
        else SearchOutcome(
            search, search.request_id(request_id), None, "BUDGET_EXCEEDED"
        )
        for search, task in zip(searches, tasks)
    ]


def all_failed(codes: Counter, request_id: str, searches: int) -> ProviderFailure:
    code = codes.most_common(1)[0][0]
    logger.warning(
        "[WEB_SEARCH] request_id=%s searches=%d code=%s — every planned search failed",
        request_id,
        searches,
        code,
    )
    message = f"Search provider failed for all {searches} planned searches"
    if code in ACCOUNT_FAILURES:
        return ProviderFailure(code, message)
    return ProviderFailure("PROVIDER_FAILED", message, detail=code)
