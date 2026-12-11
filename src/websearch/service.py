from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import httpx

from websearch.artifacts import (
    EXTRACT_RESULTS_FILENAME,
    SEARCH_RESULTS_FILENAME,
    SearchOutcome,
    extract_results_document,
    search_results_document,
)
from websearch.batch import SearchPlanRequest, planned_searches
from websearch.errors import ProviderFailure, ProviderOutcomeUnknown
from websearch.extract_batch import (
    nothing_extracted,
    prepare_extract_urls,
    run_extracts,
)
from websearch.models import ExtractResponse, SearchRequest
from websearch.outcomes import BatchOutcome, SpendScope, spend_units
from websearch.profile import SearchProviderProfile
from websearch.provider import ZERO_CHARGE, Charge, WebSearchProvider
from websearch.resolver import resolve_search_provider
from websearch.search_batch import all_failed, run_searches
from websearch.settings import WebSearchSettings
from websearch.spend_recorder import SpendRecorder

__all__ = ["BatchOutcome", "SpendScope", "WebSearchService", "REQUESTED_AT_FORMAT"]

REQUESTED_AT_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
UNCONFIGURED = "SEARCH_PROVIDER_UNCONFIGURED"


def _default_client(timeout: float) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)


class WebSearchService:
    def __init__(
        self,
        storage: Any,
        blob_store: Any,
        *,
        settings: WebSearchSettings | None = None,
        resolver=resolve_search_provider,
        client_factory: Callable[[float], httpx.AsyncClient] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._storage = storage
        self._blobs = blob_store
        self._recorder = SpendRecorder(storage, blob_store)
        self._settings_error: str | None = None
        if settings is None:
            try:
                settings = WebSearchSettings.from_env()
            except ValueError as error:
                self._settings_error = str(error)
                settings = WebSearchSettings()
        self._settings = settings
        self._resolver = resolver
        self._client_factory = client_factory or _default_client
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def _preflight(self, *, needs_artifact_storage: bool) -> None:
        if self._settings_error is not None:
            raise ProviderFailure(UNCONFIGURED, self._settings_error)
        if getattr(self._storage, "spend_ledger_store", None) is None:
            raise ProviderFailure(UNCONFIGURED, "Spend ledger storage is not available")
        if needs_artifact_storage and not self._blobs.is_configured():
            raise ProviderFailure(
                "OBJECT_STORAGE_UNCONFIGURED",
                "Object storage for result artifacts is not configured",
            )

    def _requested_at(self, given: str | None) -> str:
        if given:
            return given
        return self._clock().astimezone(timezone.utc).strftime(REQUESTED_AT_FORMAT)

    async def _resolve(
        self, scope: SpendScope, client: httpx.AsyncClient
    ) -> tuple[SearchProviderProfile, WebSearchProvider]:
        return await self._resolver(
            self._storage, scope.tenant_id, client=client, settings=self._settings
        )

    async def search_plan(
        self,
        scope: SpendScope,
        plan_request: SearchPlanRequest,
        *,
        requested_at: str | None = None,
    ) -> BatchOutcome:
        self._preflight(needs_artifact_storage=True)
        request_id = uuid4().hex
        searches = planned_searches(plan_request)
        async with self._client_factory(
            self._settings.request_timeout_seconds
        ) as client:
            profile, provider = await self._resolve(scope, client)

            async def record_cancelled(finished: list[SearchOutcome]) -> None:
                ok = [item for item in finished if item.ok]
                if not ok:
                    return
                charge = _search_charge(provider, ok)
                try:
                    await self._recorder.record(
                        scope,
                        profile,
                        "web_search",
                        spend_units(searches_ok=len(ok), credits=charge.credits),
                        charge,
                        charge_op_id=request_id,
                        cancelled=True,
                    )
                except ProviderOutcomeUnknown:
                    pass

            outcomes = await run_searches(
                provider,
                searches,
                request_id,
                self._settings,
                on_cancel=record_cancelled,
            )
        failures = Counter(item.code for item in outcomes if not item.ok)
        failed = sum(failures.values())
        if failed == len(outcomes):
            raise all_failed(failures, request_id, len(searches))
        ok = [item for item in outcomes if item.ok]
        charge = _search_charge(provider, ok)
        stamp = self._requested_at(requested_at)
        return await self._recorder.finish(
            scope,
            profile,
            kind="web_search",
            filename=SEARCH_RESULTS_FILENAME,
            document=search_results_document(
                provider=provider.name,
                request_id=request_id,
                requested_at=stamp,
                charge=charge,
                outcomes=outcomes,
            ),
            units=spend_units(
                searches_ok=len(ok), searches_failed=failed, credits=charge.credits
            ),
            charge=charge,
            request_id=request_id,
            requested_at=stamp,
            stats={
                "searches": len(outcomes),
                "searches_ok": len(ok),
                "searches_failed": failed,
                "codes": dict(sorted(failures.items())),
            },
        )

    async def extract_pages(
        self,
        scope: SpendScope,
        urls: list[str],
        extract_depth: str,
        *,
        requested_at: str | None = None,
    ) -> BatchOutcome:
        self._preflight(needs_artifact_storage=True)
        urls = prepare_extract_urls(urls, extract_depth)
        request_id = uuid4().hex
        async with self._client_factory(
            self._settings.request_timeout_seconds
        ) as client:
            profile, provider = await self._resolve(scope, client)
            pages, failed = await run_extracts(
                provider, urls, extract_depth, request_id, self._settings
            )
        if not pages:
            raise nothing_extracted(request_id, failed)
        response = ExtractResponse(request_id=request_id, results=pages, failed=failed)
        charge = provider.tariff.charge_extract(extract_depth, response)
        codes = Counter(item.code for item in failed)
        stamp = self._requested_at(requested_at)
        return await self._recorder.finish(
            scope,
            profile,
            kind="web_extract",
            filename=EXTRACT_RESULTS_FILENAME,
            document=extract_results_document(
                provider=provider.name,
                request_id=request_id,
                requested_at=stamp,
                charge=charge,
                extract_depth=extract_depth,
                response=response,
            ),
            units=spend_units(
                urls_ok=len(pages), urls_failed=len(failed), credits=charge.credits
            ),
            charge=charge,
            request_id=request_id,
            requested_at=stamp,
            stats={
                "urls": len(urls),
                "urls_ok": len(pages),
                "urls_failed": len(failed),
                "codes": dict(sorted(codes.items())),
            },
        )

    async def search_once(self, scope: SpendScope, request: SearchRequest) -> dict:
        self._preflight(needs_artifact_storage=False)
        request_id = uuid4().hex
        async with self._client_factory(
            self._settings.request_timeout_seconds
        ) as client:
            profile, provider = await self._resolve(scope, client)
            response = await provider.search(request, request_id=request_id)
        charge = provider.tariff.charge_search(request, response)
        spend_recording = {"status": "recorded"}
        try:
            await self._recorder.record(
                scope,
                profile,
                "web_search",
                spend_units(searches_ok=1, credits=charge.credits),
                charge,
                charge_op_id=request_id,
            )
        except ProviderOutcomeUnknown:
            spend_recording = {
                "status": "unknown",
                "code": "SPEND_LEDGER_WRITE_UNCONFIRMED",
                "message": (
                    "The search succeeded and was charged, but saving its expense "
                    "could not be confirmed. Use these results; do not repeat the "
                    "search to repair accounting. Report the accounting warning."
                ),
            }
        return {
            "status": "success",
            "query": request.query,
            "provider": provider.name,
            "charge": charge.as_json(),
            "spend_recording": spend_recording,
            "results": [
                {
                    "title": row.title,
                    "url": row.url,
                    "snippet": row.snippet,
                    "published_date": (
                        row.published_date.isoformat() if row.published_date else None
                    ),
                }
                for row in response.results
            ],
        }


def _search_charge(provider: WebSearchProvider, ok: list[SearchOutcome]) -> Charge:
    return sum(
        (
            provider.tariff.charge_search(item.planned.request, item.response)
            for item in ok
        ),
        ZERO_CHARGE,
    )
