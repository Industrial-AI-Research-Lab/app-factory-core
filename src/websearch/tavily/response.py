from __future__ import annotations

import hashlib
from typing import Annotated

import httpx
from pydantic import BaseModel, Field, StringConstraints, field_validator

from websearch.models import (
    MAX_SEARCH_SNIPPET_CHARS,
    MAX_SEARCH_TITLE_CHARS,
    MAX_SEARCH_URL_CHARS,
    SearchRequest,
    SearchResult,
)
from websearch.publication_dates import publication_date

MAX_PROVIDER_CONTENT_CHARS = 20_000
MAX_PROVIDER_PUBLISHED_DATE_CHARS = 128
MAX_PROVIDER_RESULTS = 20
ProviderTitle = Annotated[str, StringConstraints(max_length=MAX_SEARCH_TITLE_CHARS)]
ProviderUrl = Annotated[str, StringConstraints(max_length=MAX_SEARCH_URL_CHARS)]
ProviderContent = Annotated[
    str, StringConstraints(max_length=MAX_PROVIDER_CONTENT_CHARS)
]
ProviderPublishedDate = Annotated[
    str, StringConstraints(max_length=MAX_PROVIDER_PUBLISHED_DATE_CHARS)
]


class _ProviderResult(BaseModel):
    title: ProviderTitle
    url: ProviderUrl
    content: ProviderContent
    score: float = Field(allow_inf_nan=False)
    published_date: ProviderPublishedDate | None = None


class ProviderResponse(BaseModel):
    results: list[object] = Field(max_length=MAX_PROVIDER_RESULTS)
    request_id: str | None = None

    @field_validator("request_id", mode="before")
    @classmethod
    def request_id_is_log_safe(cls, value: object) -> object:
        if isinstance(value, str) and (
            not value.strip()
            or len(value) > 200
            or any(
                not character.isprintable() or character.isspace()
                for character in value
            )
        ):
            return None
        return value


def canonical_url(value: str) -> str:
    url = httpx.URL(value)
    if url.scheme not in {"http", "https"} or not url.host or url.userinfo:
        raise ValueError("provider URL must be absolute HTTP(S)")
    if url.path == "/":
        url = url.copy_with(path="/")
    return str(url.copy_with(fragment=None))


def _search_result(raw: object) -> SearchResult:
    if isinstance(raw, dict) and isinstance(raw.get("content"), str):
        raw = {**raw, "content": raw["content"][:MAX_PROVIDER_CONTENT_CHARS]}
    row = _ProviderResult.model_validate(raw)
    url = canonical_url(row.url)
    return SearchResult(
        source_id=hashlib.sha256(url.encode("utf-8")).hexdigest(),
        title=row.title,
        url=url,
        published_date=publication_date(row.published_date),
        score=row.score,
        snippet=row.content[:MAX_SEARCH_SNIPPET_CHARS],
    )


def provider_rows(
    provider: ProviderResponse, request: SearchRequest
) -> tuple[list[SearchResult], int]:
    """Returns the kept rows and how many malformed rows were skipped."""
    results = []
    skipped = 0
    for raw in provider.results:
        try:
            result = _search_result(raw)
        except (httpx.InvalidURL, TypeError, ValueError):
            skipped += 1
            continue
        results.append(result)
        if len(results) == request.max_results:
            break
    return results, skipped
