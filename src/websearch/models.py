from __future__ import annotations

import re
from datetime import date
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)
from pydantic_core import PydanticCustomError


def _without_ascii_controls(value: str) -> str:
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        raise ValueError("value must not contain ASCII control characters")
    return value


def _require_date_input(value: object) -> object:
    if type(value) is date:
        return value
    if not isinstance(value, str):
        raise PydanticCustomError("date_type", "date must be an ISO string")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise ValueError("date must use YYYY-MM-DD") from None
    if value != parsed.isoformat():
        raise ValueError("date must use YYYY-MM-DD")
    return parsed


MAX_SEARCH_QUERY_CHARS = 400
_QUOTED_PHRASE = re.compile(r'"[^"]*[^"\s][^"]*"')
SearchQuery = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True, min_length=1, max_length=MAX_SEARCH_QUERY_CHARS
    ),
    AfterValidator(_without_ascii_controls),
]
DomainFilter = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=253),
    AfterValidator(_without_ascii_controls),
]
DomainFilters = Annotated[list[DomainFilter], Field(max_length=20)]
ExactMatch = Annotated[
    bool,
    Field(
        strict=True,
        description=(
            "Only return results containing the query's quoted phrases verbatim. "
            "A query without a quoted phrase is searched as one exact phrase."
        ),
    ),
]
SearchResultCount = Annotated[int, Field(ge=1, le=20, strict=True)]
SearchDate = Annotated[date, BeforeValidator(_require_date_input)]
MAX_SEARCH_SNIPPET_CHARS = 2_000
MAX_SEARCH_TITLE_CHARS = 2_000
MAX_SEARCH_URL_CHARS = 8_192
MAX_EXTRACT_URLS = 20
RequestIdentifier = Annotated[str, StringConstraints(min_length=1, max_length=200)]
SourceIdentifier = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
SearchResultTitle = Annotated[str, StringConstraints(max_length=MAX_SEARCH_TITLE_CHARS)]
SearchResultUrl = Annotated[str, StringConstraints(max_length=MAX_SEARCH_URL_CHARS)]
SearchResultSnippet = Annotated[
    str, StringConstraints(max_length=MAX_SEARCH_SNIPPET_CHARS)
]
SearchDepth = Literal["basic", "advanced"]
SearchTopic = Literal["general", "news"]


class SearchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: SearchQuery
    topic: SearchTopic = "general"
    start_date: SearchDate | None = None
    end_date: SearchDate | None = None
    include_domains: DomainFilters = Field(default_factory=list)
    exclude_domains: DomainFilters = Field(default_factory=list)
    exact_match: ExactMatch = False
    search_depth: SearchDepth = "basic"
    max_results: SearchResultCount = 10

    @model_validator(mode="after")
    def dates_are_ordered(self) -> SearchRequest:
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("start_date must not be after end_date")
        return self

    @model_validator(mode="after")
    def domain_filters_are_unique(self) -> SearchRequest:
        domains = [
            domain.casefold()
            for domain in (*self.include_domains, *self.exclude_domains)
        ]
        if len(domains) != len(set(domains)):
            raise ValueError("domain filters must not contain duplicates")
        return self

    @model_validator(mode="after")
    def exact_match_query_is_sendable(self) -> SearchRequest:
        query = self.provider_query()
        if self.exact_match and (
            len(query) > MAX_SEARCH_QUERY_CHARS or not _QUOTED_PHRASE.search(query)
        ):
            raise ValueError("exact_match query must fit the provider as a phrase")
        return self

    def provider_query(self) -> str:
        # Tavily's exact_match only matches the phrases quoted inside the query,
        # so a query without a quoted phrase is sent as one phrase.
        if not self.exact_match or _QUOTED_PHRASE.search(self.query):
            return self.query
        return '"' + self.query.replace('"', "").strip() + '"'


class SearchResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_id: SourceIdentifier
    title: SearchResultTitle
    url: SearchResultUrl
    published_date: date | None
    score: float = Field(allow_inf_nan=False)
    snippet: SearchResultSnippet


class SearchResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: RequestIdentifier
    provider_request_id: RequestIdentifier | None
    results: list[SearchResult] = Field(max_length=20)


class ExtractRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    urls: list[SearchResultUrl] = Field(min_length=1, max_length=MAX_EXTRACT_URLS)
    extract_depth: SearchDepth = "advanced"

    @model_validator(mode="after")
    def urls_are_unique(self) -> ExtractRequest:
        if len(set(self.urls)) != len(self.urls):
            raise ValueError("urls must not contain duplicates")
        return self


class ExtractedPage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: SearchResultUrl
    title: SearchResultTitle
    published_date: str | None
    raw_content: str


class ExtractFailure(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: SearchResultUrl
    code: str
    detail: str | None = None


class ExtractResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: RequestIdentifier
    results: list[ExtractedPage]
    failed: list[ExtractFailure]
