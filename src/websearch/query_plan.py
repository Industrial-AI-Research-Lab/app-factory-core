from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from datetime import date, timedelta
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from websearch.models import MAX_SEARCH_QUERY_CHARS, DomainFilters, SearchQuery

TimeSlices = Literal["none", "quarter", "month"]
Window = tuple[date | None, date | None]

QUARTER_DAYS = 92
MIN_QUARTER_SPLIT_DAYS = 120
# Each window is one paid search per query; past this many a long period gets
# wider windows instead of more of them.
MAX_TIME_SLICES = 16


def _near_equal(start: date, end: date, count: int) -> list[Window]:
    base, longer = divmod((end - start).days + 1, count)
    windows: list[Window] = []
    first = start
    for index in range(count):
        last = first + timedelta(days=base + (index < longer) - 1)
        windows.append((first, last))
        first = last + timedelta(days=1)
    return windows


def _quarters(start: date, end: date) -> list[Window]:
    days = (end - start).days + 1
    if days < MIN_QUARTER_SPLIT_DAYS:
        return [(start, end)]
    return _near_equal(start, end, min(-(-days // QUARTER_DAYS), MAX_TIME_SLICES))


def _months(start: date, end: date) -> list[Window]:
    windows: list[Window] = []
    first = start
    while first <= end:
        following = date(first.year + first.month // 12, first.month % 12 + 1, 1)
        last = min(end, following - timedelta(days=1))
        windows.append((first, last))
        first = following
    if len(windows) > MAX_TIME_SLICES:
        return _near_equal(start, end, MAX_TIME_SLICES)
    return windows


def time_windows(
    start: date | None, end: date | None, mode: TimeSlices
) -> list[Window]:
    if mode == "none" or start is None or end is None:
        return [(start, end)]
    return _quarters(start, end) if mode == "quarter" else _months(start, end)


MIN_PLAN_QUERIES = 6
MAX_PLAN_QUERIES = 24
QueryIdentifier = Annotated[str, StringConstraints(pattern=r"^q[0-9]{2}$")]
PlanLabel = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)
]
CatalogVersion = Annotated[str, StringConstraints(pattern=r"^[0-9]+\.[0-9]+\.[0-9]+$")]
_FITTING_PREFIX = re.compile(rf"(.{{0,{MAX_SEARCH_QUERY_CHARS}}})\s", re.DOTALL)


class PlannedQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: QueryIdentifier
    text: SearchQuery
    language: Literal["ru", "en"]
    topic: Literal["general", "news"] = "general"
    search_depth: Literal["basic", "advanced"] = "advanced"
    subtopic: PlanLabel
    domain_group: PlanLabel | None = None
    include_domains: DomainFilters = Field(default_factory=list)

    @model_validator(mode="after")
    def domains_are_unique(self) -> PlannedQuery:
        folded = [domain.casefold() for domain in self.include_domains]
        if len(folded) != len(set(folded)):
            raise ValueError("include_domains must not contain duplicates")
        return self


class QueryPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    catalog_version: CatalogVersion
    queries: list[PlannedQuery] = Field(
        min_length=MIN_PLAN_QUERIES, max_length=MAX_PLAN_QUERIES
    )
    time_slices: TimeSlices = "quarter"

    @model_validator(mode="after")
    def queries_are_unique(self) -> QueryPlan:
        identifiers = [query.id for query in self.queries]
        searches = [
            (
                query.text.casefold(),
                tuple(sorted(domain.casefold() for domain in query.include_domains)),
            )
            for query in self.queries
        ]
        if len(set(identifiers)) != len(identifiers):
            raise ValueError("query ids must be unique")
        if len(set(searches)) != len(searches):
            raise ValueError("query text and include_domains pairs must be unique")
        return self


# Not a PlannedQuery: a seed term is up to 400 characters, past the plan's
# 100-character subtopic, and its sNN id must not pass as an approved query.
class SeedQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    text: str
    language: Literal["ru", "en"]
    topic: Literal["news"] = "news"
    search_depth: Literal["advanced"] = "advanced"
    subtopic: str
    domain_group: None = None


def _fitted(text: str) -> str:
    if len(text) <= MAX_SEARCH_QUERY_CHARS:
        return text
    return _FITTING_PREFIX.match(text).group(1).rstrip()


def seed_queries(plan: QueryPlan, seed_terms: Sequence[str]) -> list[SeedQuery]:
    first = plan.queries[0]
    return [
        SeedQuery(
            id=f"s{number:02d}",
            text=_fitted(f"{term} {first.text}"),
            language=first.language,
            subtopic=term,
        )
        for number, term in enumerate(seed_terms, 1)
    ]


def _canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def query_plan_sha256(plan: QueryPlan | dict, seeds: Sequence[SeedQuery] = ()) -> str:
    parsed = plan if isinstance(plan, QueryPlan) else QueryPlan.model_validate(plan)
    canonical = parsed.model_dump(mode="json")
    if seeds:
        canonical["seed_queries"] = [seed.model_dump(mode="json") for seed in seeds]
    return hashlib.sha256(_canonical_json_bytes(canonical)).hexdigest()
