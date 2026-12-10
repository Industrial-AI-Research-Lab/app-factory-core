from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Annotated

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)

from websearch.models import (
    DomainFilters,
    SearchDate,
    SearchQuery,
    SearchRequest,
    SourceIdentifier,
)
from websearch.query_plan import (
    PlannedQuery,
    QueryPlan,
    SeedQuery,
    query_plan_sha256,
    seed_queries,
    time_windows,
)

__all__ = [
    "MAX_DISCOVERY_CANDIDATES",
    "MAX_DISCOVERY_ROUNDS",
    "MAX_SEED_TERMS",
    "PLAN_MAX_RESULTS",
    "PlannedSearch",
    "QueryPlan",
    "SearchPlanRequest",
    "SeedQuery",
    "planned_searches",
    "query_plan_sha256",
    "seed_queries",
    "time_windows",
]

MAX_DISCOVERY_CANDIDATES = 400
MAX_SEED_TERMS = 30
MAX_DISCOVERY_ROUNDS = 3
PLAN_MAX_RESULTS = 20


def _none_as_empty(value: object) -> object:
    return [] if value is None else value


RoundNumber = Annotated[int, Field(ge=1, le=MAX_DISCOVERY_ROUNDS, strict=True)]
OptionalDomains = Annotated[DomainFilters, BeforeValidator(_none_as_empty)]
ExcludedSourceIds = Annotated[
    list[SourceIdentifier],
    Field(max_length=MAX_DISCOVERY_CANDIDATES),
    BeforeValidator(_none_as_empty),
]
SeedTerms = Annotated[
    list[SearchQuery],
    Field(max_length=MAX_SEED_TERMS),
    BeforeValidator(_none_as_empty),
]


def _folded(domains: Iterable[str]) -> list[str]:
    return [domain.casefold() for domain in domains]


class SearchPlanRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, validate_by_name=True, validate_by_alias=True
    )

    plan: QueryPlan = Field(alias="query_plan")
    start_date: SearchDate | None = None
    end_date: SearchDate | None = None
    include_domains: OptionalDomains = Field(default_factory=list)
    exclude_domains: OptionalDomains = Field(default_factory=list)
    exclude_source_ids: ExcludedSourceIds = Field(default_factory=list)
    seed_terms: SeedTerms = Field(default_factory=list)
    round: RoundNumber = 1

    @model_validator(mode="after")
    def period_is_ordered(self) -> SearchPlanRequest:
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("start_date must not be after end_date")
        return self

    @model_validator(mode="after")
    def seed_terms_fit_the_round(self) -> SearchPlanRequest:
        if self.round == 1 and self.seed_terms:
            raise ValueError("seed_terms are searched only in a round after the first")
        if self.round > 1 and not self.seed_terms:
            raise ValueError(
                "a round after the first searches only its seed_terms; send at least one"
            )
        return self

    @model_validator(mode="after")
    def domain_filters_agree(self) -> SearchPlanRequest:
        excluded = _folded(self.exclude_domains)
        if len(set(excluded)) != len(excluded):
            raise ValueError("exclude_domains must not contain duplicates")
        lists = [("include_domains", self.include_domains)] + [
            (f"query_plan.queries[{index}].include_domains", query.include_domains)
            for index, query in enumerate(self.plan.queries)
        ]
        for name, domains in lists:
            folded = _folded(domains)
            if len(set(folded)) != len(folded):
                raise ValueError(f"{name} must not contain duplicates")
            overlap = sorted(set(folded) & set(excluded))
            if overlap:
                raise ValueError(
                    f"{name} and exclude_domains share {', '.join(overlap)}"
                )
        return self

    def query_domains(self, index: int) -> list[str]:
        return list(self.plan.queries[index].include_domains or self.include_domains)


@dataclass(frozen=True)
class PlannedSearch:
    query_id: str
    slice_index: int
    request: SearchRequest

    def request_id(self, batch_id: str) -> str:
        return f"{batch_id}.{self.query_id}.{self.slice_index}"


def _search(
    request: SearchPlanRequest,
    query: PlannedQuery | SeedQuery,
    window: tuple[SearchDate | None, SearchDate | None],
    include_domains: list[str],
) -> SearchRequest:
    try:
        return SearchRequest(
            query=query.text,
            topic=query.topic,
            start_date=window[0],
            end_date=window[1],
            include_domains=include_domains,
            exclude_domains=list(request.exclude_domains),
            search_depth=query.search_depth,
            max_results=PLAN_MAX_RESULTS,
        )
    except ValidationError:
        raise ValueError(
            f"Planned query {query.id} cannot be sent to the provider"
        ) from None


def planned_searches(request: SearchPlanRequest) -> list[PlannedSearch]:
    """Round 1 searches the plan's queries; a later round searches only its
    seed queries, since the plan's rows were already screened in round 1."""
    if request.round > 1:
        return _seed_searches(request)
    windows = time_windows(
        request.start_date, request.end_date, request.plan.time_slices
    )
    searches = []
    for index, query in enumerate(request.plan.queries):
        for slice_index, window in enumerate(windows):
            search = _search(request, query, window, request.query_domains(index))
            searches.append(PlannedSearch(query.id, slice_index, search))
    return searches


def _seed_searches(request: SearchPlanRequest) -> list[PlannedSearch]:
    whole_period = (request.start_date, request.end_date)
    return [
        PlannedSearch(
            seed.id,
            0,
            _search(request, seed, whole_period, list(request.include_domains)),
        )
        for seed in seed_queries(request.plan, request.seed_terms)
    ]
