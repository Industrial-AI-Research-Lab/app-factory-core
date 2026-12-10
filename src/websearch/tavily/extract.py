from __future__ import annotations

import logging
from typing import Iterable

import httpx

from websearch.errors import ProviderFailure
from websearch.models import MAX_SEARCH_TITLE_CHARS, ExtractedPage, ExtractFailure
from websearch.publication_dates import publication_date
from websearch.tavily.response import canonical_url

logger = logging.getLogger(__name__)
MAX_DATE_CHARS = 128
EXTRACT_FAILURE_CODES = frozenset(
    {
        "PROVIDER_FAILED",
        "PROVIDER_TIMEOUT",
        "PROVIDER_UNAVAILABLE",
        "PROVIDER_RESPONSE_INVALID",
        "PROVIDER_RESPONSE_TOO_LARGE",
        "BUDGET_EXCEEDED",
    }
)
_INVALID = "PROVIDER_RESPONSE_INVALID"


def _is_text(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        value.encode()
    except UnicodeEncodeError:
        return False
    return True


def _requested_url(row: object, requested: set[str]) -> str | None:
    if not isinstance(row, dict) or not _is_text(row.get("url")):
        return None
    try:
        url = canonical_url(row["url"])
    except (httpx.InvalidURL, TypeError, UnicodeError, ValueError):
        return None
    return url if url in requested else None


def _page(row: dict, url: str) -> ExtractedPage | ExtractFailure:
    title = row.get("title", "")
    published = row.get("published_date")
    if not _is_text(row.get("raw_content")) or not row["raw_content"]:
        return ExtractFailure(
            url=url, code=_INVALID, detail="raw_content is missing or empty"
        )
    if not _is_text(title) or not (published is None or _is_text(published)):
        return ExtractFailure(
            url=url, code=_INVALID, detail="title or published_date is not text"
        )
    if len(title) > MAX_SEARCH_TITLE_CHARS or (
        published is not None and len(published) > MAX_DATE_CHARS
    ):
        return ExtractFailure(
            url=url, code="PROVIDER_RESPONSE_TOO_LARGE", detail="title or date too long"
        )
    date = publication_date(published)
    return ExtractedPage(
        url=url,
        title=title,
        published_date=date.isoformat() if date else None,
        raw_content=row["raw_content"],
    )


def pages_from_provider(
    payload: dict, requested_urls: Iterable[str], *, request_id: str
) -> tuple[list[ExtractedPage], list[ExtractFailure]]:
    """A bad, repeated or missing row fails only its own URL; only a payload
    without result lists is rejected as a whole."""
    rows = payload.get("results")
    failed_rows = payload.get("failed_results", [])
    if not isinstance(rows, list) or not isinstance(failed_rows, list):
        raise ProviderFailure(_INVALID, "Extract provider returned an invalid response")
    requested = set(requested_urls)
    found: dict[str, list] = {url: [] for url in requested}
    ignored = 0
    for row in rows:
        url = _requested_url(row, requested)
        if url is None:
            ignored += 1
        else:
            found[url].append(_page(row, url))
    for row in failed_rows:
        url = _requested_url(row, requested)
        if url is None:
            ignored += 1
        else:
            found[url].append(ExtractFailure(url=url, code="PROVIDER_FAILED"))
    if ignored:
        logger.warning(
            "[WEB_EXTRACT] request_id=%s ignored_rows=%d — provider rows name no"
            " requested URL",
            request_id,
            ignored,
        )
    pages: list[ExtractedPage] = []
    failures: list[ExtractFailure] = []
    for url in sorted(found):
        outcomes = found[url]
        if len(outcomes) > 1:
            failures.append(
                ExtractFailure(
                    url=url, code=_INVALID, detail="provider returned more than one row"
                )
            )
        elif not outcomes:
            failures.append(
                ExtractFailure(
                    url=url,
                    code=_INVALID,
                    detail="provider returned no row for this URL",
                )
            )
        elif isinstance(outcomes[0], ExtractFailure):
            failures.append(outcomes[0])
        else:
            pages.append(outcomes[0])
    return pages, failures
