from __future__ import annotations

from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime


def _utc_date(moment: datetime) -> date:
    if moment.tzinfo is None:
        return moment.date()
    return moment.astimezone(timezone.utc).date()


def publication_date(value: str | None) -> date | None:
    """Reads an ISO date, ISO datetime or RFC 2822 date; an unreadable date is
    None, so a page with a garbled date is kept undated rather than rejected."""
    if value is None or not value.strip():
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        pass
    try:
        iso = value[:-1] + "+00:00" if value.endswith("Z") else value
        return _utc_date(datetime.fromisoformat(iso))
    # The UTC day of 0001-01-01T00:00+01:00 falls outside what date can hold.
    except (OverflowError, ValueError):
        pass
    try:
        return parsedate_to_datetime(value).date()
    except (TypeError, ValueError):
        return None
