from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal

RateSource = Literal["env", "default"]


@dataclass(frozen=True)
class SearchProviderProfile:
    tenant_id: str
    slug: str
    provider_type: str
    api_key: str = field(repr=False)
    base_url: str
    usd_per_credit: Decimal
    rate_source: RateSource
