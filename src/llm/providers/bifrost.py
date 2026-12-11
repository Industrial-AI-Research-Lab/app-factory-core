import math
from decimal import Decimal

from llm.providers.protocol import ProviderAdapter
from llm.response_cache import response_cache_headers


class BifrostAdapter(ProviderAdapter):
    provider_type = "bifrost"
    strips_authorization = True
    reasoning_field = "extra_body.reasoning"

    def request_headers(self, profile):
        return {
            **super().request_headers(profile),
            **response_cache_headers(profile.tenant_id, profile.provider_options),
        }

    def normalize_base_url(self, profile):
        return profile.base_url.rstrip("/") if profile.base_url else "http://localhost:8080/v1"

    def native_model_id(self, model_id: str, profile) -> str:
        if profile.catalog_row is not None and model_id == profile.catalog_row.get("native_model_id"):
            return model_id
        provider = str(profile.provider_options.get("provider", "openrouter"))
        prefix = provider + "/"
        return model_id if model_id.startswith(prefix) else prefix + model_id

    def _normalize_catalog_price(self, value, *, from_pricing):
        price = super()._normalize_catalog_price(value, from_pricing=from_pricing)
        if price is None or not from_pricing:
            return price
        per_million = float(Decimal(str(price)) * Decimal("1000000"))
        return per_million if math.isfinite(per_million) else None
