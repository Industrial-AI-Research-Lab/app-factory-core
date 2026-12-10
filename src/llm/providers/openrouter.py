import math

from llm.providers.protocol import ProviderAdapter
from llm.providers.protocol import ProviderModel


class OpenRouterAdapter(ProviderAdapter):
    provider_type = "openrouter"
    reasoning_field = "extra_body.reasoning"

    def normalize_base_url(self, profile):
        return super().normalize_base_url(profile) if profile.base_url else "https://openrouter.ai/api/v1"

    def parse_catalog(self, payload):
        return [
            ProviderModel(
                native_model_id=model.native_model_id,
                name=model.name,
                capabilities=model.capabilities,
                reasoning=model.reasoning,
                context_length=model.context_length,
                input_price=self._per_million(model.input_price),
                output_price=self._per_million(model.output_price),
            )
            for model in super().parse_catalog(payload)
        ]

    @staticmethod
    def _per_million(value):
        if value is None:
            return None
        scaled = value * 1_000_000
        return scaled if math.isfinite(scaled) else None
