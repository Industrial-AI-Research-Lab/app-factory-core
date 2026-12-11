from llm.providers.protocol import ProviderAdapter
from llm.providers.protocol import ProviderModel


class LiteLLMAdapter(ProviderAdapter):
    provider_type = "litellm"

    def normalize_base_url(self, profile):
        if not profile.base_url:
            raise ValueError("LiteLLM connections require base_url")
        return profile.base_url.rstrip("/")

    def parse_catalog(self, payload):
        if isinstance(payload, list):
            data = payload
        elif isinstance(payload, dict):
            data = payload.get("data", payload.get("models", []))
        else:
            data = []
        models = []
        for row in data or []:
            if not isinstance(row, dict) and hasattr(row, "model_dump"):
                row = row.model_dump()
            if not isinstance(row, dict):
                continue
            info = row.get("model_info") or row
            if not isinstance(info, dict):
                info = {}
            model_id = row.get("model_name") or row.get("id") or row.get("model")
            if not model_id:
                continue
            models.append(
                ProviderModel(
                    native_model_id=str(model_id),
                    name=row.get("model_name") or str(model_id),
                    capabilities=info.get("supported_parameters")
                    or info.get("capabilities"),
                    reasoning=(
                        info.get("reasoning")
                        if isinstance(info.get("reasoning"), dict)
                        else None
                    ),
                    context_length=self._integer(
                        info.get("max_input_tokens") or info.get("context_length")
                    ),
                    input_price=self._per_million(
                        self._first_value(info, "input_cost_per_token", "input_price")
                    ),
                    output_price=self._per_million(
                        self._first_value(info, "output_cost_per_token", "output_price")
                    ),
                )
            )
        return models

    @classmethod
    def _per_million(cls, value):
        from decimal import Decimal

        price = cls._price(value)
        if price is None:
            return None
        scaled = float(Decimal(str(price)) * Decimal("1000000"))
        return scaled if scaled < float("inf") else None

    @staticmethod
    def _first_value(data, *keys):
        return next((data[key] for key in keys if data.get(key) is not None), None)
