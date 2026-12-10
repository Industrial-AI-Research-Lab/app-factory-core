from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Mapping

from llm.connection_profile import ConnectionProfile


@dataclass(frozen=True)
class ProviderModel:
    native_model_id: str
    name: str | None = None
    capabilities: Mapping[str, Any] | None = None
    reasoning: Mapping[str, Any] | None = None
    context_length: int | None = None
    input_price: float | None = None
    output_price: float | None = None


class ProviderAdapter:
    provider_type = ""
    strips_authorization = False
    reasoning_field = "reasoning_effort"

    def normalize_base_url(self, profile: ConnectionProfile) -> str:
        if profile.base_url:
            return profile.base_url.rstrip("/")
        return "https://api.openai.com/v1"

    def request_headers(self, profile: ConnectionProfile) -> dict[str, str]:
        return {"x-bf-vk": profile.api_key} if self.strips_authorization and profile.api_key else {}

    def chat_reasoning(self, effort: str) -> tuple[str, Any]:
        if self.reasoning_field == "extra_body.reasoning":
            return "extra_body.reasoning", {"effort": effort}
        return self.reasoning_field, effort

    def parse_catalog(self, payload: Any) -> list[ProviderModel]:
        if isinstance(payload, list):
            data = payload
        elif isinstance(payload, dict):
            data = payload.get("data", [])
        else:
            data = getattr(payload, "data", [])
        models: list[ProviderModel] = []
        for raw in data or []:
            if not isinstance(raw, dict) and hasattr(raw, "model_dump"):
                raw = raw.model_dump()
            if isinstance(raw, dict):
                model_id = raw.get("id") or raw.get("model_name")
                name = raw.get("name") or model_id
                context = raw.get("context_length") or raw.get("max_input_tokens")
                caps = raw.get("capabilities") or raw.get("supported_parameters")
                reasoning = raw.get("reasoning") if isinstance(raw.get("reasoning"), dict) else None
                pricing = raw.get("pricing")
                if not isinstance(pricing, dict):
                    pricing = {}
                input_from_pricing = pricing.get("prompt") is not None
                output_from_pricing = pricing.get("completion") is not None
                raw_input_price = pricing.get("prompt") if input_from_pricing else raw.get("input_price")
                raw_output_price = pricing.get("completion") if output_from_pricing else raw.get("output_price")
                input_price = self._normalize_catalog_price(
                    raw_input_price, from_pricing=input_from_pricing
                )
                output_price = self._normalize_catalog_price(
                    raw_output_price, from_pricing=output_from_pricing
                )
            else:
                model_id = getattr(raw, "id", None)
                name = model_id
                context = None
                caps = None
                reasoning = None
                input_price = output_price = None
            if model_id:
                models.append(
                    ProviderModel(
                        str(model_id),
                        name,
                        caps,
                        reasoning,
                        self._integer(context),
                        input_price,
                        output_price,
                    )
                )
        return models

    @staticmethod
    def _price(value: Any) -> float | None:
        try:
            price = float(value)
            return price if math.isfinite(price) and price >= 0 else None
        except (TypeError, ValueError):
            return None

    def _normalize_catalog_price(
        self, value: Any, *, from_pricing: bool
    ) -> float | None:
        return self._price(value)

    @staticmethod
    def _integer(value: Any) -> int | None:
        if isinstance(value, bool):
            return None
        try:
            parsed = int(value)
            return parsed if parsed > 0 else None
        except (TypeError, ValueError):
            return None
