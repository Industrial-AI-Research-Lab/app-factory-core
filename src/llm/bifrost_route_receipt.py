from collections.abc import Mapping


def route_receipt_from_headers(headers: Mapping[str, str]) -> dict | None:
    values = {str(key).lower(): str(value).strip() for key, value in headers.items()}
    provider = values.get("x-bifrost-routing-info-provider") or values.get("x-bifrost-provider")
    model = values.get("x-bifrost-routing-info-model") or values.get("x-bifrost-resolved-model")
    if not provider or not model:
        return None
    route = model if model.startswith(provider + "/") else provider + "/" + model
    fallback = values.get("x-bifrost-routing-info-is-fallback")
    return {
        "actual_route": route,
        "fallback_used": fallback.lower() == "true" if fallback is not None else None,
    }
