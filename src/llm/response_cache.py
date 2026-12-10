"""Gateway response cache: the per-connection opt-in and the per-call outcome.

A tenant enables the cache on a Bifrost connection with
``provider_options.response_cache = {"enabled": true, "ttl_seconds": 1800}``.
Bifrost's ``semantic_cache`` plugin then answers a repeated request with the
stored response instead of calling the model. Bifrost caches only requests
that carry a cache key, so without the opt-in nothing is cached.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional

OPTION = "response_cache"
_ALLOWED_FIELDS = frozenset({"enabled", "ttl_seconds"})


def validate_response_cache_option(value: Any) -> None:
    """Raise ValueError unless ``value`` is a well-formed ``response_cache`` option."""
    if not isinstance(value, dict):
        raise ValueError("response_cache must be an object")
    unknown = set(value) - _ALLOWED_FIELDS
    if unknown:
        raise ValueError(f"response_cache has unknown fields: {sorted(unknown)}")
    if not isinstance(value.get("enabled"), bool):
        raise ValueError("response_cache.enabled must be true or false")
    ttl = value.get("ttl_seconds")
    if ttl is not None and (isinstance(ttl, bool) or not isinstance(ttl, int) or ttl <= 0):
        raise ValueError("response_cache.ttl_seconds must be a positive integer")


def response_cache_policy(provider_options: Mapping[str, Any]) -> Optional[tuple[bool, Optional[int]]]:
    """``(enabled, ttl_seconds)`` from the connection options, or None when unset."""
    option = provider_options.get(OPTION)
    if not isinstance(option, Mapping):
        return None
    ttl = option.get("ttl_seconds")
    valid_ttl = isinstance(ttl, int) and not isinstance(ttl, bool) and ttl > 0
    return option.get("enabled") is True, ttl if valid_ttl else None


def response_cache_headers(tenant_id: str, provider_options: Mapping[str, Any]) -> dict[str, str]:
    """Bifrost request headers that turn the cache on for this tenant's calls."""
    policy = response_cache_policy(provider_options)
    if not policy or not policy[0]:
        return {}
    # The key partitions the gateway's cache: one tenant never receives another
    # tenant's stored answer, and the prefix keeps AppFactory apart from any other
    # client sharing the same gateway.
    headers = {"x-bf-cache-key": f"AppFactory:{tenant_id}"}
    if policy[1] is not None:
        headers["x-bf-cache-ttl"] = str(policy[1])
    return headers


def cache_outcome(payload: Any) -> Optional[dict[str, Any]]:
    """The gateway's cache verdict carried by a response, chunk or stream event.

    Bifrost reports it as ``extra_fields.cache_debug`` on the response body, on
    the final chunk of a streamed chat completion and on the terminal event of
    a streamed Responses call. None means the gateway did not look the call up.
    """
    extra = payload.get("extra_fields") if isinstance(payload, dict) else getattr(payload, "extra_fields", None)
    debug = extra.get("cache_debug") if isinstance(extra, dict) else None
    if not isinstance(debug, dict) or "cache_hit" not in debug:
        return None
    return {
        "hit": bool(debug.get("cache_hit")),
        "hit_type": debug.get("hit_type"),
        "cache_id": debug.get("cache_id"),
    }
