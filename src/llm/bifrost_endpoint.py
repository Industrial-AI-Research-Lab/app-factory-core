from __future__ import annotations

import os


def bifrost_endpoint_from_env() -> tuple[str, str]:
    return (
        os.getenv("BIFROST_URL", "http://localhost:8080/v1"),
        os.getenv("BIFROST_PROVIDER", "openrouter"),
    )


def effective_connection_endpoint(connection: dict) -> tuple[str | None, dict]:
    options = dict(connection.get("provider_options") or {})
    base_url = connection.get("base_url")
    if connection.get("type") == "bifrost" and connection.get("system_env_endpoint") is True:
        base_url, provider = bifrost_endpoint_from_env()
        options["provider"] = provider
    return base_url, options


def catalog_source(provider_type: str, base_url: str | None, options: dict) -> dict:
    return {
        "provider_type": provider_type,
        "base_url": base_url,
        "routing_provider": options.get("provider") if provider_type == "bifrost" else None,
    }


def connection_catalog_source(connection: dict) -> dict:
    base_url, options = effective_connection_endpoint(connection)
    source = catalog_source(connection["type"], base_url, options)
    if connection.get("system_env_endpoint") is True:
        source.pop("base_url", None)
    return source


def connection_catalog_source_is_current(connection: dict) -> bool:
    stored_source = connection.get("catalog_source")
    if not isinstance(stored_source, dict):
        return True
    current_source = connection_catalog_source(connection)
    if connection.get("system_env_endpoint") is True:
        return all(
            stored_source.get(field) == current_source.get(field)
            for field in ("provider_type", "routing_provider")
        )
    return stored_source == current_source
