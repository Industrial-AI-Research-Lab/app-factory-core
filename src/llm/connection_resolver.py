from __future__ import annotations

import os
from dataclasses import replace
from typing import Any

from llm.bifrost_endpoint import (
    bifrost_endpoint_from_env,
    connection_catalog_source_is_current,
    effective_connection_endpoint,
)
from llm.connection_profile import ConnectionProfile
from llm.selected_model_routes import SelectedModelRoute
from llm.tenant_endpoint_policy import tenant_connection_requires_public_endpoint


class ConnectionResolutionError(Exception):
    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


def _catalog_requires_passthrough(connection: dict) -> bool:
    return (
        connection.get("active_catalog_generation") is None
        or connection.get("catalog_stale")
        or not connection_catalog_source_is_current(connection)
    )


def _system_profile(
    tenant_id: str, fallback_models: tuple[str, ...] | None = None,
) -> ConnectionProfile:
    use_bifrost = os.getenv("USE_BIFROST", "false").lower() == "true"
    provider_type = "bifrost" if use_bifrost else "openai"
    if use_bifrost:
        base_url, provider = bifrost_endpoint_from_env()
        return ConnectionProfile(
            tenant_id=tenant_id,
            slug="system",
            provider_type=provider_type,
            base_url=base_url,
            api_key=os.getenv("BIFROST_VK"),
            provider_options={"provider": provider},
            fallback_models=(
                fallback_models if fallback_models is not None else _fallbacks_from_env()
            ),
        )
    return ConnectionProfile(
        tenant_id=tenant_id,
        slug="system",
        provider_type=provider_type,
        base_url=None,
        api_key=os.getenv("OPENAI_API_KEY"),
    )


def _fallbacks_from_env() -> tuple[str, ...] | None:
    if "BIFROST_FALLBACK_MODELS" not in os.environ:
        return None
    raw = os.environ["BIFROST_FALLBACK_MODELS"].strip()
    return tuple(item.strip() for item in raw.split(",") if item.strip()) if raw else ()


async def resolve_connection_profile(
    storage: Any,
    tenant_id: str,
    *,
    model_id: str | None = None,
    explicit_bifrost_key: str | None = None,
    pinned_connection_slug: str | None = None,
) -> tuple[ConnectionProfile, str | None, tuple[str, ...] | None]:
    settings = await storage.get_tenant_settings(tenant_id) if storage else None
    default_model = settings.get("default_model") if settings else None
    legacy_fallbacks = settings.get("fallback_models") if settings else None
    if isinstance(legacy_fallbacks, list):
        legacy_fallbacks = tuple(legacy_fallbacks)
    else:
        legacy_fallbacks = None

    store = getattr(storage, "tenant_llm_connection_store", None)
    connections = await store.list_connections(tenant_id, enabled=True) if store else []
    if pinned_connection_slug == "system":
        profile = _system_profile(tenant_id, legacy_fallbacks)
        if explicit_bifrost_key:
            if profile.provider_type != "bifrost":
                raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
            profile = ConnectionProfile(
                profile.tenant_id, profile.slug, profile.provider_type, profile.base_url,
                explicit_bifrost_key, profile.version, profile.provider_options, profile.fallback_models,
            )
        return await _resolve_system_model(storage, profile, model_id or default_model)

    if pinned_connection_slug and connections:
        pinned = await store.get_connection(tenant_id, pinned_connection_slug)
        if pinned is None or not pinned.get("enabled"):
            raise ConnectionResolutionError("connection_unavailable", "The project's LLM connection is disabled or missing")
        if explicit_bifrost_key and pinned.get("type") != "bifrost":
            raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
        requested_model = model_id or default_model
        rows = (
            await _connection_catalog_matches(store, pinned, requested_model)
            if not pinned.get("catalog_stale")
            and connection_catalog_source_is_current(pinned)
            else []
        )
        row = _select_catalog_row(rows, requested_model)
        if row:
            profile = _profile_from_connection(pinned, explicit_bifrost_key, catalog_row=row)
            return profile, row["native_model_id"], None
        if requested_model and _catalog_requires_passthrough(pinned):
            return _profile_from_connection(pinned, explicit_bifrost_key), requested_model, None
        if pinned.get("catalog_stale"):
            raise ConnectionResolutionError("connection_stale", "The project's LLM connection catalog is stale")
        raise ConnectionResolutionError("model_unavailable", "The project's LLM connection no longer maps the requested model")
    if not connections:
        if settings and settings.get("llm_provider") in ("openai", "bifrost"):
            legacy_source = settings.get("llm_provider")
            provider_type = "bifrost" if os.getenv("USE_BIFROST", "false").strip().lower() == "true" else "openai"
            if explicit_bifrost_key and provider_type != "bifrost":
                raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
            legacy_key = settings.get("openai_api_key") if legacy_source == "openai" else settings.get("bifrost_vk")
            if legacy_key or explicit_bifrost_key:
                profile = ConnectionProfile(
                    tenant_id,
                    f"legacy-{legacy_source}",
                    provider_type,
                    (
                        os.getenv("BIFROST_URL", "http://localhost:8080/v1")
                        if provider_type == "bifrost" else None
                    ),
                    explicit_bifrost_key or legacy_key,
                    provider_options=(
                        {
                            "provider": os.getenv("BIFROST_PROVIDER", "openrouter"),
                            **({"fallback_models": legacy_fallbacks} if legacy_fallbacks is not None else {}),
                            "legacy_key_source": legacy_source,
                            "legacy_default_model": default_model,
                        }
                        if provider_type == "bifrost" else {"legacy_key_source": legacy_source, "legacy_default_model": default_model}
                    ),
                    fallback_models=tuple(legacy_fallbacks) if legacy_fallbacks is not None else None,
                )
                if pinned_connection_slug and profile.slug != pinned_connection_slug:
                    raise ConnectionResolutionError("connection_unavailable", "The project's LLM connection changed")
                return profile, model_id or default_model, legacy_fallbacks
        profile = _system_profile(tenant_id, legacy_fallbacks)
        if pinned_connection_slug and pinned_connection_slug != profile.slug:
            raise ConnectionResolutionError("connection_unavailable", "The project's LLM connection is missing")
        if explicit_bifrost_key:
            if profile.provider_type != "bifrost":
                raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
            profile = ConnectionProfile(
                tenant_id=profile.tenant_id,
                slug=profile.slug,
                provider_type=profile.provider_type,
                base_url=profile.base_url,
                api_key=explicit_bifrost_key,
                version=profile.version,
                provider_options=profile.provider_options,
                fallback_models=profile.fallback_models,
            )
        return await _resolve_system_model(storage, profile, model_id or default_model)

    requested_model = model_id or default_model
    eligible_connections = [
        connection for connection in connections if not connection.get("catalog_stale")
    ]
    catalog_matches = []
    for connection in eligible_connections:
        if not connection_catalog_source_is_current(connection):
            continue
        rows = await _connection_catalog_matches(store, connection, requested_model)
        catalog_matches.extend(
            (connection, row) for row in _matching_catalog_rows(rows, requested_model)
        )

    if len(catalog_matches) > 1:
        # The picker collapses identical canonical IDs, but different ones
        # require an explicit choice instead of a guessed connection.
        canonical_model_ids = {
            row.get("canonical_model_id") for _, row in catalog_matches
        }
        connection_slugs = {
            connection.get("slug") for connection, _ in catalog_matches
        }
        if (
            len(canonical_model_ids) != 1
            or None in canonical_model_ids
            or len(connection_slugs) != len(catalog_matches)
        ):
            raise ConnectionResolutionError("ambiguous_model", "Multiple enabled connections map the requested model")
        catalog_matches = catalog_matches[:1]
    if catalog_matches:
        connection, row = catalog_matches[0]
        if explicit_bifrost_key and connection.get("type") != "bifrost":
            raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
        profile = _profile_from_connection(connection, explicit_bifrost_key, catalog_row=row)
        return profile, row["native_model_id"], None

    if requested_model:
        passthrough = next(
            (
                connection
                for connection in connections
                if _catalog_requires_passthrough(connection)
            ),
            None,
        )
        if passthrough:
            if explicit_bifrost_key and passthrough.get("type") != "bifrost":
                raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
            return _profile_from_connection(passthrough, explicit_bifrost_key), requested_model, None

    if not model_id and not default_model:
        if not eligible_connections:
            raise ConnectionResolutionError("connection_stale", "No enabled LLM connection has a fresh catalog")
        selected = eligible_connections[0]
        if explicit_bifrost_key and selected.get("type") != "bifrost":
            raise ConnectionResolutionError("incompatible_credential", "x-bf-vk requires a Bifrost connection")
        return _profile_from_connection(selected, explicit_bifrost_key), None, None

    raise ConnectionResolutionError("model_unavailable", "No enabled connection maps the requested model")


async def _resolve_system_model(storage, profile, requested_model):
    if requested_model and profile.provider_type == "bifrost":
        if not storage or not getattr(storage, "tenant_llm_connection_store", None):
            raise ConnectionResolutionError("model_unavailable", "System connection catalog is unavailable")
    if requested_model and getattr(storage, "tenant_llm_connection_store", None):
        status_doc = await storage.db.system_info.find_one({"_id": "llm_system_catalog"})
        generation = status_doc.get("active_catalog_generation") if status_doc else None
        if profile.provider_type == "bifrost" and not generation:
            raise ConnectionResolutionError("model_unavailable", "System connection catalog is unavailable")
        if generation:
            if profile.provider_type == "bifrost":
                from llm.system_catalog_sync import system_catalog_source_is_current

                if not system_catalog_source_is_current(status_doc):
                    raise ConnectionResolutionError(
                        "connection_stale", "System connection catalog belongs to another gateway"
                    )
            if status_doc.get("catalog_stale"):
                raise ConnectionResolutionError("connection_stale", "System connection catalog is stale")
            store = storage.tenant_llm_connection_store
            if (
                profile.provider_type != "bifrost"
                and "/" in requested_model
                and hasattr(store, "get_catalog_generation_matches")
            ):
                rows = await store.get_catalog_generation_matches(
                    "__system__", "system", generation, requested_model
                )
            else:
                rows = await store.get_catalog_generation("__system__", "system", generation)
            if profile.provider_type == "bifrost":
                bound_route = (status_doc.get("legacy_model_routes") or {}).get(
                    requested_model
                )
                lookup = (
                    requested_model
                    if isinstance(requested_model, SelectedModelRoute)
                    else (bound_route or requested_model)
                )
                exact = [
                    row
                    for row in rows
                    if lookup == row.get("native_model_id")
                    or (
                        not isinstance(requested_model, SelectedModelRoute)
                        and lookup == row.get("canonical_model_id")
                    )
                ]
                if (
                    not isinstance(requested_model, SelectedModelRoute)
                    and not bound_route
                    and "/" in requested_model
                ):
                    previous_route = (
                        (status_doc.get("legacy_routing_provider") or "")
                        + "/"
                        + requested_model
                    )
                    if exact and any(
                        row.get("native_model_id") == previous_route for row in rows
                    ):
                        raise ConnectionResolutionError(
                            "ambiguous_model",
                            "The saved model has no confirmed route binding",
                        )
                if len(exact) > 1:
                    raise ConnectionResolutionError("ambiguous_model", "Multiple system routes match the requested model")
                match = exact[0] if exact else None
                if (
                    match is None
                    and not bound_route
                    and not isinstance(requested_model, SelectedModelRoute)
                    and "/" not in requested_model
                ):
                    legacy_provider = status_doc.get("legacy_routing_provider")
                    if not legacy_provider:
                        raise ConnectionResolutionError("ambiguous_model", "The previous system route is unknown")
                    bound_route = (status_doc.get("legacy_model_routes") or {}).get(requested_model)
                    if bound_route:
                        legacy_matches = _matching_catalog_rows(rows, bound_route)
                    else:
                        legacy_matches = [
                            row for row in rows
                            if row.get("native_model_id", "").startswith(legacy_provider + "/")
                            and row["native_model_id"].rsplit("/", 1)[-1] == requested_model
                        ]
                    if len(legacy_matches) > 1:
                        raise ConnectionResolutionError("ambiguous_model", "The previous system route is ambiguous")
                    if legacy_matches:
                        match = legacy_matches[0]
                if (
                    match is None
                    and not bound_route
                    and not isinstance(requested_model, SelectedModelRoute)
                    and requested_model.count("/") == 1
                ):
                    from config.bifrost_route_backfill import pin_model

                    provider = status_doc.get("legacy_routing_provider")
                    if provider and requested_model.split("/", 1)[0] not in (
                        status_doc.get("known_routing_providers") or []
                    ):
                        target = pin_model(requested_model, provider, rows)
                        if target != requested_model:
                            legacy_matches = _matching_catalog_rows(rows, target)
                            if len(legacy_matches) > 1:
                                raise ConnectionResolutionError(
                                    "ambiguous_model",
                                    "The previous system route is ambiguous",
                                )
                            match = legacy_matches[0] if legacy_matches else None
            else:
                match = _select_catalog_row(rows, requested_model)
            if match:
                profile = replace(profile, catalog_row=match)
                return (
                    profile,
                    (
                        SelectedModelRoute(match["native_model_id"])
                        if profile.provider_type == "bifrost"
                        else match["native_model_id"]
                    ),
                    profile.fallback_models,
                )
            raise ConnectionResolutionError("model_unavailable", "System connection catalog has no matching model")
    return profile, requested_model, profile.fallback_models


def _matching_catalog_rows(rows: list[dict], requested_model: str | None) -> list[dict]:
    if not requested_model:
        return []
    exact_matches = [
        row for row in rows
        if requested_model in (row.get("canonical_model_id"), row.get("native_model_id"))
    ]
    if exact_matches or "/" in requested_model:
        return exact_matches
    return [
        row for row in rows
        if any(
            isinstance(candidate, str) and candidate.rsplit("/", 1)[-1] == requested_model
            for candidate in (row.get("canonical_model_id"), row.get("native_model_id"))
        )
    ]


async def _connection_catalog_matches(store, connection: dict, requested_model: str | None) -> list[dict]:
    generation = connection.get("active_catalog_generation")
    if (
        requested_model
        and "/" in requested_model
        and generation
        and hasattr(store, "get_catalog_generation_matches")
    ):
        return await store.get_catalog_generation_matches(
            connection["tenant_id"], connection["slug"], generation, requested_model
        )
    return await store.get_active_catalog(connection["tenant_id"], connection["slug"])


def _select_catalog_row(rows: list[dict], requested_model: str | None) -> dict | None:
    matches = _matching_catalog_rows(rows, requested_model)
    if len(matches) > 1:
        raise ConnectionResolutionError("ambiguous_model", "The connection catalog maps the requested model more than once")
    return matches[0] if matches else None


def _profile_from_connection(
    connection: dict,
    explicit_bifrost_key: str | None,
    *,
    catalog_row: dict | None = None,
) -> ConnectionProfile:
    provider = connection["type"]
    key = connection.get("api_key")
    if provider == "bifrost" and explicit_bifrost_key:
        key = explicit_bifrost_key
    base_url, options = effective_connection_endpoint(connection)
    return ConnectionProfile(
        tenant_id=connection["tenant_id"],
        slug=connection["slug"],
        provider_type=provider,
        base_url=base_url,
        api_key=key,
        version=int(connection.get("version", 0)),
        provider_options=options,
        fallback_models=(
            tuple(options["fallback_models"])
            if isinstance(options.get("fallback_models"), list)
            else None
            if "fallback_models" in options
            else ()
            if provider == "bifrost" and "legacy_key_source" not in options
            else None
        ),
        enforce_endpoint_policy=tenant_connection_requires_public_endpoint(connection),
        catalog_row=catalog_row,
    )
