from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

import httpx
from openai import AsyncOpenAI

from llm.bifrost_endpoint import connection_catalog_source, effective_connection_endpoint
from llm.catalog_settings import openrouter_catalog_enabled
from llm.connection_profile import ConnectionProfile
from llm.model_identity import resolve_model_identity
from llm.model_pricing import resolve_price
from llm.providers.registry import get_provider_adapter
from llm.tenant_endpoint_policy import (
    tenant_connection_requires_public_endpoint,
    tenant_http_client,
)

logger = logging.getLogger(__name__)
CATALOG_READER_GRACE = timedelta(minutes=5)


class FetchedModels(list):
    def __init__(self, models=(), *, failed_providers=()):
        super().__init__(models)
        self.failed_providers = frozenset(failed_providers)


async def _fetch_models(
    profile: ConnectionProfile, *, http_client_factory=None, provider_filter: str | None = None
) -> list:
    adapter = get_provider_adapter(profile.provider_type)
    headers = adapter.request_headers(profile)
    factory = http_client_factory or (
        tenant_http_client if profile.enforce_endpoint_policy else httpx.AsyncClient
    )
    http_client = factory(headers=headers or None, timeout=30.0)

    if profile.tenant_id != "__system__":

        async def strip_platform_context(request: httpx.Request) -> None:
            request.headers.pop("openai-organization", None)
            request.headers.pop("openai-project", None)

        http_client.event_hooks["request"].append(strip_platform_context)
        if not profile.api_key and not adapter.strips_authorization:

            async def strip_empty_connection_authorization(request: httpx.Request) -> None:
                request.headers.pop("authorization", None)

            http_client.event_hooks["request"].append(strip_empty_connection_authorization)
    if adapter.strips_authorization:

        async def strip_authorization(request: httpx.Request) -> None:
            request.headers.pop("authorization", None)

        http_client.event_hooks["request"].append(strip_authorization)
    client = AsyncOpenAI(
        api_key=("bifrost" if adapter.strips_authorization else profile.api_key or "connection-without-key"),
        base_url=adapter.normalize_base_url(profile),
        http_client=http_client,
        timeout=30.0,
    )
    try:
        if profile.provider_type == "litellm":
            try:
                return await _fetch_litellm_model_info(
                    profile, http_client_factory=factory
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code not in (401, 403, 404, 405):
                    raise
                logger.info(
                    "[LLM_CATALOG] provider=litellm status=%d — model info unavailable; using models endpoint",
                    exc.response.status_code,
                )
        extra_query = {"provider": provider_filter} if provider_filter else {}
        page = await client.models.list(extra_query=extra_query or None)
        models = []
        failed_providers = set()
        seen_cursors = set()
        while True:
            models.extend(adapter.parse_catalog(page.data))
            page_metadata = page.model_dump(mode="python")
            if profile.provider_type == "bifrost" and profile.slug == "system":
                for item in page_metadata.get("key_statuses") or []:
                    if not isinstance(item, dict):
                        continue
                    provider = item.get("provider")
                    status = item.get("status")
                    if isinstance(provider, str) and provider and status and status != "success":
                        failed_providers.add(provider)
            if not page_metadata.get("has_more"):
                return FetchedModels(models, failed_providers=failed_providers)
            cursor = page_metadata.get("last_id")
            if not cursor and page.data:
                cursor = getattr(page.data[-1], "id", None)
            if not cursor or cursor in seen_cursors:
                raise ValueError(
                    "provider catalog pagination returned an invalid cursor"
                )
            seen_cursors.add(cursor)
            page = await client.models.list(extra_query={**extra_query, "after": cursor})
    finally:
        await client.close()


async def _fetch_litellm_model_info(
    profile: ConnectionProfile, *, http_client_factory=None
) -> list:
    base_url = (profile.base_url or "").rstrip("/")
    if not base_url:
        raise ValueError("LiteLLM connection requires a base URL")
    info_url = (
        base_url[:-3] + "/model/info"
        if base_url.endswith("/v1")
        else base_url + "/model/info"
    )
    factory = http_client_factory or (
        tenant_http_client if profile.enforce_endpoint_policy else httpx.AsyncClient
    )
    async with factory(timeout=30.0) as client:
        headers = (
            {"Authorization": f"Bearer {profile.api_key}"}
            if profile.api_key
            else None
        )
        response = await client.get(info_url, headers=headers)
        response.raise_for_status()
        from llm.providers.litellm import LiteLLMAdapter

        return LiteLLMAdapter().parse_catalog(response.json())


async def _reference_models(storage) -> dict[str, dict]:
    if not openrouter_catalog_enabled():
        return {}
    document = await storage.db.system_info.find_one({"_id": "models_cache"})
    if not document:
        return {}
    return {
        str(model.get("id")): model
        for model in document.get("models", [])
        if isinstance(model, dict) and model.get("id")
    }


def _capabilities(value: Any) -> dict[str, bool | None]:
    if isinstance(value, dict):
        return {
            str(key): item if isinstance(item, bool) else None
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        parameters = {str(item) for item in value}
        return {
            "reasoning": bool(
                {"reasoning", "reasoning_effort"}.intersection(parameters)
            ),
            "tool_calling": "tools" in parameters or "tool_choice" in parameters,
            "vision": "image" in parameters or "vision" in parameters,
            "json_mode": "response_format" in parameters,
            "temperature": "temperature" in parameters,
        }
    return {}


def _reasoning(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    result = {
        key: value[key]
        for key in ("mandatory", "default_enabled", "supports_max_tokens")
        if isinstance(value.get(key), bool)
    }
    if "supported_efforts" in value:
        efforts = value["supported_efforts"]
        if efforts is None:
            result["supported_efforts"] = None
        elif isinstance(efforts, (list, tuple)):
            result["supported_efforts"] = list(
                dict.fromkeys(
                    effort.strip()
                    for effort in efforts
                    if isinstance(effort, str) and effort.strip()
                )
            )
    default_effort = value.get("default_effort")
    if isinstance(default_effort, str) and default_effort.strip():
        result["default_effort"] = default_effort.strip()
    return result or None


def _ensure_unique_canonical_models(rows: list[dict]) -> None:
    native_by_canonical: dict[str, str] = {}
    for row in rows:
        canonical_model_id = row.get("canonical_model_id")
        native_model_id = row.get("native_model_id")
        if not canonical_model_id:
            continue
        previous_native_model_id = native_by_canonical.setdefault(
            canonical_model_id, native_model_id
        )
        if previous_native_model_id != native_model_id:
            raise ValueError(
                f"canonical model '{canonical_model_id}' maps to multiple native models"
            )


async def _build_rows(
    storage, connection: dict, fetched: list[dict], *, system_bifrost: bool = False
) -> list[dict]:
    references = {} if system_bifrost else await _reference_models(storage)
    aliases = connection.get("model_aliases") or {}
    options = connection.get("provider_options") or {}
    reference_ids = list(references) if openrouter_catalog_enabled() else []
    rows = []
    for model in fetched:
        identity = resolve_model_identity(
            model.native_model_id,
            aliases=aliases,
            reference_model_ids=reference_ids,
            routing_prefix=options.get("provider")
            if connection["type"] == "bifrost"
            else None,
            provider_namespace="openai" if connection["type"] == "openai" else None,
            openrouter_reference_enabled=openrouter_catalog_enabled(),
        ) if not system_bifrost else None
        canonical_model_id = (
            model.native_model_id if system_bifrost else identity.canonical_model_id
        )
        reference = (
            references.get(canonical_model_id)
            if canonical_model_id
            else None
        )
        ref_input = reference.get("input_price") if reference else None
        ref_output = reference.get("output_price") if reference else None
        manual = connection.get("manual_prices", {}).get(model.native_model_id, {})
        input_price = resolve_price(
            manual_price=manual.get("input"),
            provider_price=model.input_price,
            openrouter_ref_price=ref_input,
            openrouter_reference_enabled=openrouter_catalog_enabled(),
        )
        output_price = resolve_price(
            manual_price=manual.get("output"),
            provider_price=model.output_price,
            openrouter_ref_price=ref_output,
            openrouter_reference_enabled=openrouter_catalog_enabled(),
        )
        rows.append(
            {
                "native_model_id": model.native_model_id,
                "canonical_model_id": canonical_model_id,
                "match_method": "auto" if system_bifrost else identity.match_method,
                "name": model.name,
                "capabilities": _capabilities(model.capabilities),
                "reasoning": _reasoning(model.reasoning),
                "context_length": model.context_length,
                "provider_input_price": model.input_price,
                "provider_output_price": model.output_price,
                "openrouter_ref_input_price": ref_input,
                "openrouter_ref_output_price": ref_output,
                "input_price": input_price.amount,
                "input_price_source": input_price.source,
                "output_price": output_price.amount,
                "output_price_source": output_price.source,
            }
        )
    _ensure_unique_canonical_models(rows)
    return rows


async def fetch_connection_catalog(
    storage, connection: dict, *, http_client_factory=None
) -> list[dict]:
    """Fetch normalized catalog rows without changing connection or catalog state."""
    base_url, provider_options = effective_connection_endpoint(connection)
    profile = ConnectionProfile(
        tenant_id=connection["tenant_id"],
        slug=connection["slug"],
        provider_type=connection["type"],
        base_url=base_url,
        api_key=connection.get("api_key"),
        version=connection.get("version", 1),
        provider_options=provider_options,
        enforce_endpoint_policy=tenant_connection_requires_public_endpoint(connection),
    )
    fetched = await _fetch_models(profile, http_client_factory=http_client_factory)
    return await _build_rows(
        storage,
        {**connection, "base_url": base_url, "provider_options": provider_options},
        fetched,
    )


async def sync_connection(
    storage, tenant_id: str, slug: str, *, http_client_factory=None
) -> dict:
    store = storage.tenant_llm_connection_store
    connection = await store.get_connection(tenant_id, slug)
    if connection is None:
        raise KeyError(slug)
    begun = await store.begin_catalog_sync(
        tenant_id, slug, expected_version=connection.get("version", 1)
    )
    if begun is None:
        return {"status": "stale", "published": False}
    try:
        rows = await fetch_connection_catalog(
            storage, connection, http_client_factory=http_client_factory
        )
        count = await store.write_staged_catalog(
            tenant_id, slug, begun["generation"], rows
        )
        promoted = await store.promote_catalog_generation(
            tenant_id,
            slug,
            generation=begun["generation"],
            expected_version=begun["version"],
            attempt_id=begun["attempt_id"],
            catalog_source=connection_catalog_source(connection),
        )
        if not promoted:
            await store.catalog.delete_many(
                {
                    "tenant_id": tenant_id,
                    "connection_slug": slug,
                    "generation": begun["generation"],
                }
            )
            await store.record_catalog_error(
                tenant_id,
                slug,
                attempt_id=begun["attempt_id"],
                generation=begun["generation"],
                error="Connection changed during catalog synchronization",
            )
            return {"status": "stale", "published": False, "staged_count": count}
    except Exception as exc:
        await store.catalog.delete_many(
            {
                "tenant_id": tenant_id,
                "connection_slug": slug,
                "generation": begun["generation"],
            }
        )
        await store.record_catalog_error(
            tenant_id,
            slug,
            attempt_id=begun["attempt_id"],
            generation=begun["generation"],
            error=_safe_provider_error(exc, connection.get("api_key")),
        )
        logger.warning(
            "[LLM_CATALOG] tenant_id=%s connection=%s attempt=%s provider=%s status=error type=%s",
            tenant_id,
            slug,
            begun["attempt_id"],
            connection["type"],
            type(exc).__name__,
        )
        raise
    for retired in connection.get("retired_catalog_generations", []):
        try:
            await store.cleanup_catalog_generation(
                tenant_id,
                slug,
                retired.get("generation"),
                grace_period=CATALOG_READER_GRACE,
            )
        except Exception:
            logger.warning(
                "[LLM_CATALOG] tenant_id=%s connection=%s generation=%s action=cleanup status=error",
                tenant_id,
                slug,
                retired.get("generation"),
                exc_info=True,
            )
    return {
        "status": "ready",
        "published": True,
        "generation": begun["generation"],
        "model_count": count,
    }


async def recalculate_active_prices(storage, tenant_id: str, slug: str) -> dict:
    store = storage.tenant_llm_connection_store
    connection = await store.get_connection(tenant_id, slug)
    if connection is None:
        raise KeyError(slug)
    active_generation = connection.get("active_catalog_generation")
    current_rows = await store.get_active_catalog(tenant_id, slug)
    if active_generation is None and not current_rows:
        connection_after_snapshot = await store.get_connection(tenant_id, slug)
        if (
            connection_after_snapshot is not None
            and connection_after_snapshot.get("active_catalog_generation") is None
        ):
            return {"status": "uninitialized", "published": False}
    begun = await store.begin_catalog_sync(
        tenant_id,
        slug,
        expected_version=connection.get("version", 1),
        expected_active_generation=active_generation,
    )
    if begun is None:
        return {"status": "stale", "published": False}
    try:
        aliases = connection.get("model_aliases") or {}
        references = await _reference_models(storage)
        provider_options = connection.get("provider_options") or {}
        rows = []
        for current in current_rows:
            identity = resolve_model_identity(
                current["native_model_id"],
                aliases=aliases,
                reference_model_ids=list(references)
                if openrouter_catalog_enabled()
                else [],
                routing_prefix=provider_options.get("provider")
                if connection["type"] == "bifrost"
                else None,
                provider_namespace="openai" if connection["type"] == "openai" else None,
                openrouter_reference_enabled=openrouter_catalog_enabled(),
            )
            ref = (
                references.get(identity.canonical_model_id)
                if identity.canonical_model_id
                else None
            )
            ref_input = (
                ref.get("input_price")
                if ref
                else current.get("openrouter_ref_input_price")
            )
            ref_output = (
                ref.get("output_price")
                if ref
                else current.get("openrouter_ref_output_price")
            )
            manual = connection.get("manual_prices", {}).get(
                current["native_model_id"], {}
            )
            input_price = resolve_price(
                manual_price=manual.get("input"),
                provider_price=current.get("provider_input_price"),
                openrouter_ref_price=ref_input,
                openrouter_reference_enabled=openrouter_catalog_enabled(),
            )
            output_price = resolve_price(
                manual_price=manual.get("output"),
                provider_price=current.get("provider_output_price"),
                openrouter_ref_price=ref_output,
                openrouter_reference_enabled=openrouter_catalog_enabled(),
            )
            rows.append(
                {
                    **current,
                    "canonical_model_id": identity.canonical_model_id,
                    "match_method": identity.match_method,
                    "openrouter_ref_input_price": ref_input,
                    "openrouter_ref_output_price": ref_output,
                    "input_price": input_price.amount,
                    "input_price_source": input_price.source,
                    "output_price": output_price.amount,
                    "output_price_source": output_price.source,
                }
            )
        _ensure_unique_canonical_models(rows)
        count = await store.write_staged_catalog(
            tenant_id, slug, begun["generation"], rows
        )
        promoted = await store.promote_catalog_generation(
            tenant_id,
            slug,
            generation=begun["generation"],
            expected_version=begun["version"],
            attempt_id=begun["attempt_id"],
            expected_active_generation=active_generation,
        )
        if not promoted:
            await store.catalog.delete_many(
                {
                    "tenant_id": tenant_id,
                    "connection_slug": slug,
                    "generation": begun["generation"],
                }
            )
            await store.record_catalog_error(
                tenant_id,
                slug,
                attempt_id=begun["attempt_id"],
                generation=begun["generation"],
                error="Connection changed during catalog recalculation",
            )
        return {
            "status": "ready" if promoted else "stale",
            "published": promoted,
            "model_count": count,
        }
    except Exception as exc:
        await store.catalog.delete_many(
            {
                "tenant_id": tenant_id,
                "connection_slug": slug,
                "generation": begun["generation"],
            }
        )
        await store.record_catalog_error(
            tenant_id,
            slug,
            attempt_id=begun["attempt_id"],
            generation=begun["generation"],
            error=f"{type(exc).__name__}: {exc}",
        )
        raise


def _safe_provider_error(error: Exception, api_key: str | None) -> str:
    message = str(error)
    if api_key:
        message = message.replace(api_key, "[redacted]")
    return f"{type(error).__name__}: {message}"[:2000]
