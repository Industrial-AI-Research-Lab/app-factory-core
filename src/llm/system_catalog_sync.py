from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from llm.bifrost_endpoint import bifrost_endpoint_from_env
from llm.catalog_sync import _build_rows, _fetch_models, _safe_provider_error
from llm.connection_profile import ConnectionProfile
from config.bifrost_route_backfill import bind_legacy_model_routes
from llm.bifrost_catalog_probe import (
    _provider_from_model, _provider_probe_is_unsupported,
    provider_was_removed,
)


CATALOG_READER_GRACE = timedelta(minutes=5)
logger = logging.getLogger(__name__)


def _system_connection_config() -> tuple[str, str | None, str | None, dict]:
    use_bifrost = os.getenv("USE_BIFROST", "false").strip().lower() == "true"
    provider_type = "bifrost" if use_bifrost else "openai"
    api_key = os.getenv("BIFROST_VK") if use_bifrost else os.getenv("OPENAI_API_KEY")
    base_url, provider = bifrost_endpoint_from_env() if use_bifrost else (None, None)
    options = {"provider": provider} if use_bifrost else {}
    if use_bifrost and "BIFROST_FALLBACK_MODELS" in os.environ:
        raw_fallbacks = os.environ["BIFROST_FALLBACK_MODELS"].strip()
        options["fallback_models"] = [item.strip() for item in raw_fallbacks.split(",") if item.strip()]
    return provider_type, api_key, base_url, options


def _catalog_source(provider_type: str, base_url: str | None, options: dict) -> dict:
    return {
        "provider_type": provider_type,
        "base_url": base_url,
        "routing_provider": options.get("provider"),
    }


def _source_fingerprint(source: dict) -> str:
    return hashlib.sha256(json.dumps(source, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def system_catalog_source_fingerprint() -> str:
    provider_type, _, base_url, options = _system_connection_config()
    return _source_fingerprint(_catalog_source(provider_type, base_url, options))


def system_catalog_source_is_current(status: dict | None) -> bool:
    if not status:
        return False
    provider_type, _, base_url, options = _system_connection_config()
    source = _catalog_source(provider_type, base_url, options)
    return not _catalog_source_changed(
        status, source, _source_fingerprint(source),
        _legacy_source_fingerprint(provider_type, base_url, options),
    )


def _legacy_source_fingerprint(provider_type: str, base_url: str | None, options: dict) -> str:
    return hashlib.sha256(
        "\0".join((provider_type, base_url or "", repr(sorted(options.items())))).encode()
    ).hexdigest()


def _catalog_source_changed(
    previous: dict, source: dict, source_fingerprint: str, legacy_fingerprint: str,
) -> bool:
    previous_source = previous.get("catalog_source")
    if isinstance(previous_source, dict):
        return any(
            previous_source.get(field) != source.get(field)
            for field in ("provider_type", "routing_provider")
        )
    return previous.get("source_fingerprint") not in (source_fingerprint, legacy_fingerprint)


async def _probe_bifrost_provider(profile: ConnectionProfile, provider: str) -> list:
    return await _fetch_models(profile, provider_filter=provider)


async def sync_system_catalog(
    storage, *, fetch_models=None, probe_provider=None
) -> dict:
    provider_type, api_key, base_url, options = _system_connection_config()
    source = _catalog_source(provider_type, base_url, options)
    source_fingerprint = _source_fingerprint(source)
    legacy_fingerprint = _legacy_source_fingerprint(provider_type, base_url, options)
    info = storage.db.system_info
    previous = await info.find_one({"_id": "llm_system_catalog"}) or {}
    previous_source = previous.get("catalog_source") or {}
    legacy_routing_provider = (
        previous.get("legacy_routing_provider")
        or previous_source.get("routing_provider")
    )
    retired = list(previous.get("retired_catalog_generations") or [])
    old_rows = []
    old_generation = previous.get("active_catalog_generation")
    if not old_generation and not legacy_routing_provider:
        legacy_routing_provider = options.get("provider")
    source_changed = _catalog_source_changed(
        previous, source, source_fingerprint, legacy_fingerprint,
    )
    if old_generation:
        retired.append({"generation": old_generation, "retired_at": datetime.now(timezone.utc)})
    attempt_id, generation = str(uuid4()), str(uuid4())
    await info.update_one(
        {"_id": "llm_system_catalog"},
        {"$set": {
            "catalog_status": "syncing",
            "catalog_error": None,
            "sync_attempt_id": attempt_id,
            "catalog_stale": bool(old_generation and source_changed),
            "sync_source_fingerprint": source_fingerprint,
        }},
        upsert=True,
    )
    profile = ConnectionProfile(
        tenant_id="__system__",
        slug="system",
        provider_type=provider_type,
        base_url=base_url,
        api_key=api_key,
        provider_options=options,
    )
    system_connection = {
        "type": provider_type,
        "provider_options": options,
        "model_aliases": {},
        "manual_prices": {},
    }
    store = storage.tenant_llm_connection_store
    try:
        models = await (fetch_models or _fetch_models)(profile)
        retained_rows = []
        warnings = []
        failed_providers = set(getattr(models, "failed_providers", ())) if provider_type == "bifrost" else set()
        if provider_type == "bifrost" and old_generation and not source_changed:
            old_rows = await store.get_catalog_generation("__system__", "system", old_generation)
            previous_warnings = {
                item.get("provider"): item
                for item in previous.get("catalog_warnings") or []
                if isinstance(item, dict)
            }
            current_providers = {_provider_from_model(model) for model in models}
            healthy_providers = current_providers - failed_providers - {None}
            old_providers = {_provider_from_model(row) for row in old_rows}
            probe = probe_provider or (_probe_bifrost_provider if fetch_models is None else None)
            for missing_provider in sorted(old_providers - current_providers - failed_providers - {None}):
                if (probe is None or not healthy_providers) and not failed_providers:
                    continue
                try:
                    if probe is None:
                        raise RuntimeError("Bifrost provider verification is unavailable")
                    discovered = await probe(profile, missing_provider)
                    if missing_provider in getattr(discovered, "failed_providers", ()):
                        raise RuntimeError("Bifrost provider model listing was partial")
                    models.extend(
                        model for model in discovered
                        if _provider_from_model(model) == missing_provider
                    )
                except Exception as exc:
                    if _provider_probe_is_unsupported(exc):
                        if await provider_was_removed(profile, exc, healthy_providers, probe):
                            logger.info(
                                "[LLM_CATALOG] provider=%s action=remove reason=provider_not_configured",
                                missing_provider,
                            )
                            continue
                        raise RuntimeError(
                            "Bifrost provider-specific model verification is unavailable"
                        ) from exc
                    retained_rows.extend(
                        row for row in old_rows
                        if _provider_from_model(row) == missing_provider
                    )
                    warnings.append({
                        "provider": missing_provider,
                        "last_success_at": (
                            previous_warnings.get(missing_provider, {}).get("last_success_at")
                            or previous.get("catalog_updated_at")
                        ),
                        "error_type": type(exc).__name__,
                    })
            for failed_provider in sorted(failed_providers):
                models = [
                    model for model in models
                    if _provider_from_model(model) != failed_provider
                ]
                retained_rows.extend(
                    row for row in old_rows
                    if _provider_from_model(row) == failed_provider
                )
                warnings.append({
                    "provider": failed_provider,
                    "last_success_at": (
                        previous_warnings.get(failed_provider, {}).get("last_success_at")
                        or previous.get("catalog_updated_at")
                    ) if failed_provider in old_providers else None,
                    "error_type": "BifrostKeyStatusFailure",
                })
        elif failed_providers:
            models = [
                model for model in models
                if _provider_from_model(model) not in failed_providers
            ]
            warnings = [
                {"provider": provider, "last_success_at": None, "error_type": "BifrostKeyStatusFailure"}
                for provider in sorted(failed_providers)
            ]
        rows = await _build_rows(
            storage, system_connection, models, system_bifrost=provider_type == "bifrost"
        )
        rows.extend(retained_rows)
        if failed_providers and not rows:
            raise RuntimeError("Bifrost returned no usable models after provider failures")
        count = await store.write_staged_catalog("__system__", "system", generation, rows)
        result = await info.update_one(
            {
                "_id": "llm_system_catalog",
                "sync_attempt_id": attempt_id,
                **(
                    {
                        "legacy_model_routes": previous["legacy_model_routes"]
                        if "legacy_model_routes" in previous
                        else {"$exists": False},
                    }
                    if provider_type == "bifrost"
                    else {}
                ),
            },
            {
                "$set": {
                    "catalog_status": "ready",
                    "catalog_error": None,
                    "catalog_stale": False,
                    "active_catalog_generation": generation,
                    "catalog_updated_at": datetime.now(timezone.utc),
                    "catalog_model_count": count,
                    "catalog_warnings": warnings,
                    "retired_catalog_generations": retired,
                    "source_fingerprint": source_fingerprint,
                    "catalog_source": source,
                    **(
                        {
                            "legacy_routing_provider": legacy_routing_provider,
                            "legacy_model_routes": bind_legacy_model_routes(
                                previous.get("legacy_model_routes"),
                                rows,
                                legacy_routing_provider,
                                previous.get("known_routing_providers") or [],
                                old_rows,
                            ),
                        }
                        if provider_type == "bifrost"
                        else {}
                    ),
                },
                "$unset": {"sync_source_fingerprint": ""},
                **(
                    {
                        "$addToSet": {
                            "known_routing_providers": {
                                "$each": sorted(
                                    {
                                        _provider_from_model(row)
                                        for row in [*old_rows, *rows]
                                    }
                                    - {None, ""}
                                )
                            }
                        },
                    }
                    if provider_type == "bifrost"
                    else {}
                ),
            },
        )
        if not result.matched_count:
            await store.catalog.delete_many({
                "tenant_id": "__system__", "connection_slug": "system", "generation": generation,
            })
            return {"status": "stale", "published": False}
    except Exception as exc:
        await store.catalog.delete_many({
            "tenant_id": "__system__", "connection_slug": "system", "generation": generation,
        })
        await info.update_one(
            {"_id": "llm_system_catalog", "sync_attempt_id": attempt_id},
            {"$set": {
                "catalog_status": "error",
                "catalog_error": _safe_provider_error(exc, api_key),
                "catalog_stale": bool(
                    old_generation and source_changed
                ),
            }, "$unset": {"sync_source_fingerprint": ""}},
        )
        raise
    try:
        await _cleanup_retired_generations(storage, retired, generation)
    except Exception:
        logger.warning(
            "[LLM_CATALOG] tenant=__system__ connection=system action=cleanup status=error",
            exc_info=True,
        )
    return {
        "status": "ready", "published": True, "generation": generation,
        "model_count": count, "warnings": warnings,
    }


async def _cleanup_retired_generations(storage, retired: list[dict], active_generation: str) -> None:
    now = datetime.now(timezone.utc)
    for item in retired:
        retired_at = item.get("retired_at")
        if isinstance(retired_at, datetime) and retired_at.tzinfo is None:
            retired_at = retired_at.replace(tzinfo=timezone.utc)
        generation = item.get("generation")
        if (
            not isinstance(retired_at, datetime)
            or now - retired_at < CATALOG_READER_GRACE
            or generation == active_generation
        ):
            continue
        await storage.tenant_llm_connection_store.catalog.delete_many({
            "tenant_id": "__system__", "connection_slug": "system", "generation": generation,
        })
        await storage.db.system_info.update_one(
            {"_id": "llm_system_catalog", "active_catalog_generation": {"$ne": generation}},
            {"$pull": {"retired_catalog_generations": {
                "generation": generation, "retired_at": retired_at,
            }}},
        )
