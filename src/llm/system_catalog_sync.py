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


async def sync_system_catalog(storage, *, fetch_models=None) -> dict:
    provider_type, api_key, base_url, options = _system_connection_config()
    source = _catalog_source(provider_type, base_url, options)
    source_fingerprint = _source_fingerprint(source)
    legacy_fingerprint = _legacy_source_fingerprint(provider_type, base_url, options)
    info = storage.db.system_info
    previous = await info.find_one({"_id": "llm_system_catalog"}) or {}
    retired = list(previous.get("retired_catalog_generations") or [])
    old_generation = previous.get("active_catalog_generation")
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
        rows = await _build_rows(storage, system_connection, models)
        count = await store.write_staged_catalog("__system__", "system", generation, rows)
        result = await info.update_one(
            {"_id": "llm_system_catalog", "sync_attempt_id": attempt_id},
            {"$set": {
                "catalog_status": "ready",
                "catalog_error": None,
                "catalog_stale": False,
                "active_catalog_generation": generation,
                "catalog_updated_at": datetime.now(timezone.utc),
                "catalog_model_count": count,
                "retired_catalog_generations": retired,
                "source_fingerprint": source_fingerprint,
                "catalog_source": source,
            }, "$unset": {"sync_source_fingerprint": ""}},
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
    return {"status": "ready", "published": True, "generation": generation, "model_count": count}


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
