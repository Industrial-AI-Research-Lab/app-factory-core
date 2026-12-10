from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from schemas.tenant_llm_connections import (
    TenantLLMConnectionCreate,
    TenantLLMConnectionStatusUpdate,
)
from storage.tenant_llm_catalog_store import TenantLLMCatalogStoreMixin


CONFIGURATION_FIELDS = frozenset(
    {
        "type",
        "base_url",
        "api_key",
        "priority",
        "enabled",
        "model_aliases",
        "manual_prices",
        "provider_options",
    }
)
CONNECTION_FIELDS = CONFIGURATION_FIELDS | {
    "catalog_status",
    "catalog_error",
    "catalog_stale",
}
INTERNAL_PROVIDER_OPTION_KEYS = frozenset(
    {"legacy_key_source", "legacy_default_model", "system_env_endpoint"}
)


def catalog_source_changed(before: dict, after: dict) -> bool:
    if any(
        before.get(key) != after.get(key)
        for key in ("type", "base_url")
    ):
        return True
    if before.get("type") != "bifrost" or after.get("type") != "bifrost":
        return False
    # This provider prefixes native IDs, so a change invalidates saved rows.
    return str(before.get("provider_options", {}).get("provider", "openrouter")) != str(
        after.get("provider_options", {}).get("provider", "openrouter")
    )


class TenantLLMConnectionVersionConflict(RuntimeError):
    pass


class TenantLLMConnectionStore(TenantLLMCatalogStoreMixin):
    def __init__(self, connections, catalog):
        self.connections = connections
        self.catalog = catalog

    async def ensure_indexes(self) -> None:
        await self.connections.create_index(
            [("tenant_id", 1), ("slug", 1)],
            unique=True,
            name="tenant_slug_unique",
        )
        await self.connections.create_index(
            [("tenant_id", 1), ("enabled", 1), ("priority", 1), ("slug", 1)],
            name="tenant_connection_priority",
        )
        await self.catalog.create_index(
            [
                ("tenant_id", 1),
                ("connection_slug", 1),
                ("generation", 1),
                ("native_model_id", 1),
            ],
            unique=True,
            name="tenant_connection_generation_native_unique",
        )
        await self.catalog.create_index(
            [
                ("tenant_id", 1),
                ("connection_slug", 1),
                ("generation", 1),
                ("canonical_model_id", 1),
            ],
            name="tenant_connection_generation_canonical",
        )

    @staticmethod
    def _connection_id(tenant_id: str, slug: str) -> str:
        value = f"{tenant_id}\0{slug}".encode("utf-8")
        return hashlib.sha256(value).hexdigest()

    async def create_connection(self, tenant_id: str, slug: str, fields: dict) -> dict:
        payload = {**fields, "slug": slug}
        validated = TenantLLMConnectionCreate.model_validate(payload).model_dump(
            mode="json"
        )
        now = datetime.now(timezone.utc)
        normalized_slug = validated.pop("slug")
        doc = {
            "_id": self._connection_id(tenant_id, normalized_slug),
            "tenant_id": tenant_id,
            "slug": normalized_slug,
            **validated,
            "catalog_status": "idle",
            "catalog_error": None,
            "catalog_stale": False,
            "catalog_updated_at": None,
            "active_catalog_generation": None,
            "sync_attempt_id": None,
            "sync_generation": None,
            "system_env_endpoint": False,
            "version": 1,
            "created_at": now,
            "updated_at": now,
        }
        await self.connections.insert_one(doc)
        return doc

    async def get_connection(self, tenant_id: str, slug: str) -> dict | None:
        return await self.connections.find_one({"tenant_id": tenant_id, "slug": slug})

    async def list_connections(
        self, tenant_id: str, enabled: bool | None = None
    ) -> list[dict]:
        query = {"tenant_id": tenant_id}
        if enabled is not None:
            query["enabled"] = enabled
        cursor = self.connections.find(query)
        docs = await cursor.to_list(length=None)
        return sorted(
            docs, key=lambda item: (item.get("priority", 100), item.get("slug", ""))
        )

    @staticmethod
    def public_connection(connection: dict) -> dict:
        result = {
            key: value
            for key, value in connection.items()
            if key not in {"_id", "api_key", "system_env_endpoint"}
        }
        if connection.get("system_env_endpoint") is True:
            result.pop("base_url", None)
        result.pop("catalog_source", None)
        options = result.get("provider_options")
        if isinstance(options, dict):
            result["provider_options"] = {
                key: value
                for key, value in options.items()
                if key not in {"legacy_key_source", "legacy_default_model"}
            }
        key = connection.get("api_key")
        result["api_key_configured"] = bool(key)
        result["api_key_masked"] = "********" if key else None
        return result

    async def update_connection(
        self,
        tenant_id: str,
        slug: str,
        fields: dict,
        *,
        expected_version: int | None = None,
    ) -> dict | None:
        if not fields or fields.keys() - CONNECTION_FIELDS:
            raise ValueError(
                "connection update contains no fields or unsupported fields"
            )
        current = await self.get_connection(tenant_id, slug)
        if current is None:
            return None
        current_version = current.get("version", 1)
        if expected_version is not None and expected_version != current_version:
            raise TenantLLMConnectionVersionConflict(
                "connection configuration version is stale"
            )
        current_options = current.get("provider_options")
        internal_options = (
            {
                key: value
                for key, value in current_options.items()
                if key in INTERNAL_PROVIDER_OPTION_KEYS
            }
            if isinstance(current_options, dict)
            else {}
        )
        merged = {**current, **fields, "slug": slug}
        merged_options = merged.get("provider_options")
        if isinstance(merged_options, dict) and internal_options:
            merged["provider_options"] = {
                key: value
                for key, value in merged_options.items()
                if key not in INTERNAL_PROVIDER_OPTION_KEYS
            }
        validated = TenantLLMConnectionCreate.model_validate(
            {
                key: merged[key]
                for key in TenantLLMConnectionCreate.model_fields
                if key in merged
            },
            context={
                "allow_system_env_bifrost_endpoint": (
                    merged.get("system_env_endpoint") is True
                    and "base_url" not in fields
                )
            },
        ).model_dump(mode="json")
        if internal_options:
            validated["provider_options"] = {
                **internal_options,
                **validated["provider_options"],
            }
        status_input = {
            key: value
            for key, value in fields.items()
            if key in {"catalog_status", "catalog_error", "catalog_stale"}
        }
        status_updates = TenantLLMConnectionStatusUpdate.model_validate(
            status_input
        ).model_dump(exclude_unset=True)
        if (
            "catalog_status" in status_updates
            and status_updates["catalog_status"] is None
        ):
            raise ValueError("catalog_status cannot be null")
        changes_configuration = any(
            current.get(key) != validated.get(key)
            for key in CONFIGURATION_FIELDS
            if key in fields
        )
        next_version = current_version + int(changes_configuration)
        set_fields = {key: validated[key] for key in fields if key in validated}
        set_fields.update(status_updates)
        if catalog_source_changed(current, validated):
            set_fields["catalog_stale"] = True
        if "base_url" in fields:
            set_fields["system_env_endpoint"] = False
        set_fields.update(
            {"version": next_version, "updated_at": datetime.now(timezone.utc)}
        )
        result = await self.connections.update_one(
            {"_id": current["_id"], "version": current_version},
            {"$set": set_fields},
        )
        if not result.matched_count:
            raise TenantLLMConnectionVersionConflict("connection changed during update")
        return await self.connections.find_one({"_id": current["_id"]})

    async def delete_connection(self, tenant_id: str, slug: str) -> bool:
        connection = await self.get_connection(tenant_id, slug)
        if connection is None:
            return False
        generations = {
            generation
            for generation in (
                connection.get("active_catalog_generation"),
                connection.get("sync_generation"),
                *(
                    retired.get("generation")
                    for retired in (connection.get("retired_catalog_generations") or [])
                    if isinstance(retired, dict)
                ),
            )
            if generation
        }
        await self.connections.delete_many({"_id": connection["_id"]})
        if generations:
            await self.catalog.delete_many(
                {
                    "tenant_id": tenant_id,
                    "connection_slug": slug,
                    "generation": {"$in": list(generations)},
                }
            )
        return True
