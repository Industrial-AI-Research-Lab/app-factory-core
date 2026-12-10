from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from schemas.tenant_llm_connections import TenantLLMCatalogRow


_UNSET_ACTIVE_GENERATION = object()


class TenantLLMCatalogStoreMixin:
    @staticmethod
    def _catalog_id(tenant_id: str, slug: str, generation: str, native_model_id: str) -> str:
        value = "\0".join((tenant_id, slug, generation, native_model_id)).encode("utf-8")
        return hashlib.sha256(value).hexdigest()

    async def begin_catalog_sync(
        self,
        tenant_id: str,
        slug: str,
        *,
        expected_version: int,
        expected_active_generation: str | None | object = _UNSET_ACTIVE_GENERATION,
    ) -> dict | None:
        attempt_id = str(uuid4())
        generation = str(uuid4())
        query = {"tenant_id": tenant_id, "slug": slug, "version": expected_version}
        if expected_active_generation is not _UNSET_ACTIVE_GENERATION:
            query["active_catalog_generation"] = expected_active_generation
        result = await self.connections.update_one(
            query,
            {"$set": {
                "catalog_status": "syncing",
                "catalog_error": None,
                "sync_attempt_id": attempt_id,
                "sync_generation": generation,
                "updated_at": datetime.now(timezone.utc),
            }},
        )
        if not result.matched_count:
            return None
        return {"attempt_id": attempt_id, "generation": generation, "version": expected_version}

    async def write_staged_catalog(
        self, tenant_id: str, slug: str, generation: str, rows: list[dict]
    ) -> int:
        written = 0
        for raw_row in rows:
            row = TenantLLMCatalogRow.model_validate(
                {**raw_row, "tenant_id": tenant_id, "connection_slug": slug, "generation": generation}
            ).model_dump(mode="python", exclude_none=False)
            row["_id"] = self._catalog_id(tenant_id, slug, generation, row["native_model_id"])
            row.setdefault("synced_at", datetime.now(timezone.utc))
            await self.catalog.replace_one({"_id": row["_id"]}, row, upsert=True)
            written += 1
        return written

    async def get_catalog_generation(
        self, tenant_id: str, slug: str, generation: str
    ) -> list[dict]:
        cursor = self.catalog.find(
            {"tenant_id": tenant_id, "connection_slug": slug, "generation": generation}
        )
        return await cursor.to_list(length=None)

    async def get_catalog_generation_matches(
        self, tenant_id: str, slug: str, generation: str, model_id: str
    ) -> list[dict]:
        cursor = self.catalog.find({
            "tenant_id": tenant_id,
            "connection_slug": slug,
            "generation": generation,
            "$or": [
                {"canonical_model_id": model_id},
                {"native_model_id": model_id},
            ],
        })
        return await cursor.to_list(length=None)

    async def get_active_catalog(self, tenant_id: str, slug: str) -> list[dict]:
        connection = await self.get_connection(tenant_id, slug)
        generation = connection.get("active_catalog_generation") if connection else None
        if not generation:
            return []
        return await self.get_catalog_generation(tenant_id, slug, generation)

    async def promote_catalog_generation(
        self,
        tenant_id: str,
        slug: str,
        *,
        generation: str,
        expected_version: int,
        attempt_id: str,
        expected_active_generation: str | None | object = _UNSET_ACTIVE_GENERATION,
        catalog_source: dict | None = None,
    ) -> bool:
        connection = await self.get_connection(tenant_id, slug)
        if connection is None:
            return False
        previous_generation = connection.get("active_catalog_generation")
        retired_generations = list(connection.get("retired_catalog_generations") or [])
        if previous_generation:
            retired_generations.append({
                "generation": previous_generation,
                "retired_at": datetime.now(timezone.utc),
            })
        query = {
            "tenant_id": tenant_id,
            "slug": slug,
            "version": expected_version,
            "sync_attempt_id": attempt_id,
            "sync_generation": generation,
            "active_catalog_generation": previous_generation,
        }
        if expected_active_generation is not _UNSET_ACTIVE_GENERATION:
            query["active_catalog_generation"] = expected_active_generation
        updates = {
            "active_catalog_generation": generation,
            "catalog_status": "ready",
            "catalog_error": None,
            "catalog_stale": False,
            "catalog_updated_at": datetime.now(timezone.utc),
            "retired_catalog_generations": retired_generations,
            "updated_at": datetime.now(timezone.utc),
        }
        if catalog_source is not None:
            updates["catalog_source"] = catalog_source
        result = await self.connections.update_one(
            query,
            {"$set": updates},
        )
        return bool(result.matched_count)

    async def record_catalog_error(
        self,
        tenant_id: str,
        slug: str,
        *,
        attempt_id: str,
        error: str,
        generation: str | None = None,
    ) -> bool:
        connection = await self.get_connection(tenant_id, slug)
        if connection is None:
            return False
        safe_error = str(error)
        api_key = connection.get("api_key")
        if api_key:
            safe_error = safe_error.replace(api_key, "[redacted]")
        query = {"tenant_id": tenant_id, "slug": slug, "sync_attempt_id": attempt_id}
        if generation is not None:
            query["sync_generation"] = generation
        result = await self.connections.update_one(
            query,
            {"$set": {
                "catalog_status": "error",
                "catalog_error": safe_error[:2000],
                "updated_at": datetime.now(timezone.utc),
            }},
        )
        return bool(result.matched_count)

    async def cleanup_catalog_generation(
        self,
        tenant_id: str,
        slug: str,
        generation: str,
        *,
        grace_period: timedelta,
    ) -> bool:
        if grace_period < timedelta(0):
            raise ValueError("catalog reader grace period cannot be negative")
        connection = await self.get_connection(tenant_id, slug)
        retired = next(
            (
                item
                for item in (connection or {}).get("retired_catalog_generations", [])
                if item.get("generation") == generation
            ),
            None,
        )
        retired_at = retired.get("retired_at") if retired else None
        if isinstance(retired_at, datetime) and retired_at.tzinfo is None:
            retired_at = retired_at.replace(tzinfo=timezone.utc)
        if (
            connection is None
            or connection.get("active_catalog_generation") == generation
            or not isinstance(retired_at, datetime)
            or datetime.now(timezone.utc) - retired_at < grace_period
        ):
            return False
        await self.catalog.delete_many(
            {"tenant_id": tenant_id, "connection_slug": slug, "generation": generation}
        )
        result = await self.connections.update_one(
            {
                "_id": connection["_id"],
                "active_catalog_generation": {"$ne": generation},
                "retired_catalog_generations": {
                    "$elemMatch": {"generation": generation, "retired_at": retired_at}
                },
            },
            {"$pull": {"retired_catalog_generations": {
                "generation": generation,
                "retired_at": retired_at,
            }}},
        )
        return bool(result.matched_count)
