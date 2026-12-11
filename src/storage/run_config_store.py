from llm.selected_model_routes import bind_selected_model_routes, read_system_model_routes
from datetime import datetime
from typing import Any, Optional
import logging

from bson import ObjectId
from pymongo.errors import DuplicateKeyError, OperationFailure

from config.configuration_cow import (
    _apply_nested_configuration_updates,
    _merge_human_named_override,
    deep_merge_mapping,
)
from config.configuration_resolution import (
    SYSTEM_TENANT_ID,
    ResolvedConfiguration,
    agent_wire_name_from_doc,
    configuration_identity_name,
    configuration_recency_key,
    dedupe_tenant_configs_by_wire_name,
    find_newest_by_tenant_and_identity_name,
    resolve_by_tenant_and_name,
    resolve_configuration_storage_id_for_upsert,
)
from llm.agent_model_params import (
    AgentModelParamsValidationError,
    materialize_agent_model_params,
)
from llm.effective_agent_model_validation import (
    AgentModelParamsTarget,
    validate_effective_agent_model_params,
)

from schemas.configuration_schemas import (
    ENTITY_DESCRIPTION_FIELDS,
    RunConfigurationCreate,
    RunConfigurationResponse,
    RunConfigurationUpdate,
    sync_entity_descriptions_for_save,
)

logger = logging.getLogger(__name__)


def _dedupe_run_configs_by_name(
    docs: list[dict[str, Any]],
    tenant_id: str,
) -> list[dict[str, Any]]:
    by_name: dict[str, dict[str, Any]] = {}
    tenant = str(tenant_id or "").strip()
    for doc in docs:
        name = configuration_identity_name(doc)
        if not name:
            by_name[f"__anon__{doc.get('_id')}"] = doc
            continue
        existing = by_name.get(name)
        if existing is None:
            by_name[name] = doc
            continue
        owner = str(doc.get("tenant_id") or "").strip()
        existing_owner = str(existing.get("tenant_id") or "").strip()
        if owner == tenant and existing_owner != tenant:
            by_name[name] = doc
        elif owner == tenant and existing_owner == tenant:
            if configuration_recency_key(doc) >= configuration_recency_key(existing):
                by_name[name] = doc
    return list(by_name.values())


def _create_fields_over_system_twin(
    data: dict[str, Any],
    *,
    base: dict[str, Any],
) -> dict[str, Any]:
    # Empty models={} from UI + New must not wipe the cloned system fork; other
    # maps deep-merge so a Fallback-only Save keeps intent_classifier / …
    overlay: dict[str, Any] = {}
    for key, value in data.items():
        if key in {
            "_id",
            "id",
            "tenant_id",
            "name",
            "created_at",
            "updated_at",
            "created_by",
            "updated_by",
        }:
            continue
        if key in ENTITY_DESCRIPTION_FIELDS:
            if value is None or value == "":
                continue
            overlay[key] = value
            continue
        if key in ("models", "agent_configs", "plugins", "metadata"):
            if not value:
                continue
            if isinstance(value, dict):
                prior = base.get(key) if isinstance(base.get(key), dict) else {}
                overlay[key] = deep_merge_mapping(prior, value)
            else:
                overlay[key] = value
            continue
        if key == "approval_mode" and value is None:
            continue
        overlay[key] = value
    return overlay


class RunConfigStore:
    COLLECTION = "run_configurations"

    def __init__(self, storage_backend):
        self.storage = storage_backend
        self.db = None
        self.collection = None

    async def initialize(self):
        if self.storage is None or self.storage.db is None:
            return

        self.db = self.storage.db
        self.collection = self.db[self.COLLECTION]

        await self.collection.create_index("tenant_id")
        await self.collection.create_index("is_default")
        await self.collection.create_index("updated_at")
        await self._ensure_tenant_name_index()

    async def _ensure_tenant_name_index(self):
        """Collapse losing same-name twins, then upgrade non-unique index to unique.

        Newest-wins already defines the visible row; boot deletes the orphans so
        the ADR unique guard can take over. If collapse cannot finish (missing
        storage hooks), the non-unique index stays until the next boot.
        """
        self._ensure_collection()
        indexes = await self.collection.index_information()
        for index_name, info in indexes.items():
            keys = list(info.get("key") or [])
            if keys != [("tenant_id", 1), ("name", 1)]:
                continue
            if info.get("unique"):
                return
            if await self._has_tenant_name_duplicates():
                collapsed = await self._collapse_tenant_name_twins()
                if collapsed:
                    logger.info(
                        "[RUN_CONFIG] collapsed=%s — losing (tenant_id,name) twins "
                        "removed before unique upgrade",
                        collapsed,
                    )
                if await self._has_tenant_name_duplicates():
                    logger.warning(
                        "[RUN_CONFIG] non-unique (tenant_id,name) index present — "
                        "unique upgrade blocked until duplicates cleared"
                    )
                    return
            # Peer may have finished unique upgrade while we collapsed twins.
            if await self._tenant_name_index_is_unique():
                return
            try:
                # Re-read immediately before drop so we do not remove a peer's unique.
                fresh = await self.collection.index_information()
                fresh_info = fresh.get(index_name) or {}
                if list(fresh_info.get("key") or []) == [
                    ("tenant_id", 1),
                    ("name", 1),
                ] and fresh_info.get("unique"):
                    return
                if await self._tenant_name_index_is_unique():
                    return
                if index_name in fresh:
                    await self.collection.drop_index(index_name)
                await self.collection.create_index(
                    [("tenant_id", 1), ("name", 1)],
                    unique=True,
                )
                logger.info(
                    "[RUN_CONFIG] upgraded (tenant_id,name) index to unique after "
                    "duplicate cleanup"
                )
            except (DuplicateKeyError, OperationFailure) as exc:
                if await self._tenant_name_index_is_unique():
                    logger.info(
                        "[RUN_CONFIG] unique (tenant_id,name) already present after "
                        "peer upgrade — %s",
                        exc,
                    )
                    return
                logger.warning(
                    "[RUN_CONFIG] unique (tenant_id,name) upgrade failed — "
                    "restoring non-unique — %s",
                    exc,
                )
                if not await self._has_tenant_name_index():
                    await self.collection.create_index(
                        [("tenant_id", 1), ("name", 1)],
                        unique=False,
                    )
            return
        if await self._has_tenant_name_duplicates():
            await self._collapse_tenant_name_twins()
        if await self._tenant_name_index_is_unique():
            return
        try:
            await self.collection.create_index(
                [("tenant_id", 1), ("name", 1)],
                unique=True,
            )
        except (DuplicateKeyError, OperationFailure) as exc:
            if await self._tenant_name_index_is_unique():
                return
            logger.warning(
                "[RUN_CONFIG] unique (tenant_id,name) index blocked by duplicates — "
                "keeping non-unique — %s",
                exc,
            )
            if not await self._has_tenant_name_index():
                await self.collection.create_index(
                    [("tenant_id", 1), ("name", 1)], unique=False
                )

    async def _tenant_name_index_is_unique(self) -> bool:
        indexes = await self.collection.index_information()
        for info in indexes.values():
            keys = list(info.get("key") or [])
            if keys == [("tenant_id", 1), ("name", 1)] and info.get("unique"):
                return True
        return False

    async def _has_tenant_name_index(self) -> bool:
        indexes = await self.collection.index_information()
        for info in indexes.values():
            if list(info.get("key") or []) == [("tenant_id", 1), ("name", 1)]:
                return True
        return False

    async def _has_tenant_name_duplicates(self) -> bool:
        aggregate = getattr(self.collection, "aggregate", None)
        if aggregate is None:
            return True
        pipeline = [
            {"$match": {"name": {"$type": "string", "$ne": ""}}},
            {
                "$group": {
                    "_id": {
                        "tenant_id": "$tenant_id",
                        "name": {"$trim": {"input": "$name"}},
                    },
                    "count": {"$sum": 1},
                }
            },
            {"$match": {"count": {"$gt": 1}}},
            {"$limit": 1},
        ]
        cursor = aggregate(pipeline)
        if hasattr(cursor, "to_list"):
            rows = await cursor.to_list(length=1)
        else:
            rows = [doc async for doc in cursor]
        return bool(rows)

    async def _reassign_loser_pins(
        self,
        *,
        loser_id: str,
        winner_id: str,
        tenant_id: str | None,
    ) -> bool:
        """Migrate project pins loser→winner. False means do not delete the loser."""
        if self.storage is None or not hasattr(
            self.storage, "reassign_project_run_config_ids"
        ):
            logger.warning(
                "[RUN_CONFIG] loser=%s winner=%s — skip delete; reassign hook unavailable",
                loser_id,
                winner_id,
            )
            return False
        try:
            await self.storage.reassign_project_run_config_ids(
                from_run_config_id=loser_id,
                to_run_config_id=winner_id,
                tenant_id=tenant_id,
            )
            return True
        except Exception as exc:
            logger.warning(
                "[RUN_CONFIG] loser=%s winner=%s — pin reassign failed, skip delete: %s",
                loser_id,
                winner_id,
                exc,
            )
            return False

    async def _collapse_tenant_name_twins(self) -> int:
        """Delete losing same-(tenant,name) rows; keep newest-wins. Reassign pins."""
        self._ensure_collection()
        aggregate = getattr(self.collection, "aggregate", None)
        if aggregate is None:
            return 0
        pipeline = [
            {"$match": {"name": {"$type": "string", "$ne": ""}}},
            {
                "$group": {
                    "_id": {
                        "tenant_id": "$tenant_id",
                        "name": {"$trim": {"input": "$name"}},
                    },
                    "ids": {"$push": "$_id"},
                    "count": {"$sum": 1},
                }
            },
            {"$match": {"count": {"$gt": 1}}},
        ]
        cursor = aggregate(pipeline)
        if hasattr(cursor, "to_list"):
            groups = await cursor.to_list(length=500)
        else:
            groups = [doc async for doc in cursor]
        deleted = 0
        for group in groups or []:
            ids = [str(i) for i in (group.get("ids") or []) if i is not None]
            if len(ids) < 2:
                continue
            docs: list[dict[str, Any]] = []
            for config_id in ids:
                doc = await self._get_doc(config_id)
                if doc is not None:
                    docs.append(doc)
            if len(docs) < 2:
                continue
            winner = max(docs, key=configuration_recency_key)
            winner_id = str(winner.get("_id") or "")
            if not winner_id:
                continue
            for doc in docs:
                loser_id = str(doc.get("_id") or "")
                if not loser_id or loser_id == winner_id:
                    continue
                tid = str(doc.get("tenant_id") or "").strip() or None
                # System templates are pinned by tenant projects; filter by
                # __system__ would leave those pins on the deleted loser UUID.
                pin_tenant = None if tid == SYSTEM_TENANT_ID else tid
                if not await self._reassign_loser_pins(
                    loser_id=loser_id,
                    winner_id=winner_id,
                    tenant_id=pin_tenant,
                ):
                    continue
                await self.collection.delete_one({"_id": doc["_id"]})
                deleted += 1
                logger.warning(
                    "[RUN_CONFIG] collapsed twin loser=%s winner=%s tenant=%s name=%s",
                    loser_id,
                    winner_id,
                    tid,
                    configuration_identity_name(doc) or "",
                )
        return deleted

    async def _collapse_identity_twins_for_name(
        self, tenant_id: str, name: str
    ) -> Optional[dict[str, Any]]:
        """After a raced upsert, keep newest for (tenant, name) and drop losers."""
        tid = str(tenant_id or "").strip()
        identity = str(name or "").strip()
        if not tid or not identity:
            return None
        matched = await self._docs_matching_identity_name(
            {"tenant_id": tid},
            identity,
        )
        if len(matched) < 2:
            return matched[0] if matched else None
        winner = max(matched, key=configuration_recency_key)
        winner_id = str(winner.get("_id") or "")
        for doc in matched:
            loser_id = str(doc.get("_id") or "")
            if not loser_id or loser_id == winner_id:
                continue
            pin_tenant = None if tid == SYSTEM_TENANT_ID else tid
            if not await self._reassign_loser_pins(
                loser_id=loser_id,
                winner_id=winner_id,
                tenant_id=pin_tenant,
            ):
                continue
            await self.collection.delete_one({"_id": doc["_id"]})
            logger.warning(
                "[RUN_CONFIG] write-fence collapsed twin loser=%s winner=%s "
                "tenant=%s name=%s",
                loser_id,
                winner_id,
                tid,
                identity,
            )
        return winner

    def _ensure_collection(self):
        if self.collection is None:
            raise RuntimeError("RunConfigStore collection is not initialized")

    def _doc_to_response(
        self,
        doc: Optional[dict[str, Any]],
        *,
        identity_locked: bool | None = None,
    ) -> Optional[RunConfigurationResponse]:
        if not doc:
            return None

        tid = str(doc.get("tenant_id") or "").strip()
        locked = identity_locked
        if locked is None:
            locked = tid == SYSTEM_TENANT_ID

        normalized = {
            "_id": str(doc.get("_id")),
            "tenant_id": doc.get("tenant_id"),
            "name": doc.get("name"),
            "description": doc.get("description", ""),
            "short_description": doc.get("short_description"),
            "long_description": doc.get("long_description"),
            "models": doc.get("models", {}) or {},
            "agent_configs": doc.get("agent_configs") or None,
            "plugins": doc.get("plugins") or None,
            "is_default": False if doc.get("is_default") is None else bool(doc.get("is_default")),
            "approval_mode": doc.get("approval_mode"),
            "spend_limit_usd": doc.get("spend_limit_usd"),
            "metadata": doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {},
            "identity_locked": locked,
            "created_at": doc.get("created_at"),
            "updated_at": doc.get("updated_at"),
        }
        return RunConfigurationResponse.model_validate(normalized)

    async def _response_for_doc(
        self, doc: Optional[dict[str, Any]]
    ) -> Optional[RunConfigurationResponse]:
        if not doc:
            return None
        tid = str(doc.get("tenant_id") or "").strip()
        name = configuration_identity_name(doc) or ""
        locked = tid == SYSTEM_TENANT_ID
        if not locked and name:
            locked = await self.find_config_by_name(SYSTEM_TENANT_ID, name) is not None
        doc = await read_system_model_routes(self.storage, doc, tid)
        return self._doc_to_response(doc, identity_locked=locked)

    async def _get_doc(self, config_id: str) -> Optional[dict[str, Any]]:
        self._ensure_collection()
        doc = await self.collection.find_one({"_id": config_id})
        if not doc:
            try:
                doc = await self.collection.find_one({"_id": ObjectId(config_id)})
            except Exception:
                doc = None
        return doc

    async def find_config_by_name(
        self,
        tenant_id: str,
        name: str,
    ) -> Optional[dict[str, Any]]:
        self._ensure_collection()
        return await find_newest_by_tenant_and_identity_name(
            self.collection,
            tenant_id,
            name,
        )

    async def resolve_configuration(
        self,
        tenant_id: str,
        name: str,
    ) -> Optional[ResolvedConfiguration]:
        self._ensure_collection()
        from config.bifrost_route_backfill import inherited_configuration

        resolved = await resolve_by_tenant_and_name(self.collection, tenant_id, name)
        return await inherited_configuration(self.storage, resolved, tenant_id)

    async def get_effective_config_dict(
        self,
        config_id: str,
        *,
        tenant_id: str | None = None,
    ) -> Optional[dict[str, Any]]:
        doc = await self._get_doc(config_id)
        if not doc:
            return None
        requester = str(tenant_id or "").strip()
        if not requester:
            return doc
        owner = str(doc.get("tenant_id") or "").strip()
        identity = configuration_identity_name(doc)
        if owner and owner not in (SYSTEM_TENANT_ID, requester):
            logger.warning(
                "[RUN_CONFIG] config_id=%s owner=%s tenant_id=%s — "
                "refusing foreign tenant run configuration",
                config_id,
                owner,
                requester,
            )
            return None
        if owner == SYSTEM_TENANT_ID:
            from config.bifrost_route_backfill import inherited_document

            doc = await inherited_document(self.storage, doc, requester)
            if not identity:
                return doc
            resolved = await self.resolve_configuration(requester, identity)
            if resolved is not None and not resolved.inherited:
                logger.info(
                    "[RUN_CONFIG] config_id=%s tenant_id=%s name=%s — using tenant override %s",
                    config_id,
                    requester,
                    identity,
                    resolved.document.get("_id"),
                )
                return resolved.document
            return doc
        # Owned UUID may be a losing twin under newest-wins; rematch by name.
        if owner == requester and identity:
            newest = await self.find_config_by_name(requester, identity)
            if newest is not None:
                return newest
        return doc

    async def canonical_project_run_config_id(self, config_id: str) -> str:
        """Pin projects to the system twin id when the selection shadows a template.

        List/UI may hand an override UUID after CoW Save; storing that id breaks
        recover after DELETE override. System storage id keeps name-based resolve.
        Missing docs raise ``LookupError`` so create can 422 instead of persisting
        an orphan UUID that load can only turn into ``{}``.
        """
        storage_id = str(config_id or "").strip()
        if not storage_id:
            return storage_id
        doc = await self._get_doc(storage_id)
        if not doc:
            raise LookupError(f"Run configuration '{storage_id}' not found")
        tid = str(doc.get("tenant_id") or "").strip()
        name = configuration_identity_name(doc) or ""
        if tid == SYSTEM_TENANT_ID or not name:
            return str(doc.get("_id") or storage_id)
        system_twin = await self.find_config_by_name(SYSTEM_TENANT_ID, name)
        if system_twin is None:
            return str(doc.get("_id") or storage_id)
        return str(system_twin.get("_id") or storage_id)

    async def save_config_document(
        self,
        doc: dict[str, Any],
        *,
        request_updates: dict[str, Any] | None = None,
    ) -> RunConfigurationResponse:
        self._ensure_collection()
        storage_id = str(doc.get("_id") or "").strip()
        if not storage_id:
            raise ValueError("run configuration document requires _id")
        now = datetime.utcnow()
        tid = str(doc.get("tenant_id") or "").strip()
        name = configuration_identity_name(doc) or ""

        existing_by_id = await self._get_doc(storage_id)
        existing_by_name = (
            await self.find_config_by_name(tid, name) if tid and name else None
        )
        renaming = bool(
            existing_by_id is not None
            and name
            and (configuration_identity_name(existing_by_id) or "") != name
        )

        if request_updates is not None:
            doc = await bind_selected_model_routes(
                self.storage, doc, tid, selections=request_updates
            )
            if "metadata" in doc:
                request_updates = {**request_updates, "metadata": doc["metadata"]}
            set_fields: dict[str, Any] = {
                key: doc[key] for key in request_updates.keys() if key in doc
            }
            if ENTITY_DESCRIPTION_FIELDS & frozenset(request_updates.keys()):
                for field in ENTITY_DESCRIPTION_FIELDS:
                    if field in doc:
                        set_fields[field] = doc[field]
            if name:
                set_fields["name"] = name
            set_fields["updated_at"] = now

            if renaming and existing_by_id is not None:
                storage_id = str(existing_by_id["_id"])
                await self.validate_config_document(
                    {**existing_by_id, **set_fields, "_id": storage_id},
                    tenant_id=tid or existing_by_id.get("tenant_id"),
                )
                await self.collection.update_one(
                    {"_id": storage_id},
                    {"$set": set_fields},
                    upsert=False,
                )
                saved = await self._get_doc(storage_id)
                return await self._response_for_doc(saved)

            if existing_by_id is not None or existing_by_name is not None:
                # Collapse same-Name *tenant* twins onto newest-by-name so a PUT
                # that still holds a losing UUID cannot resurrect it. Root/system
                # in-place keeps the selected storage id (multiple system rows
                # with the same Name must not retarget each other).
                if (
                    existing_by_id is not None
                    and existing_by_name is not None
                    and str(existing_by_id.get("_id")) != str(existing_by_name.get("_id"))
                ):
                    id_owner = str(existing_by_id.get("tenant_id") or "").strip()
                    name_owner = str(existing_by_name.get("tenant_id") or "").strip()
                    if (
                        id_owner
                        and id_owner == name_owner
                        and id_owner != SYSTEM_TENANT_ID
                    ):
                        base = existing_by_name
                    else:
                        base = existing_by_id
                else:
                    base = (
                        existing_by_id
                        if existing_by_id is not None
                        else existing_by_name
                    )
                assert base is not None
                storage_id = str(base["_id"])
                # Nested maps from live base (first-CoW snapshot may lack tenant
                # keys). Descriptions stay from doc — route already synced short/
                # long; raw request_updates alone would leave them stale.
                recomputed = _apply_nested_configuration_updates(
                    base, request_updates
                )
                set_fields = {
                    key: recomputed[key]
                    for key in request_updates.keys()
                    if key in recomputed
                }
                if ENTITY_DESCRIPTION_FIELDS & frozenset(request_updates.keys()):
                    for field in ENTITY_DESCRIPTION_FIELDS:
                        if field in doc:
                            set_fields[field] = doc[field]
                if name:
                    set_fields["name"] = name
                set_fields["updated_at"] = now
                await self.validate_config_document(
                    {**base, **set_fields, "_id": storage_id},
                    tenant_id=tid or base.get("tenant_id"),
                )
                await self.collection.update_one(
                    {"_id": storage_id},
                    {"$set": set_fields},
                    upsert=False,
                )
                saved = await self._get_doc(storage_id)
                return await self._response_for_doc(saved)

            if tid and name:
                payload = dict(doc)
                payload["_id"] = storage_id
                payload.setdefault("created_at", now)
                payload["updated_at"] = now
                await self.validate_config_document(
                    payload,
                    tenant_id=payload.get("tenant_id"),
                )
                set_on_insert = {
                    key: value
                    for key, value in payload.items()
                    if key not in set_fields and key != "_id"
                }
                created_at = set_on_insert.pop("created_at", now)
                await self.collection.update_one(
                    {"tenant_id": tid, "name": name},
                    {
                        "$set": set_fields,
                        "$setOnInsert": {
                            **set_on_insert,
                            "_id": storage_id,
                            "created_at": created_at,
                        },
                    },
                    upsert=True,
                )
                saved = await self.find_config_by_name(tid, name)
                fenced = await self._collapse_identity_twins_for_name(tid, name)
                if fenced is not None:
                    saved = fenced
                return await self._response_for_doc(saved)

        payload = dict(doc)
        payload["_id"] = storage_id
        payload.setdefault("created_at", now)
        payload["updated_at"] = now
        await self.validate_config_document(
            payload,
            tenant_id=payload.get("tenant_id"),
        )
        if tid and name and not renaming and existing_by_name is not None:
            storage_id = str(existing_by_name["_id"])
            payload["_id"] = storage_id
            await self.collection.replace_one(
                {"_id": storage_id},
                payload,
                upsert=True,
            )
            saved = await self._get_doc(storage_id)
        elif tid and name and not renaming:
            set_doc = {key: value for key, value in payload.items() if key != "_id"}
            created_at = set_doc.pop("created_at", now)
            await self.collection.update_one(
                {"tenant_id": tid, "name": name},
                {
                    "$set": set_doc,
                    "$setOnInsert": {"_id": storage_id, "created_at": created_at},
                },
                upsert=True,
            )
            saved = await self.find_config_by_name(tid, name)
            fenced = await self._collapse_identity_twins_for_name(tid, name)
            if fenced is not None:
                saved = fenced
        else:
            await self.collection.replace_one({"_id": storage_id}, payload, upsert=True)
            saved = await self._get_doc(storage_id)
        return await self._response_for_doc(saved)

    async def _is_tenant_provisioned(self, tenant_id: str) -> bool:
        storage = self.storage
        if storage is None or not hasattr(storage, "get_tenant"):
            return False
        tenant = await storage.get_tenant(tenant_id)
        if not tenant:
            return False
        return (
            tenant.get("provisioning_status") == "completed"
            and tenant.get("provisioned_at") is not None
        )

    async def validate_config_document(
        self,
        doc: dict[str, Any],
        *,
        tenant_id: str | None,
    ) -> None:
        """Validate every agent affected by the effective run configuration."""
        raw_agent_configs = doc.get("agent_configs") or {}
        if not isinstance(raw_agent_configs, dict):
            return
        agent_configs: dict[str, dict[str, Any]] = {}
        for agent_id, override in raw_agent_configs.items():
            if hasattr(override, "model_dump"):
                override = override.model_dump(exclude_unset=True)
            if isinstance(override, dict):
                agent_configs[str(agent_id)] = override

        agents_by_id: dict[str, dict[str, Any]] = {}
        models = doc.get("models") or {}
        has_agent_fallback = isinstance(models, dict) and any(
            isinstance(models.get(key), str) and models[key].strip()
            for key in ("agent_default", "default")
        )
        if (
            has_agent_fallback
            and tenant_id
            and hasattr(self.storage, "get_agent_configurations")
        ):
            documents = await self.storage.get_agent_configurations(
                enabled_only=False,
                tenant_id=tenant_id,
            )
            for agent_doc in dedupe_tenant_configs_by_wire_name(
                documents,
                tenant_id,
                enabled_only=True,
            ):
                agent_id = agent_wire_name_from_doc(
                    agent_doc,
                    runtime_tenant_id=tenant_id,
                )
                if agent_id:
                    agents_by_id[agent_id] = agent_doc

        for agent_id in agent_configs:
            if agent_id in agents_by_id:
                continue
            agent_doc = await self.storage.get_agent_configuration(
                agent_id,
                tenant_id=tenant_id,
            )
            if not agent_doc:
                raise AgentModelParamsValidationError(
                    code="unknown_agent",
                    message=f"Unknown agent '{agent_id}' in run configuration",
                    field=f"agent_configs.{agent_id}",
                    context={"agent_id": agent_id},
                )
            agents_by_id[agent_id] = agent_doc

        targets: list[AgentModelParamsTarget] = []
        for agent_id, agent_doc in agents_by_id.items():
            base = materialize_agent_model_params(agent_doc)
            targets.append(
                AgentModelParamsTarget(
                    agent_id=agent_id,
                    model=base["model"],
                    temperature=base["temperature"],
                    reasoning_effort=base["reasoning_effort"],
                )
            )

        await validate_effective_agent_model_params(
            targets,
            run_config={
                "models": models,
                "agent_configs": agent_configs,
            },
            storage=self.storage,
            field_prefix="agent_configs",
            catalog_tenant_id=tenant_id,
        )

    async def list_configs(self, tenant_id: str | None = None) -> list[RunConfigurationResponse]:
        self._ensure_collection()

        if tenant_id is None:
            logger.info(
                "[RUN_CONFIG] tenant_id=None - listing all run configurations for root scope"
            )
            query: dict[str, Any] = {}
        else:
            logger.info(
                "[RUN_CONFIG] tenant_id=%s scope=inheritance",
                tenant_id,
            )
            query = {
                "$or": [
                    {"tenant_id": tenant_id},
                    {"tenant_id": SYSTEM_TENANT_ID},
                ]
            }

        cursor = self.collection.find(query).sort("updated_at", -1)
        # No silent page cap: CoW list must see every tenant/system pair so
        # override-over-system dedupe and identity_locked stay correct when
        # updated_at order would push older Name pairs past a fixed window.
        if hasattr(cursor, "__aiter__"):
            docs = [doc async for doc in cursor]
        else:
            docs = await cursor.to_list(length=100_000)
            if len(docs) >= 100_000:
                logger.warning(
                    "[RUN_CONFIG] list_configs hit safety cap tenant_id=%s",
                    tenant_id,
                )
        system_names = {
            configuration_identity_name(doc)
            for doc in docs
            if doc is not None
            and str(doc.get("tenant_id") or "").strip() == SYSTEM_TENANT_ID
            and configuration_identity_name(doc)
        }
        if tenant_id is not None:
            docs = _dedupe_run_configs_by_name(docs, tenant_id)
        responses: list[RunConfigurationResponse] = []
        for doc in docs:
            if doc is None:
                continue
            tid = str(doc.get("tenant_id") or "").strip()
            name = configuration_identity_name(doc) or ""
            locked = tid == SYSTEM_TENANT_ID or bool(name and name in system_names)
            from config.bifrost_route_backfill import inherited_document

            doc = await inherited_document(self.storage, doc, tenant_id)
            responses.append(self._doc_to_response(doc, identity_locked=locked))
        return responses

    async def get_config(self, config_id: str) -> Optional[RunConfigurationResponse]:
        return await self._response_for_doc(await self._get_doc(config_id))

    async def create_config(
        self,
        payload: RunConfigurationCreate,
        tenant_id: str | None = None,
        *,
        prefer_client_id: bool = False,
    ) -> RunConfigurationResponse:
        self._ensure_collection()

        now = datetime.utcnow()
        data = payload.model_dump(by_alias=True, exclude_none=True)
        # exclude_none drops omitted/null spend_limit; create contract is no limit,
        # not inherit — re-stamp so a same-name twin fork does not keep the budget.
        data["spend_limit_usd"] = payload.spend_limit_usd
        name = str(data.get("name") or "").strip()
        if not name:
            raise ValueError("run configuration name is required")
        tid = str(tenant_id or "").strip() or None

        client_id = str(data.get("_id") or data.get("id") or "").strip() or None
        if prefer_client_id and client_id:
            storage_id = client_id
        else:
            storage_id = resolve_configuration_storage_id_for_upsert(
                tenant_id=tid or SYSTEM_TENANT_ID,
                wire_name=name,
                existing_by_name=None,
                preassigned_id=None,
            )

        if tid:
            existing_by_name = await self.find_config_by_name(tid, name)
            if existing_by_name is not None:
                raise ValueError(
                    f"Run configuration with name '{name}' already exists for tenant '{tid}'"
                )

        system_twin = None
        if tid and tid != SYSTEM_TENANT_ID:
            system_twin = await self.find_config_by_name(SYSTEM_TENANT_ID, name)

        if system_twin is not None:
            from config.bifrost_route_backfill import inherited_document

            system_twin = await inherited_document(self.storage, system_twin, tid)
            base = {
                key: value
                for key, value in system_twin.items()
                if key
                not in {
                    "_id",
                    "tenant_id",
                    "created_at",
                    "updated_at",
                    "created_by",
                    "updated_by",
                }
            }
            doc = _merge_human_named_override(
                base,
                _create_fields_over_system_twin(data, base=base),
                storage_id=storage_id,
                tenant_id=tid,
                fallback_name=name,
            )
            doc["created_at"] = now
            doc["updated_at"] = now
        else:
            doc = {
                "_id": storage_id,
                "tenant_id": tid,
                "name": name,
                "description": data.get("description") or "",
                "short_description": data.get("short_description"),
                "long_description": data.get("long_description"),
                "models": data.get("models") or {},
                "agent_configs": data.get("agent_configs"),
                "plugins": data.get("plugins"),
                "is_default": data.get("is_default", False),
                "approval_mode": data.get("approval_mode"),
                "spend_limit_usd": data.get("spend_limit_usd"),
                "metadata": (
                    data.get("metadata") if isinstance(data.get("metadata"), dict) else {}
                ),
                "created_at": now,
                "updated_at": now,
            }
        sync_entity_descriptions_for_save(doc)

        doc = await bind_selected_model_routes(self.storage, doc, tid)
        await self.validate_config_document(doc, tenant_id=tid)
        if tid and name:
            # Identity upsert keyed on (tenant_id, name). Without unique, concurrent
            # first-writes can still insert twins; collapse losers after the write.
            # Conflict must not bump updated_at — that field drives newest-wins.
            set_on_insert = dict(doc)
            try:
                result = await self.collection.update_one(
                    {"tenant_id": tid, "name": name},
                    {"$setOnInsert": set_on_insert},
                    upsert=True,
                )
            except (TypeError, AttributeError):
                # Test doubles may only implement insert_one.
                await self.collection.insert_one(doc)
                return await self._response_for_doc(doc)
            except DuplicateKeyError as exc:
                raise ValueError(
                    f"Run configuration with name '{name}' already exists "
                    f"for tenant '{tid}'"
                ) from exc
            upserted_id = (
                getattr(result, "upserted_id", None) if result is not None else storage_id
            )
            if result is not None and upserted_id is None:
                raise ValueError(
                    f"Run configuration with name '{name}' already exists "
                    f"for tenant '{tid}'"
                )
            saved = await self.find_config_by_name(tid, name)
            if saved is None:
                saved = await self._get_doc(storage_id)
            fenced = await self._collapse_identity_twins_for_name(tid, name)
            if fenced is not None:
                saved = fenced
            return await self._response_for_doc(saved or doc)

        await self.collection.insert_one(doc)
        return await self._response_for_doc(doc)

    async def update_config(
        self,
        config_id: str,
        payload: RunConfigurationUpdate,
    ) -> Optional[RunConfigurationResponse]:
        doc = await self._get_doc(config_id)
        if not doc:
            return None

        update_data = payload.model_dump(exclude_unset=True)
        if not update_data:
            return await self._response_for_doc(doc)

        merged = await bind_selected_model_routes(
            self.storage,
            {**doc, **update_data},
            doc.get("tenant_id"),
            selections=update_data,
        )
        if "metadata" in merged:
            update_data["metadata"] = merged["metadata"]
        if ENTITY_DESCRIPTION_FIELDS & update_data.keys():
            sync_entity_descriptions_for_save(
                merged,
                touched=ENTITY_DESCRIPTION_FIELDS & frozenset(update_data.keys()),
                prior=doc,
            )
            for field in ENTITY_DESCRIPTION_FIELDS:
                update_data[field] = merged[field]

        await self.validate_config_document(
            merged,
            tenant_id=doc.get("tenant_id"),
        )
        update_data["updated_at"] = datetime.utcnow()

        await self.collection.update_one(
            {"_id": doc["_id"]},
            {"$set": update_data},
        )

        updated = await self._get_doc(str(doc["_id"]))
        return await self._response_for_doc(updated)

    async def delete_config(self, config_id: str) -> bool:
        self._ensure_collection()

        result = await self.collection.delete_one({"_id": config_id})
        if result.deleted_count > 0:
            return True

        try:
            result = await self.collection.delete_one({"_id": ObjectId(config_id)})
            return result.deleted_count > 0
        except Exception:
            return False

    async def list_overrides_by_name(self, name: str) -> list[dict[str, Any]]:
        self._ensure_collection()
        wire = str(name or "").strip()
        if not wire:
            return []
        return await self._docs_matching_identity_name(
            {"tenant_id": {"$ne": SYSTEM_TENANT_ID}},
            wire,
        )

    async def list_tenant_override_ids_by_name(
        self,
        *,
        tenant_id: str,
        name: str,
    ) -> list[str]:
        self._ensure_collection()
        tid = str(tenant_id or "").strip()
        wire = str(name or "").strip()
        if not tid or not wire or tid == SYSTEM_TENANT_ID:
            return []
        # Strip-equal so legacy padded Name rows still match identity_name.
        matched = await self._docs_matching_identity_name(
            {"tenant_id": tid},
            wire,
            projection={"_id": 1, "name": 1},
        )
        return [str(doc["_id"]) for doc in matched]

    async def _docs_matching_identity_name(
        self,
        query: dict[str, Any],
        wire: str,
        *,
        projection: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        # No silent page cap: DELETE system / delete-by-name must see every
        # strip-equal override even when the collection has many unrelated rows.
        cursor = (
            self.collection.find(query, projection)
            if projection is not None
            else self.collection.find(query)
        )
        if hasattr(cursor, "__aiter__"):
            raw = [doc async for doc in cursor]
        else:
            raw = await cursor.to_list(length=100_000)
            if len(raw) >= 100_000:
                logger.warning(
                    "[RUN_CONFIG] identity-name scan hit safety cap query=%s wire=%r",
                    query,
                    wire,
                )
        return [
            doc
            for doc in raw
            if isinstance(doc, dict)
            and doc.get("_id") is not None
            and str(doc.get("name") or "").strip() == wire
        ]

    async def delete_tenant_overrides_by_name(
        self,
        *,
        tenant_id: str,
        name: str,
    ) -> int:
        # Strip-equal match for legacy padded Name; exact name delete catches a
        # twin inserted after the list with the stripped wire.
        self._ensure_collection()
        tid = str(tenant_id or "").strip()
        wire = str(name or "").strip()
        if not tid or not wire or tid == SYSTEM_TENANT_ID:
            return 0
        matched_ids = await self.list_tenant_override_ids_by_name(
            tenant_id=tid,
            name=wire,
        )
        deleted = 0
        if matched_ids:
            result = await self.collection.delete_many({"_id": {"$in": matched_ids}})
            deleted += int(result.deleted_count or 0)
        result = await self.collection.delete_many({"tenant_id": tid, "name": wire})
        deleted += int(result.deleted_count or 0)
        return deleted
