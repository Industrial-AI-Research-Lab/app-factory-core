import json
import logging
from datetime import datetime, timezone
from typing import Any

from bson import ObjectId
from bson.errors import BSONError
from pymongo.errors import PyMongoError

logger = logging.getLogger(__name__)


# One identifier keeps one reference across results, so agents can tell that
# a fragment, a snapshot entry and a publication name the same source.
IDENTITY_FIELDS = frozenset(
    {"source_id", "source_ids", "fragment_id", "fragment_ids", "attachment_id"}
)


class ValueReferenceError(ValueError):
    def __init__(self, code: str, path: str = "$", detail: str | None = None):
        self.code = code
        self.path = path
        self.detail = detail
        logger.warning("[VALUE_REF] code=%s path=%s", code, path)
        super().__init__(f"{code} at {path}")


def _check_json(value: Any) -> None:
    if value is None or type(value) in (str, bool, int, float):
        return
    if isinstance(value, list):
        for item in value:
            _check_json(item)
        return
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        for item in value.values():
            _check_json(item)
        return
    raise ValueReferenceError("invalid_value")


class ValueReferenceStore:
    def __init__(self, storage, tenant_id: str, project_id: str, run_id: str):
        self.storage = storage
        self.scope = {
            "tenant_id": tenant_id,
            "project_id": project_id,
            "run_id": run_id,
        }
        for field, value in self.scope.items():
            if not isinstance(value, str) or not value.strip():
                raise ValueReferenceError("missing_scope", f"$.{field}")
        self.collection = storage.db.tool_values

    async def put(self, value: Any, provenance: dict | None = None) -> dict:
        try:
            _check_json(value)
            encoded = json.dumps(value, ensure_ascii=True, allow_nan=False)
        except (TypeError, ValueError, RecursionError):
            raise ValueReferenceError("invalid_value") from None
        if not isinstance(provenance, dict):
            raise ValueReferenceError("missing_provenance")
        anchor_query = {
            "project_id": self.scope["project_id"],
            "run_id": self.scope["run_id"],
        }
        anchor_id = provenance.get("anchor_message_id")
        call_id = provenance.get("tool_call_id")
        if isinstance(anchor_id, str) and anchor_id:
            anchor_query["id"] = anchor_id
        elif isinstance(call_id, str) and call_id:
            anchor_query.update({"type": "tool_call", "data.tool_call_id": call_id})
        else:
            raise ValueReferenceError("missing_provenance")
        try:
            # A caller that does not know its journal record gets the newest
            # call with the id: a provider may reuse one within a run.
            anchor = await self.storage.db.messages.find_one(
                anchor_query, sort=[("sequence", -1)]
            )
            if not anchor:
                raise ValueReferenceError("missing_provenance")
            if provenance.get("field") in IDENTITY_FIELDS:
                reused = await self._identity_reference(encoded)
                if reused is not None:
                    return reused
            # created_at ties within a clock tick; an ObjectId string grows with
            # every value one process captures, so the newest record is defined.
            document = {
                "_id": str(ObjectId()),
                **self.scope,
                "value_json": encoded,
                "provenance": dict(provenance),
                "anchor_message_id": anchor["id"],
                "created_at": datetime.now(timezone.utc),
            }
            await self.collection.insert_one(document)
        except (PyMongoError, BSONError):
            raise ValueReferenceError("reference_storage_failed") from None
        logger.info(
            "[VALUE_REF] project=%s run=%s — captured value",
            self.scope["project_id"],
            self.scope["run_id"],
        )
        return {"$value_ref": document["_id"]}

    async def _identity_reference(self, encoded: str) -> dict | None:
        cursor = self.collection.find(
            {
                **self.scope,
                "value_json": encoded,
                "provenance.field": {"$in": sorted(IDENTITY_FIELDS)},
            },
            {"_id": 1, "anchor_message_id": 1},
        ).sort([("created_at", 1), ("_id", 1)])
        while rows := await cursor.to_list(length=100):
            live = await self._live_anchor_ids(rows)
            for row in rows:
                if row.get("anchor_message_id") in live:
                    return {"$value_ref": row["_id"]}
        return None

    async def get_record(self, reference_id: str, *, path: str = "$") -> dict:
        if not isinstance(reference_id, str) or not reference_id:
            raise ValueReferenceError("invalid_reference", path)
        try:
            record = await self.collection.find_one({"_id": reference_id, **self.scope})
            if record is None:
                raise ValueReferenceError("unknown_reference", path)
            anchor_id = record.get("anchor_message_id")
            if not isinstance(anchor_id, str) or not anchor_id:
                raise ValueReferenceError("invalid_stored_value", path)
            anchor = await self.storage.db.messages.find_one(
                {
                    "id": anchor_id,
                    "project_id": self.scope["project_id"],
                    "run_id": self.scope["run_id"],
                }
            )
        except (PyMongoError, BSONError):
            raise ValueReferenceError("reference_storage_failed", path) from None
        if anchor is None:
            raise ValueReferenceError("discarded_reference", path)
        return self._decoded(record, path)

    @staticmethod
    def _decoded(record: dict, path: str) -> dict:
        try:
            value = json.loads(record["value_json"])
        except (KeyError, TypeError, ValueError):
            raise ValueReferenceError("invalid_stored_value", path) from None
        return {key: item for key, item in record.items() if key != "value_json"} | {
            "value": value
        }

    async def live_rows(self, rows: list[dict]) -> list[dict]:
        """The records among `rows` (full documents, in the given order) whose
        call survived every revert, decoded as get_record returns them."""
        try:
            live = await self._live_anchor_ids(rows)
        except (PyMongoError, BSONError):
            raise ValueReferenceError("reference_storage_failed") from None
        return [
            self._decoded(row, "$")
            for row in rows
            if row.get("anchor_message_id") in live
        ]

    async def live_ids(self, provenance: dict, limit: int) -> list[str]:
        """Oldest first, skipping values whose call a revert discarded;
        `provenance` matches provenance keys exactly or by a Mongo operator."""
        query = {
            **self.scope,
            **{f"provenance.{key}": value for key, value in provenance.items()},
        }
        ids: list[str] = []
        try:
            cursor = self.collection.find(
                query, {"_id": 1, "anchor_message_id": 1}
            ).sort([("created_at", 1), ("_id", 1)])
            while len(ids) < limit:
                rows = await cursor.to_list(length=limit)
                if not rows:
                    break
                live = await self._live_anchor_ids(rows)
                ids += [
                    row["_id"] for row in rows if row.get("anchor_message_id") in live
                ]
        except (PyMongoError, BSONError):
            raise ValueReferenceError("reference_storage_failed") from None
        return ids[:limit]

    async def _live_anchor_ids(self, rows: list[dict]) -> set[str]:
        anchors = sorted(
            {
                row["anchor_message_id"]
                for row in rows
                if isinstance(row.get("anchor_message_id"), str)
            }
        )
        found = await self.storage.db.messages.find(
            {
                "id": {"$in": anchors},
                "project_id": self.scope["project_id"],
                "run_id": self.scope["run_id"],
            },
            {"id": 1},
        ).to_list(length=None)
        return {message["id"] for message in found}

    async def get(self, reference_id: str, *, path: str = "$") -> Any:
        return (await self.get_record(reference_id, path=path))["value"]
