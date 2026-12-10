from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from bson.decimal128 import Decimal128


@dataclass(frozen=True)
class SpendEntry:
    tenant_id: str
    project_id: str
    run_id: str | None
    task_id: str | None
    node_id: str | None
    tool_call_id: str | None
    kind: str
    provider: str
    units: dict[str, int]
    amount_usd: Decimal
    usd_per_credit: Decimal
    rate_source: str
    artifact_attachment_id: str | None = None
    cancelled: bool = False


class SpendLedgerStore:
    def __init__(self, collection) -> None:
        self.collection = collection

    async def ensure_indexes(self) -> None:
        await self.collection.create_index([("run_id", 1), ("created_at", 1)])
        await self.collection.create_index([("tenant_id", 1), ("created_at", 1)])

    async def record(self, entry: SpendEntry) -> dict:
        doc = asdict(entry)
        doc.update(
            _id=uuid.uuid4().hex,
            amount_usd=Decimal128(entry.amount_usd),
            usd_per_credit=Decimal128(entry.usd_per_credit),
            created_at=datetime.now(timezone.utc),
        )
        await self.collection.insert_one(doc)
        return doc

    async def attach_artifact(self, entry_id: str, attachment_id: str) -> None:
        await self.collection.update_one(
            {"_id": entry_id}, {"$set": {"artifact_attachment_id": attachment_id}}
        )

    async def list_for_run(self, run_id: str) -> list[dict]:
        cursor = self.collection.find({"run_id": run_id}).sort("created_at", 1)
        return await cursor.to_list(length=None)

    async def run_total_usd(self, run_id: str) -> Decimal:
        total = Decimal("0")
        for row in await self.list_for_run(run_id):
            amount = row.get("amount_usd")
            if isinstance(amount, Decimal128):
                total += amount.to_decimal()
            elif amount is not None:
                total += Decimal(str(amount))
        return total
