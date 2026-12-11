from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from bson.decimal128 import Decimal128
from pymongo.errors import DuplicateKeyError

_CHARGE_OP_INDEX = "spend_charge_op_identity"


def _money_or_none(value: Decimal | None) -> Decimal128 | None:
    if value is None:
        return None
    return Decimal128(value)


def _as_decimal(value) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal128):
        return value.to_decimal()
    return Decimal(str(value))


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
    amount_usd: Decimal | None
    usd_per_credit: Decimal | None
    rate_source: str
    charge_op_id: str | None = None
    artifact_attachment_id: str | None = None
    cancelled: bool = False


class SpendLedgerStore:
    def __init__(self, collection) -> None:
        self.collection = collection

    async def ensure_indexes(self) -> None:
        await self.collection.create_index([("run_id", 1), ("created_at", 1)])
        await self.collection.create_index([("tenant_id", 1), ("created_at", 1)])
        # Partial: null/missing charge_op_id or run_id must not collide under unique.
        await self.collection.create_index(
            [("run_id", 1), ("kind", 1), ("charge_op_id", 1)],
            unique=True,
            name=_CHARGE_OP_INDEX,
            partialFilterExpression={
                "run_id": {"$type": "string"},
                "charge_op_id": {"$type": "string"},
            },
        )

    async def record(self, entry: SpendEntry) -> dict:
        doc = asdict(entry)
        doc.update(
            _id=uuid.uuid4().hex,
            amount_usd=_money_or_none(entry.amount_usd),
            usd_per_credit=_money_or_none(entry.usd_per_credit),
            created_at=datetime.now(timezone.utc),
        )
        try:
            await self.collection.insert_one(doc)
            return doc
        except DuplicateKeyError:
            existing = await self._find_by_charge_op(
                entry.run_id, entry.kind, entry.charge_op_id
            )
            if existing is None:
                raise
            return existing

    async def set_amount(
        self,
        *,
        run_id: str,
        kind: str,
        charge_op_id: str,
        amount_usd: Decimal,
        usd_per_credit: Decimal | None = None,
        rate_source: str | None = None,
        units: dict[str, int] | None = None,
    ) -> dict | None:
        """Fill amount on an existing unknown (or enrich) row; never insert a second op."""
        fields: dict = {"amount_usd": Decimal128(amount_usd)}
        if usd_per_credit is not None:
            fields["usd_per_credit"] = Decimal128(usd_per_credit)
        if rate_source is not None:
            fields["rate_source"] = rate_source
        if units is not None:
            fields["units"] = units
        await self.collection.update_one(
            {
                "run_id": run_id,
                "kind": kind,
                "charge_op_id": charge_op_id,
            },
            {"$set": fields},
        )
        return await self._find_by_charge_op(run_id, kind, charge_op_id)

    async def attach_artifact(self, entry_id: str, attachment_id: str) -> None:
        await self.collection.update_one(
            {"_id": entry_id}, {"$set": {"artifact_attachment_id": attachment_id}}
        )

    async def list_for_run(self, run_id: str) -> list[dict]:
        cursor = self.collection.find({"run_id": run_id}).sort("created_at", 1)
        return await cursor.to_list(length=None)

    async def run_total_usd(self, run_id: str) -> Decimal:
        return (await self.run_spend_summary(run_id))["known_total_usd"]

    async def run_unknown_count(self, run_id: str) -> int:
        return (await self.run_spend_summary(run_id))["unknown_count"]

    async def run_spend_summary(self, run_id: str) -> dict:
        known = Decimal("0")
        cursor = self.collection.aggregate(
            [
                {
                    "$match": {
                        "run_id": run_id,
                        "amount_usd": {"$type": "decimal"},
                    }
                },
                {"$group": {"_id": None, "known": {"$sum": "$amount_usd"}}},
            ]
        )
        grouped = await cursor.to_list(length=1)
        if grouped:
            known = _as_decimal(grouped[0].get("known")) or Decimal("0")

        other = self.collection.find(
            {
                "run_id": run_id,
                "$or": [
                    {"amount_usd": {"$exists": False}},
                    {"amount_usd": None},
                    {"amount_usd": {"$not": {"$type": "decimal"}}},
                ],
            },
            {"amount_usd": 1},
        )
        unknown = 0
        for row in await other.to_list(length=None):
            amount = _as_decimal(row.get("amount_usd"))
            if amount is None:
                unknown += 1
            else:
                known += amount
        return {
            "known_total_usd": known,
            "unknown_count": unknown,
        }

    async def _find_by_charge_op(
        self, run_id: str | None, kind: str, charge_op_id: str | None
    ) -> dict | None:
        if not run_id or not charge_op_id:
            return None
        cursor = self.collection.find(
            {"run_id": run_id, "kind": kind, "charge_op_id": charge_op_id}
        )
        rows = await cursor.to_list(length=1)
        return rows[0] if rows else None
