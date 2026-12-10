import logging
import time
from uuid import uuid4

from pymongo.errors import DuplicateKeyError

from storage.terminal_attempt import TerminalTransitionConflict, identifier
from storage.project_slot_recovery import (
    TERMINAL_STATUSES,
    recover_slots,
    release_slot,
    retire_pending_reservation,
    stop_recovered_renewals,
)
from storage.project_slot_reservation import (
    read_reservation,
    start_renewal,
    stop_renewal,
)
from storage.project_slot_activation import (
    validate_activation,
    validate_activation_binding,
)

logger = logging.getLogger(__name__)
START_RESERVATION_SECONDS = 60


class TenantProjectLimitError(RuntimeError):
    def __init__(self, limit):
        self.limit = limit
        super().__init__(f"Tenant concurrent project limit ({limit}) reached")

    def to_detail(self):
        return {
            "code": "tenant_project_limit",
            "message": str(self),
            "limit": self.limit,
        }


class ProjectSlots:
    def __init__(self, backend):
        self.backend = backend
        self.collection = backend.db.get_collection("tenant_project_slots")

    async def _tenant(self, project_id, tenant_id):
        if tenant_id is not None:
            return identifier(tenant_id, "tenant_id")
        project = await self.backend.projects.find_one({"project_id": project_id})
        return (project or {}).get("tenant_id") or "__root__"

    async def _initialize(self, tenant_id):
        if await self.collection.find_one({"_id": tenant_id}, {"_id": 1}):
            return
        slots = []
        tenant_filter = {"tenant_id": tenant_id}
        if tenant_id == "__root__":
            tenant_filter = {"tenant_id": {"$in": ["__root__", None]}}
        async for project in self.backend.projects.find(
            {**tenant_filter, "status": {"$nin": list(TERMINAL_STATUSES)}}
        ):
            run = await self.backend.runs.find_one(
                {
                    "project_id": project["project_id"],
                    "active": True,
                    "deleted_at": None,
                }
            )
            if run:
                slots.append(
                    {
                        "project_id": project["project_id"],
                        "run_id": run["run_id"],
                        "attempt_id": run.get("terminal_attempt_id"),
                    }
                )
        try:
            await self.collection.update_one(
                {"_id": tenant_id},
                {"$setOnInsert": {"slots": slots, "revision": 0}},
                upsert=True,
            )
        except DuplicateKeyError:
            logger.info(
                "[QUOTA] tenant_id=%s — another backend initialized slots", tenant_id
            )

    async def bind(self, project_id, run_id, attempt_id):
        tenant_id = await self._tenant(project_id, None)
        await self._initialize(tenant_id)
        bound = {"project_id": project_id, "run_id": run_id, "attempt_id": attempt_id}
        while True:
            current = await self.collection.find_one({"_id": tenant_id})
            validate_activation_binding(current["slots"], project_id)
            updated = [
                bound
                if slot["project_id"] == project_id
                and slot["run_id"] == run_id
                and slot["attempt_id"] in (None, attempt_id)
                else slot
                for slot in current["slots"]
            ]
            if updated == current["slots"]:
                break
            result = await self.collection.update_one(
                {"_id": tenant_id, "revision": current["revision"]},
                {"$set": {"slots": updated}, "$inc": {"revision": 1}},
            )
            if result.matched_count:
                break
        for pending in (None, attempt_id):
            await stop_renewal(self.backend, tenant_id, project_id, run_id, pending)

    async def reconcile(self, project_id, run_id, attempt_id):
        tenant_id = await self._tenant(project_id, None)
        slot = {"project_id": project_id, "run_id": run_id, "attempt_id": attempt_id}
        await retire_pending_reservation(self.backend, tenant_id, slot)
        run = await self.backend.runs.find_one(
            {"project_id": project_id, "run_id": run_id}
        )
        if not run or run.get("run_status") in TERMINAL_STATUSES:
            await self.release(project_id, run_id, attempt_id, tenant_id=tenant_id)
            return
        await self.collection.update_one(
            {"_id": tenant_id, "slots": {"$elemMatch": slot}},
            {
                "$set": {
                    "slots.$": {**slot, "attempt_id": run.get("terminal_attempt_id")}
                },
                "$inc": {"revision": 1},
            },
        )
        await stop_renewal(self.backend, tenant_id, project_id, run_id, attempt_id)

    async def reservation(self, project_id, run_id, attempt_id, *, tenant_id=None):
        tenant_id = await self._tenant(project_id, tenant_id)
        return await read_reservation(
            self.backend, tenant_id, project_id, run_id, attempt_id
        )

    async def acquire(
        self,
        project_id,
        run_id,
        attempt_id=None,
        *,
        tenant_id=None,
        expected_attempt_id=None,
        activation=None,
    ):
        identifier(project_id, "project_id")
        identifier(run_id, "run_id")
        if attempt_id is not None:
            identifier(attempt_id, "attempt_id")
        if expected_attempt_id is not None:
            identifier(expected_attempt_id, "expected_attempt_id")
        tenant_id = await self._tenant(project_id, tenant_id)
        await self._initialize(tenant_id)
        settings = await self.backend.db.tenant_settings.find_one({"_id": tenant_id})
        limit = (settings or {}).get("max_concurrent_projects", 5)
        if limit is not None and (
            not isinstance(limit, int) or isinstance(limit, bool) or limit < 1
        ):
            raise ValueError(
                "Stored max_concurrent_projects must be a positive integer or null"
            )
        while True:
            slot = {
                "project_id": project_id,
                "run_id": run_id,
                "attempt_id": attempt_id,
            }
            current = await self.collection.find_one({"_id": tenant_id})
            slots = current["slots"]
            recovered = await recover_slots(
                self.backend, slots, tenant_id, current["revision"]
            )
            if recovered is None:
                continue
            if recovered != slots:
                result = await self.collection.update_one(
                    {"_id": tenant_id, "revision": current["revision"]},
                    {
                        "$set": {"slots": recovered},
                        "$inc": {"revision": 1},
                    },
                )
                if result.matched_count:
                    await stop_recovered_renewals(
                        self.backend, tenant_id, slots, recovered
                    )
                continue
            existing = next(
                (item for item in slots if item["project_id"] == project_id), None
            )
            await validate_activation(self.backend, existing, project_id, activation)
            if activation and (existing or {}).get("activation") == activation:
                return False
            if not activation and (
                (
                    existing
                    and all(
                        existing.get(key) == slot[key]
                        for key in ("project_id", "run_id", "attempt_id")
                    )
                )
                or (existing and attempt_id is None and existing["run_id"] == run_id)
            ):
                return False
            if existing and not activation:
                if existing["run_id"] != run_id:
                    selected = await self.backend.runs.find_one(
                        {
                            "project_id": project_id,
                            "run_id": run_id,
                            "active": True,
                            "deleted_at": None,
                            "terminal_attempt_id": attempt_id,
                        }
                    )
                    previous = await self.backend.runs.find_one(
                        {
                            "project_id": project_id,
                            "run_id": existing["run_id"],
                            "active": True,
                            "deleted_at": None,
                        }
                    )
                    if not selected or previous:
                        raise TerminalTransitionConflict(
                            "project slot belongs to another run"
                        )
                elif existing["attempt_id"] not in (None, expected_attempt_id):
                    raise TerminalTransitionConflict(
                        "project slot belongs to another attempt"
                    )
            occupied = sum(slot.get("capacity") is not False for slot in slots)
            if (
                existing is None
                and limit is not None
                and occupied >= limit
                and not (activation or {}).get("terminal")
            ):
                logger.warning(
                    "[QUOTA] tenant_id=%s project_id=%s limit=%s — admission rejected",
                    tenant_id,
                    project_id,
                    limit,
                )
                raise TenantProjectLimitError(limit)
            run = await self.backend.runs.find_one(
                {"project_id": project_id, "run_id": run_id}
            )
            if (
                activation is not None
                or attempt_id is None
                or (run or {}).get("terminal_attempt_id") != attempt_id
            ):
                slot.update(
                    reservation_id=str(uuid4()),
                    reserved_until=time.time() + START_RESERVATION_SECONDS,
                    quota_generation=(run or {}).get("quota_generation"),
                )
                if activation is not None:
                    slot["activation"] = activation
                    if (
                        activation["terminal"]
                        and activation["previous_terminal"]
                        and (existing is None or existing.get("capacity") is False)
                    ):
                        slot["capacity"] = False
            updated = [item for item in slots if item["project_id"] != project_id]
            updated.append(slot)
            result = await self.collection.update_one(
                {"_id": tenant_id, "revision": current["revision"]},
                {"$set": {"slots": updated}, "$inc": {"revision": 1}},
            )
            if result.matched_count:
                if "reservation_id" in slot:
                    start_renewal(
                        self.backend, tenant_id, slot, START_RESERVATION_SECONDS
                    )
                logger.info(
                    "[QUOTA] tenant_id=%s project_id=%s run_id=%s — slot acquired",
                    tenant_id,
                    project_id,
                    run_id,
                )
                return existing is None

    async def release(
        self, project_id, run_id, attempt_id=None, *, tenant_id=None, session=None
    ):
        identifier(project_id, "project_id")
        identifier(run_id, "run_id")
        tenant_id = await self._tenant(project_id, tenant_id)
        slot = {"project_id": project_id, "run_id": run_id, "attempt_id": attempt_id}
        return await release_slot(self.backend, tenant_id, slot, session=session)
