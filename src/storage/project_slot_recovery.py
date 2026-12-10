import logging
import math
import time
from uuid import uuid4

from storage.terminal_attempt import identifier
from storage.project_slot_reservation import stop_renewal
from storage.project_slot_activation import TERMINAL_STATUSES, recover_activation_slot

logger = logging.getLogger(__name__)


async def recover_slots(backend, slots, tenant_id, revision):
    recovered = []
    for slot in slots:
        if slot.get("activation"):
            bound = await recover_activation_slot(backend, slot, tenant_id, revision)
            if bound is False:
                return None
            if bound is not None:
                recovered.append(bound)
            continue
        project_id = identifier(slot["project_id"], "project_id")
        run_id = identifier(slot["run_id"], "run_id")
        attempt = slot.get("attempt_id")
        if attempt is not None:
            identifier(attempt, "attempt_id")
        run = await backend.runs.find_one({"project_id": project_id, "run_id": run_id})
        actual = (run or {}).get("terminal_attempt_id")
        terminal = (run or {}).get("run_status") in TERMINAL_STATUSES
        if run and attempt in (None, actual) and terminal:
            continue
        if run and attempt in (None, actual) and actual is not None:
            recovered.append(
                {"project_id": project_id, "run_id": run_id, "attempt_id": actual}
            )
            continue
        deadline = slot.get("reserved_until")
        if deadline is None:
            if actual != attempt:
                logger.warning(
                    "[QUOTA] project_id=%s run_id=%s — legacy claim has no recovery deadline",
                    project_id,
                    run_id,
                )
            recovered.append(slot)
            continue
        if (
            isinstance(deadline, bool)
            or not isinstance(deadline, (int, float))
            or not math.isfinite(deadline)
        ):
            raise ValueError("Stored quota reservation deadline must be finite")
        if deadline > time.time():
            recovered.append(slot)
            continue
        if not await fence_pending_reservation(
            backend, slot, run, tenant_id=tenant_id, revision=revision
        ):
            return None
        registered = run is not None and not terminal
        if registered and actual is None:
            tenant_filter = tenant_id
            if tenant_id == "__root__":
                tenant_filter = {"$in": ["__root__", None]}
            project = await backend.projects.find_one(
                {"project_id": project_id, "tenant_id": tenant_filter}
            )
            status = (project or {}).get("status")
            registered = (
                isinstance(status, str)
                and bool(status)
                and status not in TERMINAL_STATUSES
            )
        if registered:
            recovered.append(
                {"project_id": project_id, "run_id": run_id, "attempt_id": actual}
            )
        logger.warning(
            "[QUOTA] project_id=%s run_id=%s — expired reservation reconciled with run",
            project_id,
            run_id,
        )
    return recovered


async def fence_pending_reservation(
    backend, slot, run, *, tenant_id=None, revision=None
):
    if not run:
        return True
    actual = run.get("terminal_attempt_id")
    if actual is not None and slot.get("attempt_id") in (None, actual):
        return True
    if run.get("quota_generation") != slot.get("quota_generation"):
        return True
    if revision is not None:
        current = await backend.db.tenant_project_slots.update_one(
            {"_id": tenant_id, "revision": revision, "slots": {"$elemMatch": slot}},
            {"$inc": {"revision": 1}},
        )
        if not current.matched_count:
            logger.warning(
                "[QUOTA] tenant_id=%s project_id=%s run_id=%s — reservation changed before recovery",
                tenant_id,
                slot["project_id"],
                slot["run_id"],
            )
            return False
    result = await backend.runs.update_one(
        {
            "_id": run["_id"],
            "terminal_attempt_id": actual,
            "quota_generation": slot.get("quota_generation"),
        },
        {"$set": {"quota_generation": str(uuid4())}},
    )
    return bool(result.matched_count)


async def retire_pending_reservation(backend, tenant_id, identity):
    current = await backend.db.tenant_project_slots.find_one({"_id": tenant_id})
    held = next(
        (
            slot
            for slot in (current or {}).get("slots", [])
            if all(slot.get(key) == value for key, value in identity.items())
        ),
        None,
    )
    if not held or not held.get("reservation_id"):
        return
    if held.get("activation"):
        logger.warning(
            "[QUOTA] project_id=%s run_id=%s — activation reservation cannot be retired by another attempt",
            identity["project_id"],
            identity["run_id"],
        )
        return
    while True:
        run = await backend.runs.find_one(
            {
                "project_id": identity["project_id"],
                "run_id": identity["run_id"],
            }
        )
        if await fence_pending_reservation(backend, held, run):
            return


async def release_slot(backend, tenant_id, slot, *, session=None):
    await retire_pending_reservation(backend, tenant_id, slot)
    releasable = {**slot, "activation": None}
    collection = backend.db.get_collection("tenant_project_slots")
    result = await collection.update_one(
        {"_id": tenant_id, "slots": {"$elemMatch": releasable}},
        {"$pull": {"slots": releasable}, "$inc": {"revision": 1}},
        session=session,
    )
    if result.modified_count:
        await stop_renewal(
            backend, tenant_id, slot["project_id"], slot["run_id"], slot["attempt_id"]
        )
    logger.info(
        "[QUOTA] tenant_id=%s project_id=%s run_id=%s released=%s",
        tenant_id,
        slot["project_id"],
        slot["run_id"],
        bool(result.modified_count),
    )
    return bool(result.modified_count)


async def stop_recovered_renewals(backend, tenant_id, previous, recovered):
    for held in previous:
        if held not in recovered:
            bound = any(
                all(
                    item.get(key) == held.get(key)
                    for key in ("project_id", "run_id", "attempt_id")
                )
                for item in recovered
            )
            await stop_renewal(
                backend,
                tenant_id,
                held["project_id"],
                held["run_id"],
                held.get("attempt_id"),
                lost=not bound,
            )
