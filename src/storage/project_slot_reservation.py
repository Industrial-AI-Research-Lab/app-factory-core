import asyncio
import logging
import time
from contextlib import suppress

from storage.terminal_attempt import TerminalTransitionConflict

logger = logging.getLogger(__name__)


async def read_reservation(backend, tenant_id, project_id, run_id, attempt_id):
    collection = backend.db.get_collection("tenant_project_slots")
    current = await collection.find_one({"_id": tenant_id})
    for slot in (current or {}).get("slots", []):
        if (slot["project_id"], slot["run_id"], slot["attempt_id"]) == (
            project_id,
            run_id,
            attempt_id,
        ):
            deadline = slot.get("reserved_until")
            if (
                not slot.get("reservation_id")
                or deadline is None
                or deadline <= time.time()
            ):
                break
            return slot
    raise TerminalTransitionConflict("project reservation expired or changed")


def start_renewal(backend, tenant_id, slot, seconds):
    owner = asyncio.current_task()
    key = (tenant_id, slot["project_id"], slot["run_id"], slot["attempt_id"])
    renewals = getattr(backend, "_project_slot_renewals", None)
    if renewals is None:
        renewals = backend._project_slot_renewals = {}
    previous = renewals.get(key)
    if previous is not None:
        previous[0].cancel()

    def stop_when_done(task):
        renewal.cancel()

    async def renew():
        try:
            while not owner.done():
                await asyncio.sleep(seconds / 3)
                now = time.time()
                result = await backend.db.tenant_project_slots.update_one(
                    {
                        "_id": tenant_id,
                        "slots": {
                            "$elemMatch": {
                                **slot,
                                "reserved_until": {"$gt": now},
                            }
                        },
                    },
                    {
                        "$set": {"slots.$.reserved_until": now + seconds},
                        "$inc": {"revision": 1},
                    },
                )
                if not result.matched_count:
                    run = await backend.runs.find_one(
                        {"project_id": slot["project_id"], "run_id": slot["run_id"]}
                    )
                    if not run or run.get("terminal_attempt_id") != slot["attempt_id"]:
                        logger.error(
                            "[QUOTA] project_id=%s run_id=%s — reservation was lost",
                            slot["project_id"],
                            slot["run_id"],
                        )
                        owner.cancel("Project quota reservation was lost")
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "[QUOTA] project_id=%s run_id=%s — reservation renewal failed",
                slot["project_id"],
                slot["run_id"],
            )
            owner.cancel("Project quota reservation renewal failed")
        finally:
            owner.remove_done_callback(stop_when_done)
            if renewals.get(key, (None,))[0] is asyncio.current_task():
                renewals.pop(key, None)

    renewal = asyncio.create_task(renew())
    renewals[key] = renewal, owner
    owner.add_done_callback(stop_when_done)


async def stop_renewal(
    backend, tenant_id, project_id, run_id, attempt_id, *, lost=False
):
    key = (tenant_id, project_id, run_id, attempt_id)
    entry = getattr(backend, "_project_slot_renewals", {}).pop(key, None)
    if entry is not None:
        task, owner = entry
        if lost and owner is not asyncio.current_task() and not owner.done():
            owner.cancel("Project quota reservation was reclaimed")
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def close_renewals(backend):
    tasks = [
        entry[0] for entry in getattr(backend, "_project_slot_renewals", {}).values()
    ]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    getattr(backend, "_project_slot_renewals", {}).clear()
