import logging
import time
from datetime import datetime, timezone
from uuid import uuid4

from pymongo.errors import DuplicateKeyError

from storage.project_slot_reservation import stop_renewal
from storage.terminal_attempt import TerminalTransitionConflict

logger = logging.getLogger(__name__)
TERMINAL_STATUSES = ("completed", "failed", "cancelled", "stopped")


def validate_activation_binding(slots, project_id):
    if any(
        slot["project_id"] == project_id and slot.get("activation") for slot in slots
    ):
        raise TerminalTransitionConflict("project has an activation reservation")


async def validate_activation(backend, existing, project_id, activation):
    held = (existing or {}).get("activation")
    if held and (activation or {}).get("id") != held["id"]:
        raise TerminalTransitionConflict("project has an activation reservation")
    if activation is None:
        return
    if not await activation_owner(backend, project_id, activation["id"]):
        raise TerminalTransitionConflict("activation reservation expired or changed")
    if existing and existing.get("reservation_id") and not held:
        raise TerminalTransitionConflict("project has another pending reservation")
    if existing and activation.get("previous_run_id") is not None:
        if existing["run_id"] not in (
            activation["previous_run_id"],
            activation["run_id"],
        ):
            raise TerminalTransitionConflict("project slot belongs to another run")


async def activation_owner(backend, project_id, token):
    return await backend.projects.find_one(
        {"project_id": project_id, "quota_activation.id": token}
    )


async def fence_activation_runs(backend, project, marker, *, reserve_fork_id=False):
    project_id, token = project["project_id"], marker["id"]
    selected_id = project.get("terminal_run_id") or marker.get("previous_run_id")
    await backend.runs.update_many(
        {
            "project_id": project_id,
            "quota_generation": token,
            "run_id": {"$ne": selected_id},
        },
        {"$set": {"quota_generation": str(uuid4()), "active": False}},
    )
    await backend.runs.update_one(
        {"project_id": project_id, "quota_generation": token, "run_id": selected_id},
        {"$set": {"quota_generation": str(uuid4()), "active": True}},
    )
    if marker.get("created") and selected_id != marker["run_id"]:
        try:
            # Keep the unique run_id occupied so a delayed insert cannot revive it.
            await backend.runs.update_one(
                {
                    "project_id": project_id,
                    "run_id": marker["run_id"],
                    "fork_activation_id": token,
                },
                {
                    "$set": {
                        "active": False,
                        "deleted_at": datetime.now(timezone.utc),
                        "quota_generation": str(uuid4()),
                    }
                },
                upsert=reserve_fork_id,
            )
        except DuplicateKeyError:
            logger.warning(
                "[QUOTA] project_id=%s run_id=%s — cancelled fork identifier belongs to another run",
                project_id,
                marker["run_id"],
            )


async def recover_activation_slot(backend, slot, tenant_id, revision, *, force=False):
    project_id = slot["project_id"]
    token = slot["activation"]["id"]
    project = await backend.projects.find_one({"project_id": project_id})
    marker = (project or {}).get("quota_activation") or {}
    if marker.get("id") == token:
        committed = project.get("run_activation_id") == token
        if not force and not committed and slot["reserved_until"] > time.time():
            return slot
        result = await backend.db.tenant_project_slots.update_one(
            {"_id": tenant_id, "revision": revision, "slots": {"$elemMatch": slot}},
            {"$inc": {"revision": 1}},
        )
        if not result.matched_count:
            return False
        await backend.projects.update_one(
            {"project_id": project_id, "quota_activation.id": token},
            {"$unset": {"quota_activation": ""}},
        )
        project = await backend.projects.find_one({"project_id": project_id})
        if project:
            await fence_activation_runs(
                backend, project, slot["activation"], reserve_fork_id=True
            )
        return False
    selected_id = (project or {}).get("terminal_run_id")
    if selected_id is None:
        selected_id = slot["activation"].get("previous_run_id")
    selected = await backend.runs.find_one(
        {"project_id": project_id, "run_id": selected_id, "deleted_at": None}
    )
    bound = None
    if (
        project
        and project.get("status") not in TERMINAL_STATUSES
        and selected
        and selected.get("run_status") not in TERMINAL_STATUSES
    ):
        bound = {
            "project_id": project_id,
            "run_id": selected_id,
            "attempt_id": selected.get("terminal_attempt_id"),
        }
    if project:
        await fence_activation_runs(
            backend, project, slot["activation"], reserve_fork_id=True
        )
    logger.info(
        "[QUOTA] project_id=%s run_id=%s retained=%s — activation reconciled",
        project_id,
        slot["run_id"],
        bound is not None,
    )
    return bound


async def settle_activation(backend, project_id, marker, *, force=False):
    token = marker["id"]
    project = await backend.projects.find_one({"project_id": project_id})
    tenant_id = (project or {}).get("tenant_id") or "__root__"
    collection = backend.db.get_collection("tenant_project_slots")
    while True:
        current = await collection.find_one({"_id": tenant_id})
        held = next(
            (
                slot
                for slot in (current or {}).get("slots", [])
                if (slot.get("activation") or {}).get("id") == token
            ),
            None,
        )
        if held is None:
            deadline = marker["expires_at"]
            if force or deadline <= time.time():
                await backend.projects.update_one(
                    {"project_id": project_id, "quota_activation.id": token},
                    {"$unset": {"quota_activation": ""}},
                )
            project = await backend.projects.find_one({"project_id": project_id})
            if (force or deadline <= time.time()) and project:
                await fence_activation_runs(backend, project, marker)
            if (
                force
                and current
                and (project or {}).get("status") in TERMINAL_STATUSES
                and (project or {}).get("run_activation_id") == token
            ):
                remaining = [
                    slot
                    for slot in current["slots"]
                    if slot["project_id"] != project_id or slot.get("activation")
                ]
                result = await collection.update_one(
                    {"_id": tenant_id, "revision": current["revision"]},
                    {"$set": {"slots": remaining}, "$inc": {"revision": 1}},
                )
                if not result.matched_count:
                    continue
            return
        replacement = await recover_activation_slot(
            backend, held, tenant_id, current["revision"], force=force
        )
        if replacement is False:
            continue
        if replacement == held:
            return
        updated = [slot for slot in current["slots"] if slot != held]
        if replacement is not None:
            updated.append(replacement)
        result = await collection.update_one(
            {"_id": tenant_id, "revision": current["revision"]},
            {"$set": {"slots": updated}, "$inc": {"revision": 1}},
        )
        if result.matched_count:
            await stop_renewal(
                backend, tenant_id, project_id, held["run_id"], held["attempt_id"]
            )
            return
