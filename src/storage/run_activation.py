import time
from uuid import uuid4

from storage.project_slot_activation import settle_activation
from storage.project_slots import ProjectSlots, START_RESERVATION_SECONDS
from storage.project_slot_recovery import TERMINAL_STATUSES
from storage.terminal_attempt import TerminalAttempts, TerminalTransitionConflict


class RunActivation:
    def __init__(self, backend, project_id, run_id, *, creating=False):
        self.backend, self.project_id, self.run_id = backend, project_id, run_id
        self.creating = creating
        self.marker = None

    async def __aenter__(self):
        project = await self.backend.projects.find_one({"project_id": self.project_id})
        if project and project.get("quota_activation"):
            await settle_activation(
                self.backend, self.project_id, project["quota_activation"]
            )
        self.run = (
            {
                "project_id": self.project_id,
                "run_id": self.run_id,
                "active": False,
                "run_status": "initialized",
                "workflow_phase": "requirements",
            }
            if self.creating
            else await self.backend.runs.find_one(
                {
                    "project_id": self.project_id,
                    "run_id": self.run_id,
                    "deleted_at": None,
                }
            )
        )
        self.projection = await TerminalAttempts(self.backend).prepare_activation(
            self.project_id, self.run_id, new_run=self.run if self.creating else None
        )
        predicate, update = self.projection
        self.attempt = update["$set"]["terminal_attempt_id"]
        previous_run_id = predicate.get("terminal_run_id")
        if previous_run_id is None:
            previous = await self.backend.runs.find_one(
                {"project_id": self.project_id, "active": True, "deleted_at": None}
            )
            previous_run_id = (previous or {}).get("run_id")
        self.marker = {
            "id": str(uuid4()),
            "run_id": self.run_id,
            "attempt_id": self.attempt,
            "previous_run_id": previous_run_id,
            "expires_at": time.time() + START_RESERVATION_SECONDS,
            "created": self.creating,
            "terminal": update["$set"]["status"] in TERMINAL_STATUSES,
            "previous_terminal": predicate.get("status") in TERMINAL_STATUSES,
        }
        try:
            claimed = await self.backend.projects.update_one(
                {**predicate, "quota_activation": None},
                {"$set": {"quota_activation": self.marker}},
            )
            if claimed.matched_count != 1:
                raise TerminalTransitionConflict(
                    "project changed or activation is pending"
                )
            await ProjectSlots(self.backend).acquire(
                self.project_id, self.run_id, self.attempt, activation=self.marker
            )
            if not self.creating:
                result = await self.backend.runs.update_one(
                    {
                        "_id": self.run["_id"],
                        "deleted_at": None,
                        "terminal_attempt_id": self.run.get("terminal_attempt_id"),
                        "quota_generation": self.run.get("quota_generation"),
                        "run_status": self.run.get("run_status"),
                    },
                    {
                        "$set": {
                            "terminal_attempt_id": self.attempt,
                            "quota_generation": self.marker["id"],
                        }
                    },
                )
                if result.matched_count != 1:
                    raise TerminalTransitionConflict(
                        "run changed during activation admission"
                    )
            async for outgoing in self.backend.runs.find(
                {
                    "project_id": self.project_id,
                    "active": True,
                    "run_id": {"$ne": self.run_id},
                    "deleted_at": None,
                }
            ):
                result = await self.backend.runs.update_one(
                    {
                        "_id": outgoing["_id"],
                        "active": True,
                        "quota_generation": outgoing.get("quota_generation"),
                    },
                    {"$set": {"quota_generation": self.marker["id"]}},
                )
                if result.matched_count != 1:
                    raise TerminalTransitionConflict(
                        "active run changed during admission"
                    )
            predicate["quota_activation.id"] = self.marker["id"]
            update["$set"]["run_activation_id"] = self.marker["id"]
            return self
        except BaseException:
            await settle_activation(
                self.backend, self.project_id, self.marker, force=True
            )
            raise

    async def __aexit__(self, exc_type, exc, traceback):
        await settle_activation(self.backend, self.project_id, self.marker, force=True)
        return False
