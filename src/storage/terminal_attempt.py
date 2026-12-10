from uuid import uuid4

from pymongo import ReturnDocument
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

TERMINAL_PERSISTENCE_BLOCKER = "abnormal_workflow_terminal"


class TerminalTransitionConflict(RuntimeError):
    pass


def identifier(value, name):
    if (
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
        or "\0" in value
        or len(value.encode("utf-8")) > 1024
    ):
        raise ValueError(f"{name} must be a nonempty trimmed string")
    return value


class TerminalAttempts:
    def __init__(self, backend):
        self.backend = backend
        durable = WriteConcern(w="majority", j=True)
        options = {"write_concern": durable, "read_concern": ReadConcern("majority")}
        self.projects = backend.projects.with_options(**options)
        self.runs = backend.runs.with_options(**options)
        self.events = backend.events.with_options(**options)
        self.receipts = backend.db.get_collection("terminal_transitions", **options)

    async def _run(self, project_id, run_id):
        identifier(project_id, "project_id")
        identifier(run_id, "run_id")
        run = await self.runs.find_one(
            {
                "project_id": project_id,
                "run_id": run_id,
                "active": True,
                "deleted_at": None,
            }
        )
        if run is None:
            raise TerminalTransitionConflict("active run is missing or changed")
        return run

    async def _project_attempt(self, project_id, run_id, attempt, expected=None):
        update = {"$set": {"terminal_attempt_id": attempt, "terminal_run_id": run_id}}
        predicate = {
            "project_id": project_id,
            "terminal_attempt_id": {"$in": [expected, attempt]},
        }
        if expected is not None:
            predicate["terminal_attempt_id"] = expected
            update["$set"]["status"] = "running"
            update["$unset"] = {
                "terminal_transition_id": "",
                "terminal_reason": "",
                "finished_at": "",
            }
        result = await self.projects.update_one(
            predicate,
            update,
        )
        if result.matched_count != 1:
            current = await self.projects.find_one({"project_id": project_id})
            if not current or current.get("terminal_attempt_id") != attempt:
                raise TerminalTransitionConflict(
                    "project attempt changed or is missing"
                )

    async def ensure(self, project_id, run_id):
        run = await self._run(project_id, run_id)
        attempt = run.get("terminal_attempt_id")
        if attempt is None:
            candidate = str(uuid4())
            run = await self.runs.find_one_and_update(
                {"_id": run["_id"], "terminal_attempt_id": None, "active": True},
                {"$set": {"terminal_attempt_id": candidate}},
                return_document=ReturnDocument.AFTER,
            )
            if run is None:
                run = await self._run(project_id, run_id)
            attempt = run["terminal_attempt_id"]
        await self._project_attempt(project_id, run_id, attempt)
        from storage.project_slots import ProjectSlots

        await ProjectSlots(self.backend).bind(project_id, run_id, attempt)
        return attempt

    async def prepare_activation(
        self, project_id, run_id, session=None, *, new_run=None
    ):
        identifier(project_id, "project_id")
        identifier(run_id, "run_id")
        project = await self.projects.find_one(
            {"project_id": project_id}, session=session
        )
        run = (
            new_run
            if new_run is not None
            else await self.runs.find_one(
                {"project_id": project_id, "run_id": run_id, "deleted_at": None},
                session=session,
            )
        )
        if not project or not run:
            raise TerminalTransitionConflict("activation project or run is missing")
        for candidate in (
            run,
            await self.runs.find_one(
                {"project_id": project_id, "run_id": project.get("terminal_run_id")},
                session=session,
            ),
        ):
            intent = (candidate or {}).get("terminal_intent")
            if intent and not await self.receipts.find_one(
                {"_id": intent["transition_id"]}, session=session
            ):
                raise TerminalTransitionConflict("terminal persistence remains pending")
        attempt = run.get("terminal_attempt_id")
        if attempt is None:
            attempt = str(uuid4())
        predicate = {"project_id": project_id, "status": project.get("status")}
        for key in ("terminal_run_id", "terminal_attempt_id", "terminal_transition_id"):
            predicate[key] = project.get(key)
        fields = {
            "terminal_run_id": run_id,
            "terminal_attempt_id": attempt,
            "status": run.get("run_status") or "initialized",
            "current_phase": run.get("workflow_phase") or "requirements",
        }
        unset = {}
        for key in ("terminal_transition_id", "terminal_reason", "finished_at"):
            if key in run:
                fields[key] = run[key]
            else:
                unset[key] = ""
        update = {"$set": fields}
        if unset:
            update["$unset"] = unset
        return predicate, update

    async def project_activation(self, projection, session=None):
        predicate, update = projection
        result = await self.projects.update_one(predicate, update, session=session)
        if result.matched_count != 1:
            raise TerminalTransitionConflict("project changed during run activation")

    async def current_event(self, project_id, run_id=None):
        identifier(project_id, "project_id")
        if run_id is not None:
            identifier(run_id, "run_id")
        project = await self.projects.find_one({"project_id": project_id})
        if not project or project.get("status") not in (
            "completed",
            "failed",
            "cancelled",
        ):
            return None
        selected = project.get("terminal_run_id")
        transition = project.get("terminal_transition_id")
        attempt = project.get("terminal_attempt_id")
        if not selected or not transition or not attempt:
            return None
        if run_id is not None and run_id != selected:
            return None
        run_filter = {
            "project_id": project_id,
            "run_id": selected,
            "active": True,
            "deleted_at": None,
            "terminal_attempt_id": attempt,
            "terminal_transition_id": transition,
            "run_status": project["status"],
        }
        if not await self.runs.find_one(run_filter):
            return None
        receipt = await self.receipts.find_one(
            {
                "_id": transition,
                "project_id": project_id,
                "run_id": selected,
                "attempt_id": attempt,
                "status": project["status"],
            }
        )
        if not receipt:
            return None
        current_project = await self.projects.find_one(
            {
                "project_id": project_id,
                "terminal_run_id": selected,
                "terminal_attempt_id": attempt,
                "terminal_transition_id": transition,
                "status": project["status"],
            }
        )
        if current_project and await self.runs.find_one(run_filter):
            return receipt["event"]
        return None

    async def begin(
        self, project_id, run_id, expected, attempt, *, reservation_id=None
    ):
        identifier(expected, "expected_attempt_id")
        identifier(attempt, "new_attempt_id")
        if expected == attempt:
            raise ValueError("a reopened attempt must have a new identity")
        run = await self._run(project_id, run_id)
        if run.get("terminal_attempt_id") == attempt:
            if run.get("terminal_previous_attempt_id") != expected:
                raise TerminalTransitionConflict("reopen predecessor changed")
            await self._project_attempt(project_id, run_id, attempt, expected)
            return attempt
        if run.get("terminal_attempt_id") != expected:
            raise TerminalTransitionConflict("run attempt changed")
        intent = run.get("terminal_intent")
        if intent and not await self.receipts.find_one(
            {"_id": intent["transition_id"]}
        ):
            raise TerminalTransitionConflict("terminal persistence remains pending")
        from storage.project_slots import ProjectSlots

        slots = ProjectSlots(self.backend)
        try:
            await slots.acquire(
                project_id, run_id, attempt, expected_attempt_id=expected
            )
            claim = await slots.reservation(project_id, run_id, attempt)
            if reservation_id is not None and claim["reservation_id"] != reservation_id:
                raise TerminalTransitionConflict("Revert reservation changed")
            result = await self.runs.update_one(
                {
                    "_id": run["_id"],
                    "active": True,
                    "terminal_attempt_id": expected,
                    "terminal_intent": intent,
                    "quota_generation": claim.get("quota_generation"),
                },
                {
                    "$set": {
                        "terminal_attempt_id": attempt,
                        "run_status": "running",
                        "terminal_previous_attempt_id": expected,
                        "quota_generation": str(uuid4()),
                    },
                    "$unset": {
                        "terminal_intent": "",
                        "terminal_transition_id": "",
                        "terminal_reason": "",
                        "finished_at": "",
                    },
                },
            )
            if result.matched_count != 1:
                raise TerminalTransitionConflict("run changed while beginning attempt")
            await self._project_attempt(project_id, run_id, attempt, expected)
            await slots.bind(project_id, run_id, attempt)
        except BaseException:
            await slots.reconcile(project_id, run_id, attempt)
            raise
        return attempt
