import logging
from copy import deepcopy
from datetime import datetime, timezone

from bson import BSON
from pymongo.write_concern import WriteConcern
from uuid_utils import uuid7

from storage.terminal_attempt import (
    TerminalAttempts,
    TerminalTransitionConflict,
    identifier,
)

logger = logging.getLogger(__name__)
EVENT_TYPES = {
    "completed": "project_completed",
    "failed": "project_failed",
    "cancelled": "project_stopped",
}


class TerminalTransitions(TerminalAttempts):
    async def finish(
        self,
        project_id,
        run_id,
        attempt,
        status,
        *,
        phase,
        reason=None,
        event_payload=None,
        clear_resume_blocked=False,
        resume_blocked_reason=None,
        abort_before_reserve=None,
    ):
        identifier(project_id, "project_id")
        identifier(run_id, "run_id")
        identifier(attempt, "attempt_id")
        if isinstance(phase, str):
            phase = phase.strip()
        identifier(phase, "phase")
        if not isinstance(status, str) or status not in EVENT_TYPES:
            raise ValueError("status must be completed, failed or cancelled")
        if reason is not None and not isinstance(reason, str):
            raise ValueError("reason must be a string or None")
        if event_payload is not None and not isinstance(event_payload, dict):
            raise ValueError("event_payload must be a document or None")
        transition_id = f"{run_id}:{attempt}:terminal:{status}"
        receipt = await self.receipts.find_one({"_id": transition_id})
        if receipt:
            if receipt["project_id"] != project_id:
                raise TerminalTransitionConflict("receipt belongs to another project")
            return await self._receipt(receipt, True)
        run = await self._run(project_id, run_id)
        if run.get("terminal_attempt_id") != attempt:
            raise TerminalTransitionConflict("stale terminal attempt")
        project = await self.projects.find_one(
            {
                "project_id": project_id,
                "terminal_run_id": run_id,
                "terminal_attempt_id": attempt,
            }
        )
        if not project:
            raise TerminalTransitionConflict("project attempt changed or is missing")
        for previous in (run.get("run_status"), project.get("status")):
            if previous in EVENT_TYPES and previous != status:
                raise TerminalTransitionConflict("another terminal outcome already won")
        now = (
            (project.get("finished_at") if project.get("status") == status else None)
            or (run.get("finished_at") if run.get("run_status") == status else None)
            or datetime.now(timezone.utc)
        )
        data = deepcopy(event_payload or {})
        data.update(
            project_id=project_id,
            run_id=run_id,
            attempt_id=attempt,
            transition_id=transition_id,
            status=status,
            phase=phase,
            reason=reason,
        )
        intent = {
            "project_id": project_id,
            "run_id": run_id,
            "attempt_id": attempt,
            "transition_id": transition_id,
            "status": status,
            "phase": phase,
            "reason": reason,
            "finished_at": now,
            "clear_resume_blocked": clear_resume_blocked,
            "resume_blocked_reason": resume_blocked_reason,
            "event": {
                "event_id": str(uuid7()),
                "type": EVENT_TYPES[status],
                "data": data,
                "timestamp": now.isoformat(),
            },
        }
        if len(BSON.encode(intent)) > 1024 * 1024:
            raise ValueError("terminal event intent exceeds one MiB")
        if run.get("terminal_intent") is None:
            if (
                status == "completed"
                and abort_before_reserve is not None
                and abort_before_reserve()
            ):
                raise TerminalTransitionConflict(
                    "completed aborted before terminal reservation"
                )
            await self.runs.update_one(
                {
                    "_id": run["_id"],
                    "active": True,
                    "terminal_attempt_id": attempt,
                    "terminal_intent": None,
                },
                {"$set": {"terminal_intent": intent}},
            )
        run = await self._run(project_id, run_id)
        fixed = run.get("terminal_intent")
        if run.get("terminal_attempt_id") != attempt or not fixed:
            raise TerminalTransitionConflict(
                "attempt changed during terminal reservation"
            )
        if fixed["status"] != status:
            raise TerminalTransitionConflict("another terminal outcome already won")
        try:
            hello = await self.backend.client.admin.command("hello")
            transactional = self.backend.enable_transactions and (
                bool(hello.get("setName")) or hello.get("msg") == "isdbgrid"
            )
            if transactional:
                async with await self.backend.client.start_session() as session:
                    await session.with_transaction(
                        lambda current: self._persist(fixed, current),
                        write_concern=WriteConcern(w="majority", j=True),
                    )
            else:
                await self._persist(fixed)
        except Exception:
            logger.exception(
                "[FINALIZE] project_id=%s run_id=%s transition_id=%s — persistence incomplete",
                project_id,
                run_id,
                transition_id,
            )
            raise
        logger.info(
            "[FINALIZE] project_id=%s run_id=%s transition_id=%s — committed",
            project_id,
            run_id,
            transition_id,
        )
        return await self._receipt(fixed, False)

    async def _receipt(self, document, repeated):
        result = deepcopy(document)
        result.pop("_id", None)
        result["already_applied"] = repeated
        current_filter = {
            "project_id": document["project_id"],
            "run_id": document["run_id"],
            "active": True,
            "deleted_at": None,
            "terminal_attempt_id": document["attempt_id"],
        }
        current = await self.runs.find_one(
            current_filter,
            {"_id": 1, "run_status": 1, "terminal_transition_id": 1},
        )
        result["current_attempt"] = current is not None
        if current is not None:
            transition_id = document.get("transition_id") or document["_id"]
            if (
                current.get("run_status") != document["status"]
                or current.get("terminal_transition_id") != transition_id
                or not await self.projects.find_one(
                    {
                        "project_id": document["project_id"],
                        "terminal_run_id": document["run_id"],
                        "terminal_attempt_id": document["attempt_id"],
                        "terminal_transition_id": transition_id,
                        "status": document["status"],
                    },
                    {"_id": 1},
                )
            ):
                raise TerminalTransitionConflict(
                    "committed terminal projection changed without a new attempt"
                )
        from storage.project_slots import ProjectSlots

        await ProjectSlots(self.backend).release(
            document["project_id"], document["run_id"], document["attempt_id"]
        )
        return result

    async def _persist(self, intent, session=None):
        project_id, run_id = intent["project_id"], intent["run_id"]
        attempt = intent["attempt_id"]
        common = {
            "terminal_transition_id": intent["transition_id"],
            "terminal_reason": intent["reason"],
            "finished_at": intent["finished_at"],
        }
        run_update = {
            "$set": {
                **common,
                "run_status": intent["status"],
                "workflow_phase": intent["phase"],
            }
        }
        if intent.get("clear_resume_blocked"):
            run_update["$unset"] = {"resume_blocked_reason": ""}
        elif intent.get("resume_blocked_reason"):
            run_update["$set"]["resume_blocked_reason"] = intent[
                "resume_blocked_reason"
            ]
        run = await self.runs.update_one(
            {
                "project_id": project_id,
                "run_id": run_id,
                "active": True,
                "terminal_attempt_id": attempt,
                "terminal_intent": intent,
            },
            run_update,
            session=session,
        )
        if run.matched_count != 1:
            raise TerminalTransitionConflict("run changed before terminal projection")
        project = await self.projects.update_one(
            {
                "project_id": project_id,
                "terminal_run_id": run_id,
                "terminal_attempt_id": attempt,
            },
            {
                "$set": {
                    **common,
                    "status": intent["status"],
                    "current_phase": intent["phase"],
                }
            },
            session=session,
        )
        if project.matched_count != 1:
            raise TerminalTransitionConflict(
                "project changed before terminal projection"
            )
        event = intent["event"]
        await self.events.update_one(
            {"_id": intent["transition_id"]},
            {
                "$setOnInsert": {
                    "dedupe_key": intent["transition_id"],
                    "project_id": project_id,
                    "run_id": run_id,
                    "event_id": event["event_id"],
                    "event_type": event["type"],
                    "data": event["data"],
                    "timestamp": intent["finished_at"],
                }
            },
            upsert=True,
            session=session,
        )
        await self.receipts.update_one(
            {"_id": intent["transition_id"]},
            {"$setOnInsert": intent},
            upsert=True,
            session=session,
        )
