import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from storage.history_run import project_run_id

from .session import OpenSandboxSession
from .workspace import (
    PRE_SAVE_COMMIT_TIMEOUT_SECONDS,
    checkpoint_command,
    execute_workspace_command,
    parse_checkpoint,
)

logger = logging.getLogger(__name__)

PRE_SAVE_COMMIT_LABEL = "before save"


async def commit_before_save(
    session: OpenSandboxSession,
    *,
    workspace_commands,
    project_id: str,
    run_id: Optional[str]
) -> Optional[str]:
    """None, logged, when no commit was made; it never raises for a failed commit."""
    started = time.monotonic()
    try:
        result = await execute_workspace_command(
            session,
            checkpoint_command(PRE_SAVE_COMMIT_LABEL),
            workspace_commands=workspace_commands,
            timeout_seconds=PRE_SAVE_COMMIT_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        logger.warning(
            "[OPENSANDBOX] commit before save failed project_id=%s sandbox=%s run_id=%s "
            "took=%.1fs reason=%s — saving without it",
            project_id,
            session.environment_id,
            run_id,
            time.monotonic() - started,
            exc,
        )
        return None
    took = time.monotonic() - started
    commit = parse_checkpoint(str(result.get("stdout") or ""))
    if result.get("exit_code") != 0 or commit is None:
        logger.warning(
            "[OPENSANDBOX] commit before save failed project_id=%s sandbox=%s run_id=%s "
            "took=%.1fs exit=%s stderr=%.300s — saving without it",
            project_id,
            session.environment_id,
            run_id,
            took,
            result.get("exit_code"),
            result.get("stderr"),
        )
        return None
    logger.info(
        "[OPENSANDBOX] committed before save project_id=%s sandbox=%s run_id=%s commit=%s "
        "took=%.1fs",
        project_id,
        session.environment_id,
        run_id,
        commit,
        took,
    )
    return commit


class LastCommits:
    """A save clears ``runs.last_commit`` as it starts and, once its snapshot is ready and
    the sandbox removed, sets it to the commit that snapshot holds and the snapshot's id.
    It is the project's latest commit only while that id is still the project's newest
    ready snapshot on the reader's own server: a save whose database calls fail leaves the
    previous value, and a stand sharing the database writes its own."""

    def __init__(self, runs):
        self._runs = runs

    async def begin(self, project_id: str) -> Optional[str]:
        """Clears the last commit of the run the save belongs to, the active run or else
        the only one, and returns that run's id."""
        if self._runs is None:
            return None
        try:
            run_id = await project_run_id(self._runs, project_id)
        except Exception:
            logger.exception(
                "[OPENSANDBOX] last commit untracked project_id=%s — could not find the run",
                project_id,
            )
            return None
        if run_id is None:
            logger.warning(
                "[OPENSANDBOX] last commit untracked project_id=%s — no active run, and "
                "the project has no run or several",
                project_id,
            )
            return None
        try:
            await self._runs.update_one(
                _live_run(project_id, run_id), {"$set": {"last_commit": None}}
            )
        except Exception:
            logger.exception(
                "[OPENSANDBOX] could not clear the last commit project_id=%s run_id=%s",
                project_id,
                run_id,
            )
        return run_id

    async def record(
        self,
        project_id: str,
        run_id: Optional[str],
        commit: Optional[str],
        snapshot_id: str,
    ) -> None:
        if self._runs is None or run_id is None or commit is None:
            return
        last_commit: Dict[str, Any] = {
            "sha": commit,
            "saved_at": datetime.now(timezone.utc),
            "snapshot_id": snapshot_id,
        }
        try:
            written = await self._runs.update_one(
                _live_run(project_id, run_id), {"$set": {"last_commit": last_commit}}
            )
        except Exception:
            logger.exception(
                "[OPENSANDBOX] could not record the last commit project_id=%s run_id=%s",
                project_id,
                run_id,
            )
            return
        if written.matched_count == 0:
            logger.warning(
                "[OPENSANDBOX] last commit not recorded project_id=%s run_id=%s — the run "
                "is deleted",
                project_id,
                run_id,
            )


def _live_run(project_id: str, run_id: str) -> Dict[str, Any]:
    return {"run_id": run_id, "project_id": project_id, "deleted_at": None}
