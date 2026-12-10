import asyncio
import logging
import re
import shlex
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, NamedTuple, Optional, Set
from uuid import uuid4

from pymongo.errors import DuplicateKeyError, PyMongoError

from .api import OpenSandboxAPI, OpenSandboxError
from .command_stream import REQUEST_TIMEOUT_SECONDS
from .session import TOOL_RESULTS_DIR, WORKDIR, OpenSandboxSession

logger = logging.getLogger(__name__)

# Outside /workdir so the agent's own git use and clean-ups never touch it, and
# inside the sandbox filesystem so every snapshot carries the checkpoints along.
CHECKPOINT_GIT_DIR = "/var/lib/AppFactory/checkpoints.git"
EMPTY_CHECKPOINT = "empty"
# Set where the checkpoint store is first created, so before anyone uses the sandbox,
# and removed once the project's saved files are in. It rides in snapshots and moves,
# so the next open finishes the copying even after the backend doing it died.
POPULATION_MARKER = "/var/lib/AppFactory/population-unfinished"
POPULATION_UNFINISHED = "AppFactory-population-unfinished"
MARK_POPULATION = f"mkdir -p /var/lib/AppFactory && touch {POPULATION_MARKER}"
UNMARK_POPULATION = f"rm -f {POPULATION_MARKER}"
_REPORT_POPULATION = f"{{ test ! -e {POPULATION_MARKER} || echo {POPULATION_UNFINISHED}; }}"
# Git's fixed id for a tree with no files, valid in any SHA-1 repository.
EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
CHECKPOINT_MISSING = "AppFactory-checkpoint-missing"

WORKSPACE_COMMANDS_COLLECTION = "opensandbox_workspace_commands"
WORKSPACE_COMMAND_TIMEOUT_SECONDS = 300.0
# A save commits everything written since the last checkpoint; 5 GB of new files took
# 295 s on one CPU (ADR 0031's measurements).
PRE_SAVE_COMMIT_TIMEOUT_SECONDS = 900.0
_WORKSPACE_COMMAND_STALE_AFTER = timedelta(seconds=2 * WORKSPACE_COMMAND_TIMEOUT_SECONDS)
AGENT_READY_BUDGET_SECONDS = 60.0

# Passed on every command rather than stored with `git config`, so stores already inside
# snapshots get them too. A reopened sandbox changes every file's inode and ctime, which would
# make the first commit re-read the whole folder; an edit keeping size and mtime goes unseen.
_GIT = (
    f"git --git-dir={CHECKPOINT_GIT_DIR} --work-tree={WORKDIR} "
    "-c user.name=AppFactory -c user.email=AppFactory@localhost "
    "-c core.checkStat=minimal -c core.trustctime=false"
)
_COMMIT_ID = re.compile(r"[0-9a-f]{40}")
_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
# A git killed mid-command leaves its lock behind, and every later checkpoint and
# restore then fails. The sandbox agent kills our git commands at their deadline,
# so a lock older than twice that cannot belong to a running one.
_FIND_LOCKS = f"find {CHECKPOINT_GIT_DIR} -name '*.lock' -type f"
_STALE_LOCK_MINUTES = int(_WORKSPACE_COMMAND_STALE_AFTER.total_seconds() // 60)
_REMOVE_STALE_LOCKS = f"{_FIND_LOCKS} -mmin +{_STALE_LOCK_MINUTES} -delete"

CLEAR_WORKSPACE = f"find {WORKDIR} -mindepth 1 -delete"
# Each path a checkpoint ever added, changed or deleted, ended by a NUL so that a name
# keeps its line breaks. With --all a store with no checkpoint yet lists nothing, where a
# plain log fails.
LIST_COMMITTED_PATHS = f"{_GIT} log --all --format= --name-only --no-renames -z"
# Saved tool results are AppFactory's copies of service answers, not the task's own
# work, and a task with many calls would push its change list past the saved cap.
NOT_TASK_CHANGES = shlex.quote(f":(exclude){TOOL_RESULTS_DIR}")
# Leaves /opt/opensandbox alone: under a network policy it is a volume that no snapshot
# holds, so clearing it would not make the save any smaller.
PURGE_PIP_CACHE = "pip cache purge >/dev/null 2>&1; true"


class OpenedWorkspace(NamedTuple):
    session: OpenSandboxSession
    population_unfinished: bool


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


async def execute_workspace_command(
    session: OpenSandboxSession,
    command: str,
    *,
    workspace_commands,
    timeout_seconds: float = WORKSPACE_COMMAND_TIMEOUT_SECONDS,
) -> Dict[str, Any]:
    sandbox_id = session.environment_id
    if workspace_commands is None:
        raise OpenSandboxError("workspace commands require a database")
    stale_after = timedelta(seconds=2 * timeout_seconds)

    async def execute():
        claim = {"_id": sandbox_id, "command_id": uuid4().hex}
        created_at = _utcnow()
        try:
            try:
                # The backend can die after dispatch, before it sees the outcome.
                await workspace_commands.update_one(
                    {
                        "_id": sandbox_id,
                        "$or": [
                            {"expires_at": {"$lte": created_at}},
                            # Written before claims carried their own expiry, all for
                            # commands with the default deadline.
                            {
                                "expires_at": {"$exists": False},
                                "created_at": {"$lte": created_at - _WORKSPACE_COMMAND_STALE_AFTER},
                            },
                        ],
                    },
                    {
                        "$set": {
                            "command_id": claim["command_id"],
                            "created_at": created_at,
                            "expires_at": created_at + stale_after,
                        }
                    },
                    upsert=True,
                )
            except DuplicateKeyError as exc:
                # Claims written before timestamps were added need a full grace period.
                await workspace_commands.update_one(
                    {"_id": sandbox_id, "created_at": {"$exists": False}},
                    {"$set": {"created_at": created_at}},
                )
                raise OpenSandboxError(
                    f"workspace command is still running or its outcome is unknown in "
                    f"sandbox {sandbox_id}; retry after the command claim expires"
                ) from exc
        except PyMongoError as exc:
            raise OpenSandboxError(
                f"could not reserve a workspace command in sandbox {sandbox_id}: {exc}"
            ) from exc

        # A delayed Mongo acknowledgment must leave time for execd to receive and run Git.
        dispatch_deadline = created_at + stale_after - timedelta(
            seconds=timeout_seconds + REQUEST_TIMEOUT_SECONDS
        )
        if _utcnow() >= dispatch_deadline:
            raise OpenSandboxError(
                f"workspace command reservation arrived late in sandbox {sandbox_id}"
            )

        result = await session.execute_command(command, WORKDIR, timeout_seconds=timeout_seconds)
        if result.get("outcome_unknown"):
            logger.error(
                "[OPENSANDBOX] workspace blocked project_id=%s sandbox=%s "
                "reason=command_outcome_unknown — workspace commands can retry after the claim expires",
                session.project_id,
                sandbox_id,
            )
        else:
            try:
                await workspace_commands.delete_one(claim)
            except PyMongoError as exc:
                logger.warning(
                    "[OPENSANDBOX] could not release workspace command project_id=%s "
                    "sandbox=%s: %s",
                    session.project_id,
                    sandbox_id,
                    exc,
                )
        return result

    task = asyncio.create_task(execute())
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        # Cancelling the HTTP waiter does not stop Git in execd. Keep the caller's
        # workspace lock until the command answers, even after repeated cancellation.
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


def prepare_workspace(created: bool) -> str:
    # The marker goes before the store: a sandbox left holding the store without it
    # would never get the project's saved files.
    command = (
        f"mkdir -p {WORKDIR} && (test -d {CHECKPOINT_GIT_DIR} || "
        f"{{ {MARK_POPULATION} && git init -q --bare {CHECKPOINT_GIT_DIR}; }}) && "
        f"{_REPORT_POPULATION}"
    )
    # No process survives into a new sandbox, so every lock its snapshot carried is dead.
    return f"{command} && {_FIND_LOCKS} -delete" if created else command


async def open_workspace(
    api: OpenSandboxAPI, sandbox_id: str, project_id: str, *, created: bool
) -> OpenedWorkspace:
    """Raises unless the sandbox's agent answers and its workspace is ready."""
    await api.wait_for_agent(sandbox_id, budget_seconds=AGENT_READY_BUDGET_SECONDS)
    session = OpenSandboxSession(api, sandbox_id, project_id)
    prepared = await session.execute_command(
        prepare_workspace(created=created), "/", timeout_seconds=WORKSPACE_COMMAND_TIMEOUT_SECONDS
    )
    if prepared.get("exit_code") != 0:
        raise OpenSandboxError(
            f"workspace preparation failed in {sandbox_id}: {prepared.get('stderr')}"
        )
    unfinished = POPULATION_UNFINISHED in str(prepared.get("stdout") or "")
    return OpenedWorkspace(session, unfinished)


def run_branch(run_id: Optional[str]) -> Optional[str]:
    if isinstance(run_id, str) and _RUN_ID.fullmatch(run_id):
        return f"run-{run_id}"
    return None


def checkpoint_command(label: str, branch: Optional[str] = None) -> str:
    message = shlex.quote(label or "checkpoint")
    return (
        f"{_REMOVE_STALE_LOCKS}; "
        f"{_switch_head(branch) if branch else ''}"
        f"{_GIT} add -A -f . && "
        f"{_GIT} commit -q --allow-empty --no-verify -m {message} && "
        f"{_GIT} rev-parse HEAD"
    )


def _switch_head(branch: str) -> str:
    # Moves HEAD alone, never the files, so the commit that follows records the folder as it is.
    # A missing branch starts at HEAD's commit; while the store has no commit yet, the first
    # commit creates it.
    ref = shlex.quote(f"refs/heads/{branch}")
    return (
        f"{{ {_GIT} rev-parse -q --verify {ref} >/dev/null || "
        f"! {_GIT} rev-parse -q --verify HEAD >/dev/null || {_GIT} update-ref {ref} HEAD; }} && "
        f"{_GIT} symbolic-ref HEAD {ref} && "
    )


def restore_command(commit: str) -> str:
    return (
        f"{_REMOVE_STALE_LOCKS}; {_require_checkpoints([commit])}; "
        f"{_GIT} read-tree -u --reset {shlex.quote(commit)} && {_GIT} clean -q -f -d -x"
    )


def checkpoint_missing(result: Dict[str, Any]) -> bool:
    return (
        result.get("exit_code") == 1
        and str(result.get("stdout") or "").strip() == CHECKPOINT_MISSING
    )


def _require_checkpoints(commits: List[str]) -> str:
    # `cat-file -e` exits 1, silently, for an id the store lacks and 128 when the store
    # itself is unusable: only the first means the point was recorded elsewhere.
    ids = " ".join(shlex.quote(commit) for commit in commits)
    return (
        f'for c in {ids}; do {_GIT} cat-file -e "$c"; s=$?; [ $s -eq 0 ] && continue; '
        f"[ $s -eq 1 ] && echo {CHECKPOINT_MISSING}; exit $s; done"
    )


def changes_command(from_commit: str, to_commit: Optional[str]) -> str:
    # By default git prints non-ASCII names as quoted octal escapes and a rename
    # as one line with two paths; this keeps one plain UTF-8 path per line.
    end = _tree(to_commit) if to_commit else "HEAD"
    diff = (
        f"{_GIT} -c core.quotePath=false diff --name-status --no-renames "
        f"{_tree(from_commit)} {end} -- {NOT_TASK_CHANGES}"
    )
    stored = [commit for commit in (from_commit, to_commit) if commit and commit != EMPTY_CHECKPOINT]
    return f"{_require_checkpoints(stored)}; {diff}" if stored else diff


def _tree(commit: str) -> str:
    return EMPTY_TREE if commit == EMPTY_CHECKPOINT else shlex.quote(commit)


def parse_checkpoint(stdout: str) -> Optional[str]:
    lines = [line.strip() for line in (stdout or "").splitlines() if line.strip()]
    if lines and _COMMIT_ID.fullmatch(lines[-1]):
        return lines[-1]
    return None


def parse_committed_paths(stdout: str) -> Set[str]:
    # The command stream ends the output with a line break, so what follows the last NUL is
    # no name. execd also ends a line at a CR, which comes back as a line break: a name
    # holding a CR matches no record.
    return set((stdout or "").split("\0")[:-1])
