import asyncio
import logging
from contextlib import AsyncExitStack
from enum import Enum
from typing import Any, Awaitable, Dict, List, NamedTuple, Optional, Set

from .api import OpenSandboxAPI, OpenSandboxError, preferred_sandbox
from .config import (
    MOVED_FROM_LABEL,
    OpenSandboxSettings,
    create_request,
    project_labels,
    retired_labels,
    snapshot_name,
)
from .daemon import SandboxDaemon
from .logs import SandboxLogs
from .move import move_sandbox
from .move_claim import MoveClaims

logger = logging.getLogger(__name__)

_REMOVAL_GRACE_SECONDS = 10.0
# The open lists the project's sandboxes again after taking the move claim and after
# one of them disappears; a project whose sandboxes keep changing past that is refused.
_OPEN_PASSES = 4
# The Docker runtime's states for a sandbox whose container has exited.
_STOPPED_STATES = ("Failed", "Terminated")


class Origin(str, Enum):
    RUNNING = "running"
    MOVED = "moved"
    SNAPSHOT = "snapshot"
    IMAGE = "image"


class Opened(NamedTuple):
    sandbox_id: str
    origin: Origin
    # What the sandbox was just created from; None when it already holds the project's
    # work, running or moved into from one that stopped.
    created_from: Optional[str]


async def find_or_create_sandbox(
    api: OpenSandboxAPI,
    daemon: SandboxDaemon,
    claims: Optional[MoveClaims],
    logs: SandboxLogs,
    settings: OpenSandboxSettings,
    project_id: str,
    moves: Dict[str, "asyncio.Task[str]"],
) -> Opened:
    """Raises when the project's sandbox can be neither used nor moved. A move it starts
    runs on after its caller gives up and stays in ``moves`` for the project's close, even
    once it ends; a later open of the project waits for it there while it runs."""
    opened = await _open(api, daemon, claims, logs, settings, project_id, moves)
    await _remove_retired(api, settings, project_id)
    return opened


async def _open(
    api: OpenSandboxAPI,
    daemon: SandboxDaemon,
    claims: Optional[MoveClaims],
    logs: SandboxLogs,
    settings: OpenSandboxSettings,
    project_id: str,
    moves: Dict[str, "asyncio.Task[str]"],
) -> Opened:
    moving = moves.get(project_id)
    if moving is not None and not moving.done():
        # The claim's holder is this process, so a claim that reads stale would let this
        # open take it over from the process's own running move and move a second time.
        return Opened(await asyncio.shield(moving), Origin.MOVED, None)
    labels = project_labels(settings, project_id)
    graced: Set[str] = set()
    async with AsyncExitStack() as stack:
        claim = None
        for _ in range(_OPEN_PASSES):
            sandboxes = await api.list_sandboxes(labels)
            copies = _unfinished_move_copies(sandboxes)
            if copies and claim is None:
                why = f"project {project_id} has a copy left by a move that did not finish"
                claim = await stack.enter_async_context(_claim(claims, settings, project_id, why))
                continue
            for copy in copies:
                await api.delete_sandbox(str(copy["id"]))
                logger.info(
                    "[OPENSANDBOX] removed sandbox=%s project_id=%s, "
                    "a copy left by a move that did not finish",
                    copy["id"],
                    project_id,
                )
            found = preferred_sandbox([s for s in sandboxes if s not in copies], labels)
            if found is None:
                return await _create(api, settings, project_id)
            found_id = str(found["id"])
            state = await api.wait_while_transient(
                found, budget_seconds=settings.create_budget_seconds
            )
            # Only a close pauses a sandbox: it snapshots it, then kills and removes it. So one
            # found Paused can read Running, then Failed, for a moment before it is gone.
            if (
                state is not None
                and (state != "Running" or found["status"]["state"] == "Paused")
                and found_id not in graced
            ):
                graced.add(found_id)
                if await api.removed_within(found_id, _REMOVAL_GRACE_SECONDS):
                    continue
            if state is None:
                continue
            if state == "Running":
                if await daemon.route_held(found_id):
                    return Opened(found_id, Origin.RUNNING, None)
                state = "Running without its egress sidecar"
            elif state not in _STOPPED_STATES:
                raise OpenSandboxError(
                    f"sandbox {found_id} is {state}; it may hold files newer than any "
                    "snapshot, so it is not replaced: save what it holds with docker cp, then "
                    "delete it (restarting it by hand can leave it without its egress rules)"
                )
            if claim is None:
                why = f"sandbox {found_id} is {state}"
                claim = await stack.enter_async_context(_claim(claims, settings, project_id, why))
                continue
            # A caller that gives up, as a file tool does at its deadline, must not take the
            # move with it: the next call would commit all over again. The claim goes with
            # the move, so another backend waits on it until the move ends.
            moving = asyncio.create_task(
                _under_claim(
                    stack.pop_all(),
                    move_sandbox(api, daemon, logs, settings, project_id, found_id, state, claim),
                ),
                name=f"opensandbox-move-{project_id}",
            )
            moves[project_id] = moving
            moving.add_done_callback(_retrieve_failure)
            return Opened(await asyncio.shield(moving), Origin.MOVED, None)
    raise OpenSandboxError(f"the sandboxes of project {project_id} kept changing while it opened")


async def _under_claim(claim: AsyncExitStack, move: Awaitable[str]) -> str:
    async with claim:
        return await move


def _retrieve_failure(move: "asyncio.Task[str]") -> None:
    # A caller that gave up never reads the failure. The move logs every OpenSandboxError
    # itself; anything else is a bug that would otherwise go unseen.
    failure = None if move.cancelled() else move.exception()
    if failure is not None and not isinstance(failure, OpenSandboxError):
        logger.error("[OPENSANDBOX] move failed unexpectedly: %r", failure, exc_info=failure)


def _claim(claims: Optional[MoveClaims], settings: OpenSandboxSettings, project_id: str, why: str):
    if claims is None:
        raise OpenSandboxError(
            f"{why}, and this process cannot move sandboxes: it was started without the database"
        )
    return claims.held(
        snapshot_name(settings, project_id), wait_seconds=settings.create_budget_seconds
    )


def _unfinished_move_copies(sandboxes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    # A move retires its source before the copy is ever used, so a copy whose source
    # is still the project's holds nothing the source does not.
    ids = {str(sandbox["id"]) for sandbox in sandboxes}
    return [
        sandbox
        for sandbox in sandboxes
        if (sandbox.get("metadata") or {}).get(MOVED_FROM_LABEL) in ids
    ]


async def _create(
    api: OpenSandboxAPI, settings: OpenSandboxSettings, project_id: str
) -> Opened:
    snapshot = await api.newest_ready_snapshot(snapshot_name(settings, project_id))
    snapshot_id = str(snapshot["id"]) if snapshot else None
    sandbox_id = await api.create_sandbox(
        create_request(settings, project_id, snapshot_id),
        budget_seconds=settings.create_budget_seconds,
    )
    if snapshot_id:
        return Opened(sandbox_id, Origin.SNAPSHOT, f"snapshot {snapshot_id}")
    return Opened(sandbox_id, Origin.IMAGE, f"image {settings.image}")


async def _remove_retired(
    api: OpenSandboxAPI, settings: OpenSandboxSettings, project_id: str
) -> None:
    try:
        for retired in await api.list_sandboxes(retired_labels(settings, project_id)):
            await api.delete_sandbox(str(retired["id"]))
            logger.info(
                "[OPENSANDBOX] removed retired sandbox=%s project_id=%s", retired["id"], project_id
            )
    except OpenSandboxError as exc:
        logger.warning(
            "[OPENSANDBOX] could not remove the retired sandboxes of project_id=%s: %s — "
            "the next open tries again",
            project_id,
            exc,
        )


async def remove_new_sandbox(api: OpenSandboxAPI, project_id: str, sandbox_id: str) -> None:
    # It holds nothing newer than the snapshot or image it came from, while a
    # stopped one left behind would make every later open move it.
    try:
        await api.delete_sandbox(sandbox_id)
    except OpenSandboxError as exc:
        logger.warning(
            "[OPENSANDBOX] could not remove sandbox=%s project_id=%s after the failed open: %s",
            sandbox_id,
            project_id,
            exc,
        )
