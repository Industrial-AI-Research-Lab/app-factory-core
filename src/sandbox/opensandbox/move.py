import asyncio
import logging
import time
from contextlib import suppress
from typing import Optional

from .api import OpenSandboxAPI, OpenSandboxError
from .config import OpenSandboxSettings, create_request, project_labels, retire_patch
from .daemon import SandboxDaemon
from .logs import SandboxLogs
from .move_claim import MoveClaim
from .workspace import open_workspace

logger = logging.getLogger(__name__)

_MOVE_IMAGES = "AppFactory-sandbox-moves"


def move_image(sandbox_id: str) -> str:
    return f"{_MOVE_IMAGES}:{sandbox_id}"


async def move_sandbox(
    api: OpenSandboxAPI,
    daemon: SandboxDaemon,
    logs: SandboxLogs,
    settings: OpenSandboxSettings,
    project_id: str,
    old_id: str,
    state: str,
    claim: MoveClaim,
) -> str:
    """Moves everything the sandbox holds outside its volumes into a new sandbox, which
    the server creates in its usual order, egress rules first, and returns that one.
    The old sandbox is stopped if it still runs and is never started again; it is kept
    unless the new one is ready, and only then retired and removed."""
    image = move_image(old_id)
    started = time.monotonic()
    new_id: Optional[str] = None
    logger.info(
        "[OPENSANDBOX] moving project_id=%s sandbox=%s (%s) into a new sandbox",
        project_id,
        old_id,
        state,
    )
    try:
        await daemon.remove_image(image)
        # Docker pauses a running container only for the commit itself: anything still running
        # in it, like a command its dead sidecar cut off, would write on and be removed with it.
        await daemon.stop(old_id)
        await daemon.commit(old_id, image, budget_seconds=settings.snapshot_budget_seconds)
        claim.confirm()
        new_id = await api.create_sandbox(
            create_request(settings, project_id, None, moved_from=old_id, image=image),
            budget_seconds=settings.create_budget_seconds,
        )
        await open_workspace(api, new_id, project_id, created=True)
        claim.confirm()
        await _retire(api, settings, project_id, old_id)
    except asyncio.CancelledError:
        logger.warning(
            "[OPENSANDBOX] move interrupted project_id=%s sandbox=%s — "
            "the next open moves it again",
            project_id,
            old_id,
        )
        await _discard(api, daemon, claim, settings, project_id, old_id, new_id, image)
        raise
    except Exception as exc:
        logger.error(
            "[OPENSANDBOX] move failed project_id=%s sandbox=%s state=%s reason=%s — "
            "the sandbox is kept for the next open to move",
            project_id,
            old_id,
            state,
            exc,
        )
        await _discard(api, daemon, claim, settings, project_id, old_id, new_id, image)
        if isinstance(exc, OpenSandboxError):
            raise OpenSandboxError(
                f"sandbox {old_id} is {state} and could not be moved into a new sandbox: {exc}"
            ) from exc
        raise
    await logs.keep_before_close(project_id, old_id)
    try:
        await api.delete_sandbox(old_id)
    except OpenSandboxError as exc:
        logger.warning(
            "[OPENSANDBOX] could not remove sandbox=%s project_id=%s after moving it: %s — "
            "it is retired, and the next open removes it",
            old_id,
            project_id,
            exc,
        )
    logger.info(
        "[OPENSANDBOX] moved project_id=%s from=%s (%s) to=%s in %.1fs",
        project_id,
        old_id,
        state,
        new_id,
        time.monotonic() - started,
    )
    return new_id


async def _retire(
    api: OpenSandboxAPI, settings: OpenSandboxSettings, project_id: str, old_id: str
) -> None:
    try:
        await api.patch_metadata(old_id, retire_patch(project_id))
    except OpenSandboxError as exc:
        # The server may have stored the retire and lost only its answer, or the old sandbox
        # was removed: once the project's search misses it, the new one is all the project has.
        with suppress(OpenSandboxError):
            if not await _in_project(api, settings, project_id, old_id):
                logger.warning(
                    "[OPENSANDBOX] retiring sandbox=%s project_id=%s failed: %s — the project "
                    "no longer has it, so the move stands",
                    old_id,
                    project_id,
                    exc,
                )
                return
        raise


async def _in_project(
    api: OpenSandboxAPI, settings: OpenSandboxSettings, project_id: str, sandbox_id: str
) -> bool:
    project = await api.list_sandboxes(project_labels(settings, project_id))
    return sandbox_id in {str(sandbox["id"]) for sandbox in project}


async def _discard(
    api: OpenSandboxAPI,
    daemon: SandboxDaemon,
    claim: MoveClaim,
    settings: OpenSandboxSettings,
    project_id: str,
    old_id: str,
    new_id: Optional[str],
    image: str,
) -> None:
    try:
        # A process that took the move over removes what this attempt left itself.
        claim.confirm()
        if new_id is not None:
            if not await _in_project(api, settings, project_id, old_id):
                logger.warning(
                    "[OPENSANDBOX] sandbox=%s is no longer project_id=%s's, retired by a request "
                    "whose answer was lost or removed meanwhile — sandbox=%s holds its work and "
                    "the next call opens it",
                    old_id,
                    project_id,
                    new_id,
                )
                return
            await api.delete_sandbox(new_id)
        await daemon.remove_image(image)
    except OpenSandboxError as exc:
        logger.warning(
            "[OPENSANDBOX] could not remove what the failed move of project_id=%s left: %s — "
            "the next open does",
            project_id,
            exc,
        )
