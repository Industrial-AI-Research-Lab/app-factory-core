import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional

from sandbox.spilled_files import SPILLED_COPY_GONE
from utils.project_paths import workspace_path

from .api import OpenSandboxError
from .provision import Opened
from .session import OpenSandboxSession, resolve_path
from .workspace import (
    UNMARK_POPULATION,
    WORKSPACE_COMMAND_TIMEOUT_SECONDS,
    OpenedWorkspace,
)

logger = logging.getLogger(__name__)

SpilledDownload = Callable[[OpenSandboxSession, Dict[str, Any]], Awaitable[Optional[str]]]


@dataclass
class Population:
    restored: int = 0
    skipped: List[Dict[str, str]] = field(default_factory=list)


async def restore_saved_files(
    artifact_store,
    download_spilled: SpilledDownload,
    project_id: str,
    opened: Opened,
    workspace: OpenedWorkspace,
) -> Optional[Population]:
    """None when the sandbox is not waiting for its copies or there is no file store. Only
    a sandbox no call has used yet is marked as waiting: any other holds the project's
    work, newer than the copies and minus the files it deleted."""
    if not workspace.population_unfinished:
        return None
    if artifact_store is None:
        logger.warning(
            "[OPENSANDBOX] no file store attached project_id=%s sandbox=%s — "
            "the sandbox opens without the project's saved files",
            project_id,
            opened.sandbox_id,
        )
        return None
    files = await saved_files(artifact_store, project_id)
    population = await populate(workspace.session, files, download_spilled)
    logger.info(
        "[OPENSANDBOX] restored saved files project_id=%s sandbox=%s from=%s "
        "restored=%d skipped=%d",
        project_id,
        opened.sandbox_id,
        opened.origin.value,
        population.restored,
        len(population.skipped),
    )
    for skipped in population.skipped:
        logger.warning(
            "[OPENSANDBOX] saved file not restored project_id=%s path=%s reason=%s",
            project_id,
            skipped["path"],
            skipped["error"],
        )
    return population


async def saved_files(artifact_store, project_id: str) -> List[Dict[str, Any]]:
    """The files a sandbox is populated with: the project's live file records,
    or the old context's artifacts when the project has no records at all."""
    files = await artifact_store.get_all_files(project_id)
    if files:
        return files
    return await _context_artifacts(artifact_store, project_id)


async def has_saved_files(artifact_store, project_id: str) -> bool:
    if await artifact_store.count_files(project_id):
        return True
    return bool(await _context_artifacts(artifact_store, project_id))


async def populate(
    session: OpenSandboxSession,
    files: List[Dict[str, Any]],
    download_spilled: SpilledDownload,
) -> Population:
    """Raises, naming the file, on any file that could not be written; only a spilled file
    with no stored copy left, any other record with no content, or a name the session will
    not send (a failed write with no error_type) is skipped. Of records that lead to one
    sandbox file only the first, the newest as get_all_files lists them, is written, or
    none if it is skipped. The marker stays set until every file is in."""
    population = Population()
    record_for_file: Dict[str, str] = {}
    for saved in files:
        path = saved.get("path")
        if not path:
            continue
        # get_all_files may still emit a legacy escape path that failed to
        # canonicalize; skip it here before resolve_path writes outside workdir
        # (deploy prepare is what fails loudly on the same row).
        try:
            path = workspace_path(path)
        except ValueError as exc:
            population.skipped.append({"path": saved.get("path"), "error": str(exc)})
            continue
        target = resolve_path(path)
        if target in record_for_file:
            logger.info(
                "[OPENSANDBOX] saved file not written project_id=%s path=%s — the same "
                "sandbox file %s as %s, listed before it",
                session.project_id,
                path,
                target,
                record_for_file[target],
            )
            continue
        record_for_file[target] = path
        if saved.get("spilled") and saved.get("archive_ref_id"):
            reason = await download_spilled(session, saved)
            if reason in SPILLED_COPY_GONE:
                population.skipped.append({"path": path, "error": reason})
                continue
            if reason is not None:
                raise OpenSandboxError(f"restoring {path} from object storage failed: {reason}")
            population.restored += 1
            continue
        content = saved.get("content")
        if content is None:
            population.skipped.append({"path": path, "error": "no_content"})
            continue
        written = await session.write_file(path, content)
        if written.get("status") == "success":
            population.restored += 1
        elif written.get("error_type"):
            raise OpenSandboxError(f"restoring {path} into the sandbox failed: {written.get('stderr')}")
        else:
            population.skipped.append({"path": path, "error": written.get("stderr")})
    await _run(session, UNMARK_POPULATION)
    return population


async def _context_artifacts(artifact_store, project_id: str) -> List[Dict[str, Any]]:
    storage = getattr(artifact_store, "storage", None)
    context = await storage.load_context(project_id) if storage is not None else None
    artifacts = (context or {}).get("artifacts") or []
    return [a for a in artifacts if a.get("path") and a.get("content") is not None]


async def _run(session: OpenSandboxSession, command: str) -> None:
    result = await session.execute_command(
        command, "/", timeout_seconds=WORKSPACE_COMMAND_TIMEOUT_SECONDS
    )
    if result.get("exit_code") != 0:
        raise OpenSandboxError(f"{command} failed: {result.get('stderr')}")
