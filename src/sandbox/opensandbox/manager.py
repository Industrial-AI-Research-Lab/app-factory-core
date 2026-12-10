import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

from sandbox.container_manager import ContainerManager
from sandbox.session import CheckpointNotInSandbox, TaskChangesUnavailable
from sandbox.workspace_changes import parse_name_status

from .api import FileStream, OpenSandboxAPI, OpenSandboxError
from .config import OpenSandboxSettings, project_labels, snapshot_name, view_labels, view_request
from .daemon import SandboxDaemon
from .health import PROBE_SECONDS, SandboxHealth
from .logs import SandboxLogs
from .move_claim import MoveClaims
from .populate import has_saved_files, restore_saved_files
from .provision import find_or_create_sandbox, remove_new_sandbox
from .save_commit import LastCommits, commit_before_save
from .session import WORKDIR, OpenSandboxSession
from .workspace import (
    AGENT_READY_BUDGET_SECONDS,
    CLEAR_WORKSPACE,
    EMPTY_CHECKPOINT,
    PURGE_PIP_CACHE,
    changes_command,
    checkpoint_command,
    checkpoint_missing,
    execute_workspace_command,
    open_workspace,
    parse_checkpoint,
    restore_command,
)
from .workspace_files import (
    LISTING_LIMIT,
    WorkspaceTree,
    check_regular_file,
    walk_workspace,
    workspace_path,
)

logger = logging.getLogger(__name__)

_PURGE_TIMEOUT_SECONDS = 60.0
_SPILLED_DOWNLOAD_BUDGET_SECONDS = 3600
_ROUTE_LOST = "its egress sidecar no longer holds the port the server proxies to"
# A view lives as long as one request, yet a large download over a slow link takes tens of
# minutes; one past an hour was left by a backend that stopped mid-request.
_LEFT_VIEW_SECONDS = 3600.0
# A listing and a couple of downloads at once. Each view is a sandbox and its egress sidecar
# on a server that other stands share.
MAX_VIEWS_PER_PROJECT = 3


class SandboxNotReadable(OpenSandboxError):
    pass


class ViewsBusy(Exception):
    pass


class SavedView(NamedTuple):
    sandbox_id: str
    saved_at: Optional[str]


class OpenSandboxContainerManager(ContainerManager):
    """The server is the only record of a project's sandbox: the sandbox is found by
    its labels and saved state by its snapshot name, never through Mongo, so stands
    that share one database keep separate sandboxes as long as they use different
    servers or different ``OPENSANDBOX_SCOPE`` values.
    """

    def __init__(
        self,
        settings: OpenSandboxSettings,
        api: OpenSandboxAPI,
        daemon: SandboxDaemon,
        move_claims: Optional[MoveClaims],
        *,
        enabled: bool = True,
        workspace_commands=None,
        runs=None,
        artifact_store=None,
        archive_store=None,
        health_budget_seconds: float = PROBE_SECONDS,
    ):
        super().__init__(
            enabled=enabled,
            artifact_store=artifact_store,
            archive_store=archive_store,
        )
        self.settings = settings
        self.api = api
        self.daemon = daemon
        self.move_claims = move_claims
        self.logs = SandboxLogs(api)
        self._health = SandboxHealth(
            api, daemon, settings.url, budget_seconds=health_budget_seconds
        )
        self._open_locks: Dict[str, asyncio.Lock] = {}
        self._workspace_locks: Dict[str, asyncio.Lock] = {}
        self._workspace_commands = workspace_commands
        self.last_commits = LastCommits(runs)
        self.commit_workspace = True
        self._view_locks: Dict[str, asyncio.Lock] = {}
        self.moves: Dict[str, "asyncio.Task[str]"] = {}
        # Not read off ``containers``: the close at the end of work and the next open both
        # drop a failed entry before any open has succeeded.
        self._failed_opens: Set[str] = set()

    async def health(self) -> Dict[str, Any]:
        return await self._health.report(self.enabled)

    async def get_or_create_container(self, project_id: str) -> Dict[str, Any]:
        # The server keeps proxying to a stopped sandbox's old host port, which a new
        # sandbox of another project can be given, so a cached session is used only
        # while the server still reports its sandbox Running and its egress sidecar
        # still holds that port.
        observed = self.containers.get(project_id)
        async with self._open_locks.setdefault(project_id, asyncio.Lock()):
            entry = self.containers.get(project_id)
            if entry is not None and entry is observed and not await self._still_usable(project_id, entry):
                if self.containers.get(project_id) is entry:
                    del self.containers[project_id]
            if project_id in self.containers:
                return await super().get_or_create_container(project_id)
        return await super().get_or_create_container(project_id)

    async def _still_usable(self, project_id: str, entry: Dict[str, Any]) -> bool:
        # A failed open stays cached only for the calls already waiting on it; a later
        # call opens again, so an operator's fix takes effect without a backend restart.
        session = entry.get("client")
        if session is None:
            return False
        try:
            state = await self.api.sandbox_state(session.environment_id)
        except OpenSandboxError as exc:
            state = f"unconfirmed ({exc})"
        if state == "Running":
            route_lost = await self._route_lost(entry)
            if route_lost is None:
                return True
            state = f"Running, but {route_lost}"
        logger.warning(
            "[OPENSANDBOX] sandbox=%s project_id=%s is %s — its session is dropped and the "
            "project reopened",
            session.environment_id,
            project_id,
            state or "deleted",
        )
        return False

    async def _open_session(self, project_id: str) -> Dict[str, Any]:
        async with self._open_locks.setdefault(project_id, asyncio.Lock()):
            if project_id in self.containers:
                return self.containers[project_id]
            sandbox_id = created_from = None
            try:
                opened = await find_or_create_sandbox(
                    self.api,
                    self.daemon,
                    self.move_claims,
                    self.logs,
                    self.settings,
                    project_id,
                    self.moves,
                )
                sandbox_id, created_from = opened.sandbox_id, opened.created_from
                proxy_port = await self.daemon.proxy_port(sandbox_id)
                workspace = await open_workspace(
                    self.api, sandbox_id, project_id, created=created_from is not None
                )
                population = await restore_saved_files(
                    self.artifact_store, self._download_spilled, project_id, opened, workspace
                )
            except asyncio.CancelledError:
                if created_from is not None:
                    await remove_new_sandbox(self.api, project_id, sandbox_id)
                raise
            except Exception as exc:
                logger.error(
                    "[OPENSANDBOX] open failed project_id=%s reason=%s — sandbox unavailable",
                    project_id,
                    exc,
                )
                if created_from is not None:
                    await remove_new_sandbox(self.api, project_id, sandbox_id)
                self._failed_opens.add(project_id)
                self.containers[project_id] = {
                    "project_id": project_id,
                    "client": None,
                    "status": "simulated",
                    "error": str(exc),
                    "environment_id": None,
                    "repo_path": None,
                }
                return self.containers[project_id]
            self._failed_opens.discard(project_id)
            entry = self.containers[project_id] = {
                "project_id": project_id,
                "client": workspace.session,
                "status": "running",
                "branch": f"AppFactory-{project_id}",
                "environment_id": sandbox_id,
                "repo_path": None,
                "proxy_port": proxy_port,
                "opened_from": opened.origin.value,
                "populated": population is not None,
                "files_restored": population.restored if population else 0,
                "restore_skipped": population.skipped if population else [],
            }
            logger.info(
                "[OPENSANDBOX] session open project_id=%s sandbox=%s from=%s",
                project_id,
                sandbox_id,
                created_from or "running sandbox",
            )
        await self._tell(project_id, "opened", sandbox_id=sandbox_id)
        return entry

    async def _download_spilled(
        self, session: OpenSandboxSession, saved: Dict[str, Any]
    ) -> Optional[str]:
        return await self.download_spilled_file(
            saved["path"],
            saved["archive_ref_id"],
            getattr(self.artifact_store, "storage", None),
            session,
            budget_seconds=_SPILLED_DOWNLOAD_BUDGET_SECONDS,
        )

    async def cleanup_container(self, project_id: str, keep_for_review: bool = True):
        async with self._open_locks.setdefault(project_id, asyncio.Lock()):
            entry = self.containers.pop(project_id, None) or {}
            if entry.get("client") is None:
                entry = await self._moved_session(project_id)
            self.moves.pop(project_id, None)
            session = entry.get("client")
            if session is None:
                return
            sandbox_id = session.environment_id
            run_id = await self.last_commits.begin(project_id)
            commit = None
            try:
                if await self._reachable_for_save(project_id, sandbox_id, entry):
                    await self._purge_pip_cache(project_id, entry)
                    if self.commit_workspace:
                        commit = await commit_before_save(
                            session,
                            workspace_commands=self._workspace_commands,
                            project_id=project_id,
                            run_id=run_id,
                        )
                    else:
                        logger.info(
                            "[OPENSANDBOX] commit before save skipped project_id=%s sandbox=%s "
                            "— turned off for the backend's shutdown",
                            project_id,
                            sandbox_id,
                        )
                await self.logs.keep_before_close(project_id, sandbox_id)
                snapshot_id = await self.api.create_snapshot(
                    sandbox_id,
                    snapshot_name(self.settings, project_id),
                    budget_seconds=self.settings.snapshot_budget_seconds,
                )
                await self.api.delete_sandbox(sandbox_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "[OPENSANDBOX] save failed project_id=%s sandbox=%s reason=%s — "
                    "left running; the next open reattaches to it",
                    project_id,
                    sandbox_id,
                    exc,
                )
                return
            await self.last_commits.record(project_id, run_id, commit, snapshot_id)
            logger.info(
                "[OPENSANDBOX] saved project_id=%s sandbox=%s snapshot=%s commit=%s run_id=%s — "
                "sandbox removed",
                project_id,
                sandbox_id,
                snapshot_id,
                commit,
                run_id,
            )
        await self._tell(
            project_id, "closed", sandbox_id=sandbox_id, snapshot_id=snapshot_id, commit=commit
        )

    async def _tell(self, project_id: str, change: str, **details: Any) -> None:
        listener = self.on_sandbox_change
        if listener is None:
            return
        try:
            await listener(project_id, change, details)
        except Exception:
            logger.exception(
                "[OPENSANDBOX] project_id=%s — could not tell that its sandbox %s", project_id, change
            )

    async def _moved_session(self, project_id: str) -> Dict[str, Any]:
        """Waits for the project's move to end and returns a session on the sandbox it
        moved into; empty when there is no move or it failed."""
        move = self.moves.get(project_id)
        if move is None:
            return {}
        if not move.done():
            logger.info("[OPENSANDBOX] close of project_id=%s waits for its move", project_id)
        await asyncio.wait({move})
        if move.cancelled() or move.exception() is not None:
            return {}
        sandbox_id = move.result()
        return {
            "client": OpenSandboxSession(self.api, sandbox_id, project_id),
            "environment_id": sandbox_id,
            "proxy_port": await self.daemon.proxy_port(sandbox_id),
        }

    async def close_all(self, keep_for_review: bool = True):
        project_ids = list(self.containers)
        logger.info("[OPENSANDBOX] saving %d open sandboxes", len(project_ids))
        await asyncio.gather(
            *(self.cleanup_container(project_id, keep_for_review) for project_id in project_ids)
        )

    async def checkpoint_workspace(self, project_id: str, label: str) -> Optional[str]:
        commit, _ = await self.checkpoint_action(project_id, label, branch=None, last_commit=None)
        return commit

    async def checkpoint_action(
        self,
        project_id: str,
        label: str,
        *,
        branch: Optional[str],
        last_commit: Optional[Dict[str, Any]],
    ) -> Tuple[Optional[str], str]:
        if not self.enabled:
            logger.warning(
                "[OPENSANDBOX] checkpoint unavailable project_id=%s — sandbox disabled",
                project_id,
            )
            return None, "failed"
        async with self._workspace_locks.setdefault(project_id, asyncio.Lock()):
            source = await self._checkpoint_source(project_id, last_commit)
            if source == "last_commit":
                return last_commit["sha"], source
            if source == "empty":
                return EMPTY_CHECKPOINT, source
            result = await self._run_in_workspace(project_id, checkpoint_command(label, branch))
            commit = parse_checkpoint(str(result.get("stdout") or ""))
            if result.get("exit_code") != 0 or commit is None:
                logger.warning(
                    "[OPENSANDBOX] checkpoint failed project_id=%s label=%r exit=%s stderr=%.300s — "
                    "a revert to this point will not restore files",
                    project_id,
                    label,
                    result.get("exit_code"),
                    result.get("stderr"),
                )
                return None, "failed"
            return commit, source

    async def restore_workspace_checkpoint(self, project_id: str, commit: str) -> None:
        if not self.enabled:
            raise OpenSandboxError("workspace restore unavailable: sandbox disabled")
        async with self._workspace_locks.setdefault(project_id, asyncio.Lock()):
            if commit == EMPTY_CHECKPOINT:
                if not await self._has_workspace(project_id) and not await self._has_saved_files(project_id):
                    return
                command = CLEAR_WORKSPACE
            else:
                command = restore_command(commit)
            result = await self._run_in_workspace(project_id, command)
            if checkpoint_missing(result):
                logger.warning(
                    "[OPENSANDBOX] restore skipped project_id=%s commit=%s — the checkpoint is "
                    "not in this sandbox's store; the workspace is left as it is",
                    project_id,
                    commit,
                )
                raise CheckpointNotInSandbox(f"checkpoint {commit} is not in the sandbox")
            if result.get("exit_code") != 0:
                logger.warning(
                    "[OPENSANDBOX] restore failed project_id=%s commit=%s stderr=%.300s",
                    project_id,
                    commit,
                    result.get("stderr"),
                )
                raise OpenSandboxError(
                    f"restoring checkpoint {commit} failed: {result.get('stderr')}"
                )

    async def list_workspace_changes(
        self, project_id: str, from_commit: str, to_commit: Optional[str]
    ) -> List[Dict[str, str]]:
        if not self.enabled:
            raise TaskChangesUnavailable("Task changes are unavailable while the sandbox is disabled")
        if to_commit == from_commit:
            return []
        async with self._workspace_locks.setdefault(project_id, asyncio.Lock()):
            async with self._open_locks.setdefault(project_id, asyncio.Lock()):
                session = await self._running_session(project_id)
                if session is None:
                    if await self.api.newest_ready_snapshot(snapshot_name(self.settings, project_id)):
                        raise TaskChangesUnavailable(
                            "Task changes are unavailable while the sandbox is closed"
                        )
                    logger.warning(
                        "[OPENSANDBOX] no sandbox or snapshot project_id=%s — the task's "
                        "checkpoints are in no sandbox here",
                        project_id,
                    )
                    raise CheckpointNotInSandbox(f"project {project_id} has no sandbox or snapshot")
                result = await execute_workspace_command(
                    session,
                    changes_command(from_commit, to_commit),
                    workspace_commands=self._workspace_commands,
                )
        if checkpoint_missing(result):
            raise CheckpointNotInSandbox(
                f"checkpoint {from_commit} or {to_commit} is not in the sandbox"
            )
        if result.get("exit_code") != 0:
            logger.warning(
                "[OPENSANDBOX] listing changes failed project_id=%s from=%s stderr=%.300s",
                project_id,
                from_commit,
                result.get("stderr"),
            )
            raise OpenSandboxError(
                f"listing changes since {from_commit} failed: {result.get('stderr')}"
            )
        return parse_name_status(str(result.get("stdout") or ""))

    async def list_workspace_files(
        self, project_id: str, *, limit: int = LISTING_LIMIT, saved: bool = False
    ) -> Dict[str, Any]:
        """Reads the project's running sandbox; with ``saved``, its newest snapshot through a
        view sandbox removed right after. Without ``saved`` a closed project is never opened,
        since that costs a sandbox: it answers ``closed`` and when its files were saved."""
        if not self.enabled:
            return {"state": "none", "entries": [], "truncated": False}
        if saved:
            return await self._list_saved_files(project_id, limit)
        try:
            session = await self._running_session(project_id)
        except SandboxNotReadable as exc:
            logger.info("[OPENSANDBOX] project_id=%s — files not listed: %s", project_id, exc)
            # Not the newest snapshot's time: this sandbox may hold files newer than any snapshot.
            return _closed_listing(None)
        if session is None:
            snapshot = await self.api.newest_ready_snapshot(snapshot_name(self.settings, project_id))
            if snapshot is None:
                return {"state": "none", "entries": [], "truncated": False}
            return _closed_listing(snapshot)
        listing = await walk_workspace(self.api, session.environment_id, limit=limit)
        return {"state": "running", "entries": listing.entries, "truncated": listing.truncated}

    async def _list_saved_files(self, project_id: str, limit: int) -> Dict[str, Any]:
        view = await self._open_view(project_id)
        if view is None:
            return {"state": "none", "entries": [], "truncated": False}
        try:
            listing = await walk_workspace(self.api, view.sandbox_id, limit=limit)
        finally:
            await self._close_view(project_id, view.sandbox_id)
        return {
            "state": "saved",
            "saved_at": view.saved_at,
            "entries": listing.entries,
            "truncated": listing.truncated,
        }

    async def open_workspace_file(self, project_id: str, path: str, *, saved: bool = False) -> FileStream:
        """Raises WorkspacePathError for a path the user may not download and
        FileNotFoundError for a missing file. Without ``saved`` it raises SandboxNotReadable
        unless the project's sandbox is running; with it the file comes from the newest
        snapshot, through a view sandbox removed once the download closes."""
        absolute = workspace_path(path)
        if not self.enabled:
            raise SandboxNotReadable("the sandbox is disabled on this stand")
        if saved:
            return await self._open_saved_file(project_id, path, absolute)
        session = await self._running_session(project_id)
        if session is None:
            raise SandboxNotReadable(f"project {project_id} has no running sandbox")
        await check_regular_file(self.api, session.environment_id, absolute)
        stream = await self.api.open_download(session.environment_id, absolute)
        if stream is None:
            raise FileNotFoundError(path)
        return stream

    async def _open_saved_file(self, project_id: str, path: str, absolute: str) -> FileStream:
        view = await self._open_view(project_id)
        if view is None:
            raise FileNotFoundError(path)
        try:
            await check_regular_file(self.api, view.sandbox_id, absolute)
            stream = await self.api.open_download(view.sandbox_id, absolute)
            if stream is None:
                raise FileNotFoundError(path)
        except BaseException:
            await self._close_view(project_id, view.sandbox_id)
            raise

        async def close() -> None:
            try:
                await stream.close()
            finally:
                await self._close_view(project_id, view.sandbox_id)

        return FileStream(stream.size, stream.chunks, close)

    async def open_workspace_tree(self, project_id: str) -> Optional[WorkspaceTree]:
        """The project's files to read many at once: its running sandbox, else a view of its
        newest snapshot that the tree's close removes; None when it has neither or the
        sandbox is off on this stand. Raises SandboxNotReadable for a sandbox that is there
        but cannot be read: it may hold files newer than any snapshot."""
        if not self.enabled:
            return None
        session = await self._running_session(project_id)
        if session is not None:
            return WorkspaceTree(self.api, session.environment_id, "running")
        view = await self._open_view(project_id)
        if view is None:
            return None

        async def close() -> None:
            await self._close_view(project_id, view.sandbox_id)

        return WorkspaceTree(self.api, view.sandbox_id, "saved", close)

    async def _open_view(self, project_id: str) -> Optional[SavedView]:
        """A sandbox made from the project's newest snapshot to read its files; None when
        nothing is saved. It is never saved: a save would add an image layer to the
        project's snapshot on every look at its files."""
        snapshot = await self.api.newest_ready_snapshot(snapshot_name(self.settings, project_id))
        if snapshot is None:
            return None
        # Not the project's open lock: a view would wait behind the project's own save.
        async with self._view_locks.setdefault(project_id, asyncio.Lock()):
            await self._make_room_for_view(project_id)
            sandbox_id = await self.api.create_sandbox(
                view_request(self.settings, project_id, str(snapshot["id"])),
                budget_seconds=self.settings.create_budget_seconds,
            )
        try:
            await self.api.wait_for_agent(sandbox_id, budget_seconds=AGENT_READY_BUDGET_SECONDS)
        except BaseException:
            await self._close_view(project_id, sandbox_id)
            raise
        logger.info(
            "[OPENSANDBOX] view open project_id=%s sandbox=%s snapshot=%s",
            project_id,
            sandbox_id,
            snapshot["id"],
        )
        return SavedView(sandbox_id, snapshot.get("createdAt"))

    async def _close_view(self, project_id: str, sandbox_id: str) -> None:
        try:
            # A browser that drops the download cancels the request, and the view must go anyway.
            await asyncio.shield(self.api.delete_sandbox(sandbox_id))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "[OPENSANDBOX] could not remove view sandbox=%s project_id=%s: %s — the "
                "project's next view removes it once it is an hour old",
                sandbox_id,
                project_id,
                exc,
            )
            return
        logger.info("[OPENSANDBOX] view removed project_id=%s sandbox=%s", project_id, sandbox_id)

    async def _make_room_for_view(self, project_id: str) -> None:
        """Removes the project's views left behind and raises ViewsBusy while it has
        MAX_VIEWS_PER_PROJECT open. The server's list is the count, so a download whose
        close never ran ages out of it instead of holding its place until a restart."""
        try:
            views = await self.api.list_sandboxes(view_labels(self.settings, project_id))
        except OpenSandboxError as exc:
            logger.warning(
                "[OPENSANDBOX] could not list the views of project_id=%s: %s — this one opens "
                "without the limit check",
                project_id,
                exc,
            )
            return
        open_views = 0
        for view in views:
            age = _age_seconds(view.get("createdAt"))
            if age is None:
                continue
            if age > _LEFT_VIEW_SECONDS:
                await self._close_view(project_id, str(view["id"]))
            else:
                open_views += 1
        if open_views >= MAX_VIEWS_PER_PROJECT:
            raise ViewsBusy(f"project {project_id} already has {open_views} view sandboxes open")

    async def _running_session(self, project_id: str) -> Optional[OpenSandboxSession]:
        """A session on the project's running sandbox that is never cached, opened or
        moved; None when the server has no sandbox for the project. Raises
        SandboxNotReadable for one that is not running, or whose proxied port another
        sandbox may now hold."""
        sandbox = await self.api.find_sandbox(project_labels(self.settings, project_id))
        if sandbox is None:
            return None
        state = sandbox.get("status", {}).get("state")
        if state != "Running":
            raise SandboxNotReadable(f"sandbox {sandbox['id']} is {state}")
        if not await self.daemon.route_held(str(sandbox["id"])):
            raise SandboxNotReadable(f"sandbox {sandbox['id']} is Running, but {_ROUTE_LOST}")
        return OpenSandboxSession(self.api, sandbox["id"], project_id)

    def recovery_needed(self, project_id: str) -> bool:
        """True after a failed open or a lockout. A closed session is no reason to
        recover: every open brings the work back by itself. Answered from this process's
        memory only, never the server: the project card asks on every load."""
        return bool(self.session_unavailable_reason(project_id)) or project_id in self._failed_opens

    async def get_container_status(self, project_id: str) -> Dict[str, Any]:
        status = await super().get_container_status(project_id)
        kept = self.logs.kept(project_id)
        # The project page shows the sandbox log only while the project has an environment
        # id. ``active`` stays False, so nothing tries to work in the deleted sandbox.
        if kept and not status.get("environment_id"):
            status["environment_id"] = kept.sandbox_id
        return status

    async def get_logs(
        self, project_id: Optional[str] = None, environment_id: Optional[str] = None
    ) -> Dict[str, Any]:
        session = (self.containers.get(project_id) or {}).get("client")
        return await self.logs.read(project_id, session.environment_id if session else None)

    async def _route_lost(self, entry: Dict[str, Any]) -> Optional[str]:
        """Why the server's proxy may no longer lead to this session's sandbox; None
        while it does, as for a sandbox with no egress sidecar to lose."""
        port = entry.get("proxy_port")
        if port is None:
            return None
        try:
            if await self.daemon.sidecar_holds(entry["environment_id"], port):
                return None
        except OpenSandboxError as exc:
            return f"its egress sidecar is unconfirmed ({exc})"
        return _ROUTE_LOST

    async def _reachable_for_save(
        self, project_id: str, sandbox_id: str, entry: Dict[str, Any]
    ) -> bool:
        # Sent to a stopped sandbox, or past a sidecar that is gone, a command could
        # reach another project's sandbox through its old port, as
        # get_or_create_container explains.
        state = await self.api.sandbox_state(sandbox_id)
        reason = await self._route_lost(entry) if state == "Running" else f"its state is {state}"
        if reason is None:
            return True
        logger.warning(
            "[OPENSANDBOX] pip cache purge and commit before save skipped project_id=%s "
            "sandbox=%s: %s — saving it as it is",
            project_id,
            sandbox_id,
            reason,
        )
        return False

    async def _purge_pip_cache(self, project_id: str, entry: Dict[str, Any]) -> None:
        sandbox_id = entry["environment_id"]
        purged = await entry["client"].execute_command(
            PURGE_PIP_CACHE, "/", timeout_seconds=_PURGE_TIMEOUT_SECONDS
        )
        if purged.get("exit_code") != 0:
            logger.warning(
                "[OPENSANDBOX] pip cache purge before save failed project_id=%s "
                "sandbox=%s stderr=%.300s — saving it with the cache",
                project_id,
                sandbox_id,
                purged.get("stderr"),
            )

    async def _has_sandbox(self, project_id: str) -> bool:
        if (self.containers.get(project_id) or {}).get("client") is not None:
            return True
        return bool(await self.api.find_sandbox(project_labels(self.settings, project_id)))

    async def _has_workspace(self, project_id: str) -> bool:
        if await self._has_sandbox(project_id):
            return True
        name = snapshot_name(self.settings, project_id)
        return bool(await self.api.newest_ready_snapshot(name))

    async def _checkpoint_source(
        self, project_id: str, last_commit: Optional[Dict[str, Any]]
    ) -> str:
        # A sandbox that still exists may hold changes made after its last save.
        if await self._has_sandbox(project_id):
            return "sandbox"
        newest = await self.api.newest_ready_snapshot(snapshot_name(self.settings, project_id))
        saved = last_commit or {}
        if newest and saved.get("sha") and saved.get("snapshot_id") == str(newest["id"]):
            return "last_commit"
        # A project whose files live only in the database gets a sandbox holding them, so
        # the point it records brings those files back instead of clearing the workspace.
        if not newest and not await self._has_saved_files(project_id):
            return "empty"
        return "opened"

    async def _has_saved_files(self, project_id: str) -> bool:
        return self.artifact_store is not None and await has_saved_files(
            self.artifact_store, project_id
        )

    async def _run_in_workspace(self, project_id: str, command: str) -> Dict[str, Any]:
        container = await self.get_or_create_container(project_id)
        session = container.get("client")
        if session is None:
            return {
                "stdout": "",
                "stderr": container.get("error") or "sandbox unavailable",
                "exit_code": 1,
            }
        return await execute_workspace_command(
            session, command, workspace_commands=self._workspace_commands
        )


def _closed_listing(snapshot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    saved_at = snapshot.get("createdAt") if snapshot else None
    return {"state": "closed", "saved_at": saved_at, "entries": [], "truncated": False}


def _age_seconds(created_at: Any) -> Optional[float]:
    """None for a time that does not parse: such a view is neither removed nor counted, so
    a time the server writes some other way cannot lock a project's saved files for good."""
    try:
        created = datetime.fromisoformat(str(created_at).replace("Z", "+00:00"))
    except ValueError:
        return None
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - created).total_seconds()
