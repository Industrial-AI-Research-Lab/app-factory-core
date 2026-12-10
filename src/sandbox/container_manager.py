from typing import Awaitable, Callable, Dict, Any, Optional, Tuple, Union
import asyncio
from utils.project_paths import is_opensandbox_root_path, workspace_path
import logging

from .session import SessionUnavailableError, session_unavailable_message
from .s3_transfer import (
    SandboxS3MissingError,
    SandboxS3SessionUnavailableError,
    SandboxS3SizeError,
    SandboxS3TransferError,
    SandboxS3UnavailableError,
    write_s3_file,
)
from .signed_urls import scrub_signed_urls


logger = logging.getLogger(__name__)


class ContainerManager:
    sandbox_provider = "opensandbox"

    def __init__(
        self,
        enabled: bool = True,
        artifact_store=None,
        archive_store=None,
    ):
        """``archive_store`` downloads files spilled to object storage into a sandbox
        being populated; without it, each download builds one from the environment."""
        self.enabled = enabled
        self.containers: Dict[str, Dict[str, Any]] = {}
        self.artifact_store = artifact_store
        self.archive_store = archive_store
        # Told ``(project_id, "opened" | "closed", details)`` when a project's own sandbox
        # opens or is saved and removed; a sandbox opened only to read saved files tells
        # nothing. A failing listener is logged and never fails the open or the close.
        self.on_sandbox_change: Optional[
            Callable[[str, str, Dict[str, Any]], Awaitable[None]]
        ] = None
        # After a failed recovery every sandbox call for this project fails fast until
        # message revert, snapshot restore or an explicit /recover clears it;
        # get_or_create never does.
        self._session_unavailable: Dict[str, str] = {}
        self._creation_locks: Dict[str, asyncio.Lock] = {}

        logger.info(f"ContainerManager initialized (enabled={enabled})")

    def mark_session_unavailable(self, project_id: str, *, reason: str) -> None:
        buckets = getattr(self, "_session_unavailable", None)
        if buckets is None:
            buckets = {}
            self._session_unavailable = buckets
        buckets[project_id] = reason or "unavailable"

    def clear_session_unavailable(self, project_id: str) -> None:
        buckets = getattr(self, "_session_unavailable", None)
        if buckets is not None:
            buckets.pop(project_id, None)

    def session_unavailable_reason(self, project_id: str) -> Optional[str]:
        buckets = getattr(self, "_session_unavailable", None) or {}
        return buckets.get(project_id)

    def _unavailable_container_result(
        self, project_id: str, reason: str
    ) -> Dict[str, Any]:
        return {
            "project_id": project_id,
            "client": None,
            "status": "unavailable",
            "error": session_unavailable_message(reason),
            "environment_id": None,
            "repo_path": None,
        }

    def _session_unavailable_tool_result(
        self,
        project_id: str,
        container: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        from schemas.infra_error import InfraErrorType

        unavailable = self.session_unavailable_reason(project_id)
        if not unavailable and not (
            container and container.get("status") == "unavailable"
        ):
            return None
        reason = unavailable or "unavailable"
        return {
            "stdout": "",
            "stderr": session_unavailable_message(reason),
            "exit_code": 1,
            "session_state": "unavailable",
            "error_type": InfraErrorType.SESSION_UNAVAILABLE.value,
            "code": InfraErrorType.SESSION_UNAVAILABLE.value,
        }

    async def get_or_create_container(self, project_id: str) -> Dict:
        if not self.enabled:
            logger.warning("Container execution disabled. Using simulation.")
            return {"project_id": project_id, "status": "simulated"}

        unavailable = self.session_unavailable_reason(project_id)
        if unavailable:
            logger.warning(
                "[SESSION_UNAVAILABLE] refuse get_or_create project_id=%s reason=%s",
                project_id,
                unavailable,
            )
            return self._unavailable_container_result(project_id, unavailable)

        if project_id in self.containers:
            return self.containers[project_id]
        locks = getattr(self, "_creation_locks", None)
        if locks is None:
            locks = {}
            self._creation_locks = locks
        async with locks.setdefault(project_id, asyncio.Lock()):
            unavailable = self.session_unavailable_reason(project_id)
            if unavailable:
                logger.warning(
                    "[SESSION_UNAVAILABLE] project_id=%s reason=%s — became unavailable while waiting",
                    project_id,
                    unavailable,
                )
                return self._unavailable_container_result(project_id, unavailable)
            if project_id in self.containers:
                return self.containers[project_id]
            return await self._open_session(project_id)

    async def _open_session(self, project_id: str) -> Dict:
        """Provider override point: called only when containers are enabled, the
        project has no live session and is not locked out."""
        raise NotImplementedError

    async def execute_in_container(
        self,
        project_id: str,
        command: str,
        cwd: str = "/workdir",
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            return blocked

        container = await self.get_or_create_container(project_id)
        # The project may have been locked while get_or_create waited its turn.
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            return blocked

        client = container.get("client")

        if not client:
            return {
                "stdout": "",
                "stderr": "Container not available",
                "exit_code": 1,
                "error_type": "unavailable",
            }

        # Redacted even at debug level: raising the log level to chase a sandbox
        # problem should not be the thing that copies a signed URL into the logs.
        logger.debug(f"Executing in {project_id}: {scrub_signed_urls(command)}")
        result = await client.execute_command(
            command, cwd=cwd, timeout_seconds=timeout_seconds
        )

        logger.debug(f"Exit code: {result.get('exit_code', -1)}")
        return result

    async def fetch_storage_object(
        self,
        project_id: str,
        blob_store,
        object_key: str,
        path: str,
        *,
        expected_size: Optional[int],
        timeout_seconds: float,
    ) -> int:
        path = workspace_path(path)
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            raise SandboxS3SessionUnavailableError(blocked["stderr"])
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            raise SandboxS3SessionUnavailableError(blocked["stderr"])
        session = container.get("client")
        if session is None:
            raise SandboxS3UnavailableError("Container not available")
        try:
            return await write_s3_file(
                session,
                blob_store,
                object_key,
                path,
                expected_size=expected_size,
                timeout_seconds=timeout_seconds,
            )
        except SandboxS3TransferError as exc:
            logger.warning("[SANDBOX_S3] project_id=%s path=%s — %s", project_id, path, exc)
            raise

    async def write_file_in_container(
        self,
        project_id: str,
        path: str,
        content: Union[str, bytes],
        sync_to_db: bool = True,
        creator: Optional[Dict[str, Any]] = None,
        run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """``bytes`` only with ``sync_to_db=False``: the file record keeps text."""
        original_path = path
        try:
            path = workspace_path(path)
        except ValueError as exc:
            return {
                "status": "error",
                "error": str(exc),
                "path": original_path,
            }
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            return blocked
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            return blocked
        client = container.get("client")

        if not client:
            return {
                "stdout": "",
                "stderr": "Container not available",
                "exit_code": 1,
                "error_type": "unavailable",
            }

        logger.info(f"[ARTIFACT] Writing file in {project_id}: {path}")
        result = await client.write_file(path, content)

        # Sync to DB for persistence (DB-first principle)
        # Note: write_file returns {"status": "success"} not exit_code
        write_success = (
            result.get("status") == "success" or result.get("exit_code", 1) == 0
        )
        logger.info(
            f"[ARTIFACT] Write result: {result}, success={write_success}, has_store={self.artifact_store is not None}, sync_to_db={sync_to_db}"
        )
        if sync_to_db and self.artifact_store and write_success:
            try:
                # save_file can refuse by return value (spill fail, revision budget);
                # surfacing that as tool error stops edit/create from claiming success
                # while only the sandbox holds the new bytes.
                sync = await self.artifact_store.save_file(
                    project_id, path, content, run_id=run_id, creator=creator
                )
                if sync.get("status") in {"created", "updated"}:
                    logger.debug(f"Artifact synced to DB: {project_id}/{path}")
                else:
                    reason = sync.get("reason") or sync.get("status")
                    logger.warning(
                        "[ARTIFACT_SYNC_FAIL] save_file did not persist %s/%s (%s) — container has the file but the DB does not; revert/restore will diverge from the container state",
                        project_id,
                        path,
                        reason,
                    )
                    return {
                        "status": "error",
                        "path": path,
                        "error": f"ArtifactStore did not persist file ({reason})",
                        "reason": reason,
                        "sandbox_written": True,
                    }
            except Exception as exc:
                logger.exception(
                    "[ARTIFACT_SYNC_FAIL] save_file failed for %s/%s — container has the file but DB sync did not complete; revert/restore will diverge from the container state",
                    project_id,
                    path,
                )
                return {
                    "status": "error",
                    "path": path,
                    "error": f"ArtifactStore sync failed: {exc}",
                    "reason": "artifact_sync_exception",
                    "sandbox_written": True,
                }

        return result

    async def read_file_bytes_from_container(
        self,
        project_id: str,
        path: str,
    ) -> bytes:
        path = workspace_path(path)
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        client = container.get("client")
        if not client:
            raise RuntimeError("Container not available for read_file_bytes")
        if not hasattr(client, "read_file_bytes"):
            raise RuntimeError("Sandbox client cannot read raw bytes")
        logger.debug(f"Reading bytes from {project_id}: {path}")
        data = await client.read_file_bytes(path)
        if data is None:
            raise RuntimeError(f"Empty byte read for {path}")
        return bytes(data)

    async def read_file_from_container(
        self, project_id: str, path: str
    ) -> str:
        path = workspace_path(path)
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        client = container.get("client")

        if not client:
            # Same as list/write/bash: no live sandbox is infra, not a DB hit.
            raise RuntimeError("Container not available for read_file")

        logger.debug(f"Reading file from {project_id}: {path}")
        try:
            content = await client.read_file(path)
            if content is None:
                content = ""

            return content
        except TimeoutError:
            # Timed-out call must not masquerade as artifact content for the gate.
            raise
        except ConnectionError:
            raise
        except Exception:
            # Session refuse / Not connected / other IO: same as timeout — do not
            # clear infra pending with a DB artifact success.
            raise

    async def download_spilled_file(
        self,
        path: str,
        archive_ref_id: str,
        storage,
        session,
        *,
        budget_seconds: int = 3600,
    ) -> Optional[str]:
        """Use the session being opened to avoid reacquiring its project lock."""
        from storage.archive_store import ArchiveStore

        try:
            path = workspace_path(path)
        except ValueError as exc:
            logger.warning("[RECOVERY] refuse hydrate path %r: %s", path, exc)
            return f"path rejected: {exc}"

        archive_store = self.archive_store or ArchiveStore.from_env(storage)
        if not archive_store.is_configured():
            logger.warning(
                "[RECOVERY] cannot hydrate %s: object storage not configured", path
            )
            return "object storage not configured"
        record = await archive_store.get_ref(archive_ref_id)
        object_key = (record or {}).get("object_key")
        if not object_key:
            logger.warning(
                "[RECOVERY] cannot hydrate %s: ref %s has no stored object",
                path,
                archive_ref_id,
            )
            return "no_stored_object"
        try:
            head = await archive_store.head_blob(object_key)
        except Exception as exc:
            logger.error(
                "[RECOVERY] head failed hydrating %s (ref=%s): %s",
                path,
                archive_ref_id,
                exc,
            )
            return "checking the stored object failed"
        if head is None:
            logger.warning(
                "[RECOVERY] object gone for %s (ref=%s) — skipping",
                path,
                archive_ref_id,
            )
            return "object_gone"
        expected = head.get("ContentLength") if isinstance(head, dict) else None
        if not isinstance(expected, int) or isinstance(expected, bool) or expected < 0:
            expected = record.get("size_bytes")
        if not isinstance(expected, int) or isinstance(expected, bool) or expected < 0:
            expected = None

        try:
            downloaded = await write_s3_file(
                session,
                archive_store,
                object_key,
                path,
                expected_size=expected,
                timeout_seconds=budget_seconds,
            )
        except SandboxS3MissingError:
            logger.warning("[RECOVERY] object disappeared hydrating %s (ref=%s)", path, archive_ref_id)
            return "object_gone"
        except SandboxS3SizeError as exc:
            logger.error("[RECOVERY] hydrate size mismatch path=%s ref=%s actual=%s expected=%s",
                         path, archive_ref_id, exc.actual, exc.expected)
            if exc.actual == 0:
                return "the download wrote no bytes"
            return f"the download stopped at {exc.actual} of {exc.expected} bytes"
        except SandboxS3TransferError as exc:
            logger.error("[RECOVERY] hydrate failed path=%s ref=%s: %s", path, archive_ref_id, exc)
            return str(exc)
        logger.info(
            "[RECOVERY] hydrated %s (%d B) from ref %s",
            path,
            downloaded,
            archive_ref_id,
        )
        return None

    async def list_files_in_container(
        self, project_id: str, path: str = "."
    ) -> list:
        # OpenSandbox root spellings (/workdir, ./workdir) peel to empty; list
        # those as ".". Nested /workdir/workdir stays folder workdir (same as
        # workspace_path). Absolute "/" is a valid list parent for /rooted.py.
        if path in (".", "", None):
            path = "."
        elif path == "/":
            path = "/"
        else:
            rel = (path or "").strip().replace("\\", "/").rstrip("/") or "."
            if rel == "workdir" and not is_opensandbox_root_path(path):
                path = "workdir"
            else:
                try:
                    path = workspace_path(path)
                except ValueError as exc:
                    # Only empty OpenSandbox roots (/workdir, ./workdir) list as
                    # "."; outside-root escapes must keep raising (same refuse as read).
                    if "is empty" in str(exc):
                        path = "."
                    else:
                        raise
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            raise SessionUnavailableError(
                self.session_unavailable_reason(project_id) or "unavailable"
            )
        client = container.get("client")

        if not client:
            # Same as write/bash: no live sandbox is infra, not a DB listing success.
            raise RuntimeError("Container not available for list_files")

        files = await client.list_files(path)
        return files

    async def delete_file_in_container(
        self,
        project_id: str,
        path: str,
        sync_to_db: bool = True,
    ) -> Dict[str, Any]:
        original_path = path
        try:
            path = workspace_path(path)
        except ValueError as exc:
            return {
                "status": "error",
                "error": str(exc),
                "path": original_path,
            }
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            return blocked
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            return blocked
        client = container.get("client")
        if not client:
            return {
                "stdout": "",
                "stderr": "Container not available",
                "exit_code": 1,
                "error_type": "unavailable",
            }

        result = await client.delete_file(path)

        delete_success = (
            result.get("status") == "success" or result.get("exit_code", 1) == 0
        )
        if sync_to_db and self.artifact_store and delete_success:
            try:
                # False means no live row for this path (never tracked / already
                # soft-deleted) — sandbox and Mongo already agree; only raises
                # (e.g. AliasScanIncomplete) are sync failures.
                deleted = await self.artifact_store.delete_file(project_id, path)
            except Exception as exc:
                logger.exception(
                    "[ARTIFACT_SYNC_FAIL] delete_file failed for %s/%s — container "
                    "removed the file but DB sync did not complete; revert/restore "
                    "will diverge from the container state",
                    project_id,
                    path,
                )
                return {
                    "status": "error",
                    "path": path,
                    "error": f"ArtifactStore sync failed: {exc}",
                    "reason": "artifact_sync_exception",
                    "sandbox_deleted": True,
                }
            if deleted:
                logger.debug(f"Artifact deleted from DB: {project_id}/{path}")
            else:
                logger.debug(
                    "ArtifactStore delete_file returned False for %s/%s — no live row",
                    project_id,
                    path,
                )

        return result

    async def find_replace_in_file(
        self,
        project_id: str,
        path: str,
        search_text: str,
        replace_text: str,
        which_match: Optional[str] = None,
        sync_to_db: bool = True,
        creator: Optional[Dict[str, Any]] = None,
        run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        original_path = path
        try:
            path = workspace_path(path)
        except ValueError as exc:
            return {
                "status": "error",
                "error": str(exc),
                "path": original_path,
            }
        blocked = self._session_unavailable_tool_result(project_id)
        if blocked:
            return blocked
        container = await self.get_or_create_container(project_id)
        blocked = self._session_unavailable_tool_result(project_id, container)
        if blocked:
            return blocked
        client = container.get("client")
        if not client:
            return {
                "stdout": "",
                "stderr": "Container not available",
                "exit_code": 1,
                "error_type": "unavailable",
            }

        result = await client.find_replace_file(
            path, search_text, replace_text, which_match
        )

        replace_success = (
            result.get("status") == "success" or result.get("exit_code", 1) == 0
        )
        if sync_to_db and self.artifact_store and replace_success:
            try:
                updated_content = await client.read_file(path)
                # Empty string is a valid post-replace body (replace-all-with-"");
                # only a missing read must block claiming sync success.
                if updated_content is None:
                    logger.warning(
                        "[ARTIFACT_SYNC_FAIL] post-replace read returned empty for "
                        "%s/%s — container has the replace but DB sync cannot run; "
                        "revert/restore will diverge from the container state",
                        project_id,
                        path,
                    )
                    return {
                        "status": "error",
                        "path": path,
                        "error": "Post-replace read returned no content",
                        "reason": "post_replace_read_empty",
                        "sandbox_written": True,
                    }
                sync = await self.artifact_store.save_file(
                    project_id,
                    path,
                    updated_content,
                    run_id=run_id,
                    creator=creator,
                )
                if sync.get("status") in {"created", "updated"}:
                    logger.debug(f"Updated artifact synced to DB: {project_id}/{path}")
                else:
                    reason = sync.get("reason") or sync.get("status")
                    logger.warning(
                        "[ARTIFACT_SYNC_FAIL] save_file did not persist %s/%s after find-replace (%s) — container has the file but the DB does not; revert/restore will diverge from the container state",
                        project_id,
                        path,
                        reason,
                    )
                    return {
                        "status": "error",
                        "path": path,
                        "error": f"ArtifactStore did not persist file ({reason})",
                        "reason": reason,
                        "sandbox_written": True,
                    }
            except Exception as exc:
                logger.exception(
                    "[ARTIFACT_SYNC_FAIL] save_file failed for %s/%s after find-replace — container has the file but DB sync did not complete; revert/restore will diverge from the container state",
                    project_id,
                    path,
                )
                return {
                    "status": "error",
                    "path": path,
                    "error": f"ArtifactStore sync failed: {exc}",
                    "reason": "artifact_sync_exception",
                    "sandbox_written": True,
                }

        return result

    async def get_container_status(self, project_id: str) -> Dict[str, Any]:
        info = self.containers.get(project_id) or {}
        # Presence in ``containers`` alone is not enough: a simulated stub
        # (client=None) must not skip hydrate/recovery and then report file
        # writes as success without a live session.
        is_active = bool(info.get("client")) and info.get("status") not in (
            "simulated",
            "unavailable",
        )
        return {
            "project_id": project_id,
            "active": is_active,
            "branch": f"AppFactory-{project_id}",
            "enabled": self.enabled,
            "environment_id": info.get("environment_id"),
            "repo_path": None,
            "sandbox_provider": self.sandbox_provider,
        }

    async def cleanup_container(self, project_id: str, keep_for_review: bool = True):
        raise NotImplementedError

    async def close_all(self, keep_for_review: bool = True):
        raise NotImplementedError

    async def health(self) -> Dict[str, Any]:
        raise NotImplementedError

    async def get_logs(
        self, project_id: str = None, environment_id: str = None
    ) -> Dict[str, Any]:
        raise NotImplementedError

    async def checkpoint_workspace(self, project_id: str, label: str) -> Optional[str]:
        raise NotImplementedError

    async def checkpoint_action(
        self,
        project_id: str,
        label: str,
        *,
        branch: Optional[str],
        last_commit: Optional[Dict[str, Any]],
    ) -> Tuple[Optional[str], str]:
        raise NotImplementedError

    async def restore_workspace_checkpoint(self, project_id: str, commit: str) -> None:
        raise NotImplementedError

    async def list_workspace_changes(
        self, project_id: str, from_commit: str, to_commit: Optional[str]
    ) -> list:
        raise NotImplementedError

    async def list_workspace_files(self, project_id: str, *, saved: bool = False) -> Dict[str, Any]:
        raise NotImplementedError

    async def open_workspace_file(self, project_id: str, path: str, *, saved: bool = False) -> Any:
        raise NotImplementedError

    async def open_workspace_tree(self, project_id: str) -> Any:
        raise NotImplementedError

    def recovery_needed(self, project_id: str) -> bool:
        raise NotImplementedError

    async def reset_environment(self, project_id: str) -> None:
        try:
            await self.cleanup_container(project_id, keep_for_review=True)
        except Exception as exc:
            logger.warning(
                "[SANDBOX] project_id=%s — closing the session before a reset failed: %s",
                project_id,
                exc,
            )
