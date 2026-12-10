import posixpath
import re
import shlex
from typing import Any, AsyncIterator, Dict, List, Optional, Union

from sandbox.session import SandboxListingError, SandboxReadError, UnreadableName

from .api import OpenSandboxAPI, OpenSandboxError
from .file_edit import FileEditError, apply_file_edit

WORKDIR = "/workdir"
AppFactory_DIR = ".AppFactory"
TOOL_RESULTS_DIR = f"{AppFactory_DIR}/tool_results"
# execd runs every path it is given through Go's os.Expand, which has no escape: a "$"
# this matches turns the name into another one or into an error; any other "$" is kept.
_EXPANDED_BY_EXECD = re.compile(r"\$[A-Za-z0-9_{*#$@!?-]")


def resolve_path(path: str) -> str:
    return posixpath.normpath(posixpath.join(WORKDIR, path or "."))


def expanded_by_execd(path: str) -> bool:
    return _EXPANDED_BY_EXECD.search(path) is not None


class OpenSandboxSession:
    def __init__(self, api: OpenSandboxAPI, sandbox_id: str, project_id: str):
        self._api = api
        self.environment_id: Optional[str] = sandbox_id
        self.project_id = project_id

    async def execute_command(
        self,
        command: str,
        cwd: str = WORKDIR,
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        target = resolve_path(cwd)
        if expanded_by_execd(target):
            return _failed(_expansion_refusal(cwd, "folder"))
        return await self._api.run_command(
            self.environment_id,
            command,
            cwd=target,
            timeout_seconds=timeout_seconds,
            project_id=self.project_id,
        )

    async def read_file_bytes(self, path: str) -> bytes:
        target = resolve_path(path)
        if expanded_by_execd(target):
            raise UnreadableName(_expansion_refusal(path, "read"))
        try:
            data = await self._api.download_file(self.environment_id, target)
        except OpenSandboxError as exc:
            raise SandboxReadError(str(exc)) from exc
        if data is None:
            raise SandboxReadError(f"{path}: no such file or directory")
        return data

    async def read_file(self, path: str) -> str:
        return (await self.read_file_bytes(path)).decode("utf-8", errors="replace")

    async def write_file(self, path: str, content: Union[str, bytes]) -> Dict[str, Any]:
        target = resolve_path(path)
        if expanded_by_execd(target):
            return _failed(_expansion_refusal(path, "write"))
        data = content if isinstance(content, bytes) else content.encode("utf-8")
        try:
            await self._api.upload_file(self.environment_id, target, data)
        except OpenSandboxError as exc:
            return _refused(str(exc))
        return {"status": "success", "path": path}

    async def write_file_stream(
        self, path: str, chunks: AsyncIterator[bytes], *, size: int | None = None
    ) -> None:
        target = resolve_path(path)
        if expanded_by_execd(target):
            raise OpenSandboxError(_expansion_refusal(path, "write"))
        await self._api.upload_file_stream(self.environment_id, target, chunks, size=size)

    async def delete_file(self, path: str) -> Dict[str, Any]:
        target = resolve_path(path)
        if expanded_by_execd(target):
            return _failed(_expansion_refusal(path, "delete"))
        try:
            await self._api.delete_file(self.environment_id, target)
        except OpenSandboxError as exc:
            return _refused(str(exc))
        return {"status": "success", "path": path}

    async def list_files(self, path: str = ".") -> List[str]:
        target = resolve_path(path)
        if expanded_by_execd(target):
            raise UnreadableName(_expansion_refusal(path, "folder"))
        try:
            entries = await self._api.list_directory(self.environment_id, target)
        except OpenSandboxError as exc:
            raise SandboxListingError(str(exc)) from exc
        return [_entry_name(entry) for entry in entries]

    async def find_replace_file(
        self,
        path: str,
        search_text: str,
        replace_text: str,
        which_match: Optional[str] = None,
    ) -> Dict[str, Any]:
        target = resolve_path(path)
        if expanded_by_execd(target):
            return _failed(_expansion_refusal(path, "write"))
        try:
            data = await self._api.download_file(self.environment_id, target)
            if data is None:
                return _refused(f"{path}: no such file or directory")
            updated = apply_file_edit(
                data.decode("utf-8"),
                path=path,
                search=search_text,
                replace=replace_text,
                which_match=which_match,
            )
            mode = await self._api.file_mode(self.environment_id, target)
            await self._api.upload_file(
                self.environment_id, target, updated.encode("utf-8"), mode=mode
            )
        except UnicodeDecodeError:
            return _refused(f"{path} is not UTF-8 text")
        except (OpenSandboxError, FileEditError) as exc:
            return _refused(str(exc))
        return {"status": "success", "path": path}

    async def close(self) -> None:
        """Holds nothing of its own; the manager saves and removes the sandbox."""


def _entry_name(entry: Dict[str, Any]) -> str:
    name = posixpath.basename(str(entry.get("path") or "").rstrip("/"))
    return f"{name}/" if entry.get("type") == "directory" else name


_BASH_HINT = {
    "read": "read it with cat {0}",
    "write": "write it with printf ... > {0}; bash refuses cat writes",
    "delete": "delete it with rm {0}",
    "folder": "list it with ls {0}, or run a command in it with cd {0} && ...",
}


def _expansion_refusal(path: str, kind: str) -> str:
    quoted = shlex.quote(path)
    return (
        f"{path}: refused, because the sandbox reads its '$' as an environment variable "
        f"and would use another path. Handle this name in bash, in single quotes: {quoted} "
        f"({_BASH_HINT[kind].format(quoted)})"
    )


def _failed(detail: str) -> Dict[str, Any]:
    # No error_type: this call can never pass as given, and an infra label would keep the
    # task waiting for it to, then fail the task as a sandbox outage.
    return {"stdout": "", "stderr": detail, "exit_code": 1}


def _refused(detail: str) -> Dict[str, Any]:
    return {**_failed(detail), "error_type": "unavailable"}
