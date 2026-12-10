from typing import Any, Dict, List, Optional, Protocol, runtime_checkable

from schemas.infra_error import InfraErrorType

UNAVAILABLE = "unavailable"


class SandboxListingError(RuntimeError):
    """The sandbox refused a listing outright — the path is a file, or absent.

    Distinct from "the directory is empty", which is a plain empty list. Callers
    that cannot tell the two apart report "nothing found" for a path they never
    managed to open.
    """


class SandboxReadError(RuntimeError):
    """The sandbox refused a read (missing path, is a directory, session refuse) or
    could not be reached for it.

    Must not become success-with-empty-content: that looks like a real empty file
    to the agent and to the terminal gate.
    """


class UnreadableName(SandboxReadError, SandboxListingError):
    """Refused for the path's name alone, before the sandbox was asked, so other paths
    can still be read or listed."""


class CheckpointNotInSandbox(RuntimeError):
    """The checkpoint was recorded somewhere this sandbox never was: under another
    provider, on another stand, or for a project with no sandbox here at all."""


class TaskChangesUnavailable(RuntimeError):
    """Only the open sandbox can list them, and nothing opens it just to answer."""


class SessionUnavailableError(RuntimeError):
    """The project is locked out after a failed open or recovery; not an empty workspace."""

    def __init__(self, reason: str = "unavailable") -> None:
        self.reason = reason or "unavailable"
        super().__init__(self.reason)


def session_unavailable_message(detail: str, *, tool_id: Optional[str] = None) -> str:
    prefix = f"{tool_id}: " if tool_id else ""
    if detail.startswith("sandbox session unavailable (") and detail.endswith(
        "restore the environment (/recover) then resume the project"
    ):
        return prefix + detail
    return (
        f"{prefix}sandbox session unavailable ({detail}); "
        "restore the environment (/recover) then resume the project"
    )


def structured_session_unavailable_error(
    *,
    timeout_seconds: float = 0.0,
    project_id: Optional[str] = None,
    run_id: Optional[str] = None,
    tool_call_id: Optional[str] = None,
    environment_id: Optional[str] = None,
    tool_id: str = "run_command",
    detail: str = "unavailable",
) -> Dict[str, Any]:
    return {
        "status": "error",
        "error": session_unavailable_message(detail, tool_id=tool_id),
        "error_type": InfraErrorType.SESSION_UNAVAILABLE.value,
        "code": InfraErrorType.SESSION_UNAVAILABLE.value,
        "tool_id": tool_id,
        "timeout_seconds": float(timeout_seconds),
        "command_state": UNAVAILABLE,
        "session_state": UNAVAILABLE,
        "recovery_ok": False,
        "project_id": project_id,
        "run_id": run_id,
        "tool_call_id": tool_call_id,
        "environment_id": environment_id,
    }


@runtime_checkable
class SandboxSession(Protocol):
    """Commands return ``stdout``/``stderr``/``exit_code``; file edits return
    ``status="success"``; either adds ``error_type="unavailable"`` when the sandbox
    refused the call. A command whose connection was lost after it started, and that
    is known to be no longer running, adds ``error_type="connection_error"``: it may
    have made changes. ``read_file`` and ``list_files`` raise ``SandboxReadError`` and
    ``SandboxListingError`` instead of returning empty.

    A command whose wait ran out while it may still be running is returned with
    ``outcome_unknown=True``. A sandbox that kills the command at the deadline returns
    an ordinary result.
    """

    environment_id: Optional[str]

    async def execute_command(
        self,
        command: str,
        cwd: str = "/workdir",
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Dict[str, Any]: ...

    async def read_file(self, path: str) -> str: ...

    async def write_file(self, path: str, content: str) -> Dict[str, Any]: ...

    async def delete_file(self, path: str) -> Dict[str, Any]: ...

    async def list_files(self, path: str = ".") -> List[str]: ...

    async def find_replace_file(
        self,
        path: str,
        search_text: str,
        replace_text: str,
        which_match: Optional[str] = None,
    ) -> Dict[str, Any]: ...

    async def close(self) -> None: ...
