import posixpath
from collections import deque
from contextlib import aclosing
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Optional

from .api import FileStream
from .session import AppFactory_DIR, TOOL_RESULTS_DIR, WORKDIR, expanded_by_execd

IGNORED_NAMES = frozenset({".git", "node_modules", "__pycache__", ".venv", ".cache"})
LISTING_LIMIT = 5000


class WorkspacePathError(ValueError):
    pass


@dataclass(frozen=True)
class WorkspaceListing:
    entries: List[Dict[str, Any]]
    truncated: bool


async def workspace_entries(
    api: Any, sandbox_id: str, shown: Callable[[str], bool]
) -> AsyncIterator[Dict[str, Any]]:
    """The entries whose path from the workdir ``shown`` keeps, level by level and by name
    within a level. It lists one folder level per call, so a folder left out is never read:
    one ``node_modules`` holds more entries than every other file of a project."""
    folders = deque([WORKDIR])
    while folders:
        folder = folders.popleft()
        prefix = f"{folder}/"
        listed = await api.list_directory(sandbox_id, folder)
        for item in sorted(listed, key=lambda item: str(item.get("path") or "")):
            path = str(item.get("path") or "")
            name = path[len(prefix):]
            if not path.startswith(prefix) or not name or "/" in name or name in IGNORED_NAMES:
                continue
            relative = path[len(WORKDIR) + 1:]
            if not shown(relative):
                continue
            readable = _unreadable_name(path) is None
            yield {
                "path": relative,
                "type": item.get("type"),
                "size": item.get("size"),
                "modified_at": item.get("modified_at"),
                "readable": readable,
            }
            if item.get("type") == "directory" and readable:
                folders.append(path)


async def walk_workspace(api: Any, sandbox_id: str, *, limit: int = LISTING_LIMIT) -> WorkspaceListing:
    entries: List[Dict[str, Any]] = []
    async with aclosing(workspace_entries(api, sandbox_id, _listed_in_files)) as walk:
        async for entry in walk:
            if len(entries) >= limit:
                return WorkspaceListing(entries, truncated=True)
            entries.append(entry)
    return WorkspaceListing(entries, truncated=False)


async def downloadable_files(api: Any, sandbox_id: str) -> AsyncIterator[Dict[str, Any]]:
    """The files the ZIP holds, with no limit on their number: those the Files tab offers to
    download, less AppFactory's own folder."""
    async with aclosing(workspace_entries(api, sandbox_id, _packed_in_zip)) as walk:
        async for entry in walk:
            if entry["type"] == "file" and entry["readable"]:
                yield entry


class WorkspaceTree:
    """A sandbox's workdir opened to read many of its files; ``close`` must be awaited
    once they are read. ``source`` is ``running`` for the project's own sandbox and
    ``saved`` for a view of its newest snapshot."""

    def __init__(
        self,
        api: Any,
        sandbox_id: str,
        source: str,
        on_close: Optional[Callable[[], Awaitable[None]]] = None,
    ):
        self._api = api
        self._sandbox_id = sandbox_id
        self.source = source
        self._on_close = on_close

    async def close(self) -> None:
        if self._on_close is not None:
            await self._on_close()

    def files(self) -> AsyncIterator[Dict[str, Any]]:
        return downloadable_files(self._api, self._sandbox_id)

    async def open(self, path: str) -> Optional[FileStream]:
        """The file at ``path`` from ``files``, checked the way a single download is; None
        when it is gone or no longer a regular file reached through real folders."""
        absolute = f"{WORKDIR}/{path}"
        try:
            await check_regular_file(self._api, self._sandbox_id, absolute)
        except (FileNotFoundError, WorkspacePathError):
            return None
        return await self._api.open_download(self._sandbox_id, absolute)


# Of AppFactory's own folder the Files tab lists only the tool results, since a big tool result
# is downloaded from there. A ".AppFactory" deeper down is the user's own folder.
def _listed_in_files(relative: str) -> bool:
    return not _inside(relative, AppFactory_DIR) or relative == AppFactory_DIR or _inside(relative, TOOL_RESULTS_DIR)


def _packed_in_zip(relative: str) -> bool:
    return not _inside(relative, AppFactory_DIR)


def _inside(relative: str, folder: str) -> bool:
    return relative == folder or relative.startswith(f"{folder}/")


async def check_regular_file(api: Any, sandbox_id: str, absolute: str) -> None:
    """Raises unless ``absolute`` is a regular file reached through real folders only:
    execd follows symbolic links when it serves a download, so a link anywhere on the
    way, the workdir included, could hand out a file from outside the workdir."""
    if not absolute.startswith(f"{WORKDIR}/"):
        raise WorkspacePathError(f"not a path inside the workdir: {absolute!r}")
    relative = absolute[len(WORKDIR) + 1:]
    parts = relative.split("/")
    paths = [WORKDIR] + [f"{WORKDIR}/{'/'.join(parts[: index + 1])}" for index in range(len(parts))]
    infos = await api.file_infos(sandbox_id, paths)
    if infos is None or any(path not in infos for path in paths):
        raise FileNotFoundError(relative)
    if any((infos[path] or {}).get("type") == "symlink" for path in paths):
        raise WorkspacePathError(f"{relative} goes through a symbolic link")
    if (infos[absolute] or {}).get("type") != "file":
        raise WorkspacePathError(f"{relative} is not a regular file")


def workspace_path(path: str) -> str:
    """Unlike the agent's tools, which resolve any path, a user's download may not leave
    the workdir: an absolute path or a ``..`` that climbs out raises WorkspacePathError,
    as does a name execd cannot open as given."""
    if not path or "\x00" in path or path.startswith("/"):
        raise WorkspacePathError(f"not a path inside the workdir: {path!r}")
    relative = posixpath.normpath(path)
    if relative == "." or relative == ".." or relative.startswith("../"):
        raise WorkspacePathError(f"not a path inside the workdir: {path!r}")
    unreadable = _unreadable_name(relative)
    if unreadable:
        raise WorkspacePathError(f"{path!r} cannot be downloaded: {unreadable}")
    return f"{WORKDIR}/{relative}"


def _unreadable_name(path: str) -> Optional[str]:
    """Why execd cannot open ``path`` by this name; None when it can."""
    if expanded_by_execd(path):
        return "the sandbox reads its '$' as an environment variable, so it cannot open it by this name"
    if "\ufffd" in path:
        # execd's JSON puts U+FFFD in place of name bytes that are not UTF-8, so the
        # listed name is not the file's real one.
        return "its name is not UTF-8, so the sandbox cannot open it by the name it lists"
    return None
