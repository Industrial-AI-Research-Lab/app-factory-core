from typing import AsyncIterator


async def iter_artifact_paths(manager, project_id: str) -> AsyncIterator[str]:
    entries = await manager.list_files_in_container(project_id, ".")
    for entry in entries or []:
        name = (
            entry
            if isinstance(entry, str)
            else entry.get("path", entry.get("name", ""))
        )
        if not name or "/" in name:
            continue
        if isinstance(entry, dict) and entry.get("type") == "directory":
            continue
        yield name
