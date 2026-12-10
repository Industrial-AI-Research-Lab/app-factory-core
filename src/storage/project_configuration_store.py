"""Project configuration documents: one immutable workflow and agent set per project."""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any

from pymongo.errors import DuplicateKeyError


class ProjectConfigurationExistsError(RuntimeError):
    pass

_ORIGINS = frozenset({"project", "library"})


def prepare_project_configuration(document: dict[str, Any]) -> dict[str, Any]:
    """Raises ValueError for a shape the engine cannot run."""
    if not isinstance(document, dict):
        raise ValueError("project configuration must be an object")
    configuration_id = str(document.get("configuration_id") or document.get("_id") or "").strip()
    project_id = str(document.get("project_id") or "").strip()
    if not configuration_id or not project_id:
        raise ValueError("configuration_id and project_id are required")
    workflow = document.get("workflow")
    if not isinstance(workflow, dict):
        raise ValueError("workflow must be an object")
    agents = document.get("agents")
    if not isinstance(agents, list) or not agents:
        raise ValueError("agents must be a non-empty list")
    stored_agents: list[dict[str, Any]] = []
    seen: set[str] = set()
    for agent in agents:
        if not isinstance(agent, dict):
            raise ValueError("each agent must be an object")
        origin = agent.get("origin")
        if origin not in _ORIGINS:
            raise ValueError("agent origin must be project or library")
        agent_id = str(agent.get("agent_id") or "").strip()
        if not agent_id:
            raise ValueError("agent_id is required")
        if agent_id in seen:
            raise ValueError(f"duplicate agent_id {agent_id!r}")
        seen.add(agent_id)
        stored = deepcopy(agent)
        stored["agent_id"] = agent_id
        stored["origin"] = origin
        stored.setdefault("name", agent_id)
        stored_agents.append(stored)
    created_at = document.get("created_at") or datetime.now(timezone.utc)
    return {
        "_id": configuration_id,
        "configuration_id": configuration_id,
        "project_id": project_id,
        "tenant_id": document.get("tenant_id"),
        "workflow": deepcopy(workflow),
        "agents": stored_agents,
        "generator_id": document.get("generator_id"),
        "created_at": created_at,
    }


class ProjectConfigurationStore:
    def __init__(self, collection):
        self._collection = collection

    async def insert(self, document: dict[str, Any]) -> dict[str, Any]:
        doc = prepare_project_configuration(document)
        existing = await self._collection.find_one(
            {"$or": [{"_id": doc["_id"]}, {"project_id": doc["project_id"]}]}
        )
        if existing:
            raise ProjectConfigurationExistsError(
                f"project configuration for '{doc['project_id']}' already exists"
            )
        try:
            await self._collection.insert_one(deepcopy(doc))
        except DuplicateKeyError as exc:
            raise ProjectConfigurationExistsError(
                f"project configuration for '{doc['project_id']}' already exists"
            ) from exc
        return deepcopy(doc)

    async def get(self, configuration_id: str) -> dict[str, Any] | None:
        key = str(configuration_id or "").strip()
        if not key:
            return None
        doc = await self._collection.find_one({"_id": key})
        if doc is None:
            doc = await self._collection.find_one({"configuration_id": key})
        return deepcopy(doc) if isinstance(doc, dict) else None

    async def delete_by_project_ids(self, project_ids: list[str], session=None) -> int:
        if not project_ids:
            return 0
        result = await self._collection.delete_many(
            {"project_id": {"$in": list(project_ids)}},
            session=session,
        )
        return int(result.deleted_count)

    async def delete_by_project_id(self, project_id: str, session=None) -> int:
        key = str(project_id or "").strip()
        if not key:
            return 0
        return await self.delete_by_project_ids([key], session=session)
