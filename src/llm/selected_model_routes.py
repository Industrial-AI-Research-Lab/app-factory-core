from copy import deepcopy
import os

ROUTE_BINDINGS = "bifrost_selected_routes"


class SelectedModelRoute(str):
    """Keep an explicit route distinct from an older canonical ID with the same spelling."""

    def strip(self, chars=None):
        return SelectedModelRoute(super().strip(chars))


def selected_route_document(document):
    metadata = document.get("metadata") or {}
    bindings = [
        *(metadata.get(ROUTE_BINDINGS) or []),
        *(metadata.get("bifrost_legacy_model_values") or []),
    ]
    if not bindings:
        return document
    result = deepcopy(document)
    for binding in bindings:
        node = result
        path = binding["path"]
        try:
            for key in path[:-1]:
                node = node[int(key)] if isinstance(node, list) else node[key]
            if node.get(path[-1]) == binding["route"]:
                node[path[-1]] = SelectedModelRoute(binding["route"])
        except (KeyError, IndexError, TypeError, AttributeError):
            continue
    return result


def model_paths(document, path=()):
    from config.bifrost_route_backfill import MODEL_FIELDS, NESTED_FIELDS

    if isinstance(document, list):
        for index, value in enumerate(document):
            yield from model_paths(value, (*path, str(index)))
    elif isinstance(document, dict):
        for key, value in document.items():
            current = (*path, key)
            if key in MODEL_FIELDS or (path and path[-1] == "models"):
                if isinstance(value, str):
                    yield current, value
            elif key == "assistant_model" and isinstance(value, dict):
                if value.get("connection_slug") == "system":
                    yield from model_paths(value, current)
            elif key == "plugins" and isinstance(value, dict):
                yield from model_paths(
                    value.get("context_compaction"), (*current, "context_compaction")
                )
            elif (
                key == "models"
                or key in NESTED_FIELDS
                or (path and path[-1] in {"agent_configs", "agents"})
            ):
                yield from model_paths(value, current)


async def bind_selected_model_routes(storage, document, tenant_id, *, selections=None):
    if os.getenv("USE_BIFROST", "false").lower() != "true":
        return document
    from config.bifrost_route_backfill import has_own_connection

    store = getattr(storage, "tenant_llm_connection_store", None)
    if store is None:
        return document
    status = await storage.db.system_info.find_one({"_id": "llm_system_catalog"}) or {}
    generation = status.get("active_catalog_generation")
    if not generation:
        return document
    own = await has_own_connection(storage.db, tenant_id)
    rows = await store.get_catalog_generation("__system__", "system", generation)
    routes = {row["native_model_id"] for row in rows}
    bindings = {
        tuple(b["path"]): b
        for b in (document.get("metadata") or {}).get(ROUTE_BINDINGS, [])
    }
    for path, model in model_paths(document if selections is None else selections):
        if own and path[0] != "assistant_model":
            continue
        bindings.pop(path, None)
        if model in routes:
            bindings[path] = {"path": list(path), "route": model}
    if not bindings and ROUTE_BINDINGS not in (document.get("metadata") or {}):
        return document
    result = deepcopy(document)
    result["metadata"] = {
        **(document.get("metadata") or {}),
        ROUTE_BINDINGS: list(bindings.values()),
    }
    return selected_route_document(result)


async def read_system_model_routes(storage, document, tenant_id):
    if not document or os.getenv("USE_BIFROST", "false").lower() != "true":
        return document
    from config.bifrost_route_backfill import has_own_connection, pin_document

    if await has_own_connection(storage.db, tenant_id):
        return selected_route_document(document)
    status = await storage.db.system_info.find_one({"_id": "llm_system_catalog"}) or {}
    aliases = status.get("legacy_model_routes") or {}
    if aliases:
        document = pin_document(
            selected_route_document(document),
            status.get("legacy_routing_provider") or "openrouter",
            [],
            known_providers=status.get("known_routing_providers") or [],
            legacy_routes=aliases,
        )
    return selected_route_document(document)


async def selected_catalog_model(storage, model, tenant_id):
    if not model:
        return model
    return (await bind_selected_model_routes(storage, {"model": model}, tenant_id))[
        "model"
    ]
