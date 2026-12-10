from __future__ import annotations

from typing import Any, Callable


def validate_non_progressing_local_reference_cycles(
    schema: dict[str, Any], resolve_target: Callable[[dict[str, Any], str], Any]
) -> None:
    graph: dict[tuple[int, int], list[tuple[int, int]]] = {}
    pending = _all_schema_nodes(schema, schema)

    while pending:
        node, resource = pending.pop()
        if not isinstance(node, dict):
            continue
        if isinstance(node.get("$id"), str):
            resource = node
        state = (id(node), id(resource))
        if state in graph:
            continue
        targets = []
        for ref_resource, reference in _same_instance_references(node, resource):
            target = resolve_target(ref_resource, reference)
            if not isinstance(target, dict):
                continue
            target_resource = (
                target if isinstance(target.get("$id"), str) else ref_resource
            )
            target_state = (id(target), id(target_resource))
            targets.append(target_state)
            pending.append((target, target_resource))
        graph[state] = targets

    colors: dict[tuple[int, int], int] = {}
    for start in graph:
        if colors.get(start, 0) == 2:
            continue
        stack = [(start, False)]
        while stack:
            state, exiting = stack.pop()
            if exiting:
                colors[state] = 2
                continue
            color = colors.get(state, 0)
            if color == 1:
                raise ValueError(
                    "schema contains a non-progressing local reference cycle"
                )
            if color == 2:
                continue
            colors[state] = 1
            stack.append((state, True))
            stack.extend(
                (target, False)
                for target in reversed(graph.get(state, []))
                if colors.get(target, 0) != 2
            )


def _all_schema_nodes(
    schema: dict[str, Any], resource: dict[str, Any]
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    nodes = []
    visited: set[tuple[int, int]] = set()

    def collect(node: Any, current_resource: dict[str, Any]) -> None:
        if isinstance(node, list):
            for child in node:
                collect(child, current_resource)
            return
        if not isinstance(node, dict):
            return
        if isinstance(node.get("$id"), str):
            current_resource = node
        state = (id(node), id(current_resource))
        if state in visited:
            return
        visited.add(state)
        nodes.append((node, current_resource))
        for key in (
            "$defs",
            "definitions",
            "properties",
            "patternProperties",
            "dependentSchemas",
        ):
            children = node.get(key)
            if isinstance(children, dict):
                for child in children.values():
                    collect(child, current_resource)
        for key in (
            "additionalProperties",
            "unevaluatedProperties",
            "propertyNames",
            "items",
            "additionalItems",
            "unevaluatedItems",
            "contains",
            "not",
            "if",
            "then",
            "else",
            "contentSchema",
        ):
            collect(node.get(key), current_resource)
        for key in ("allOf", "anyOf", "oneOf", "prefixItems"):
            children = node.get(key)
            if isinstance(children, list):
                collect(children, current_resource)

    collect(schema, resource)
    return nodes


def _same_instance_references(
    schema: dict[str, Any], resource: dict[str, Any]
) -> list[tuple[dict[str, Any], str]]:
    references = []
    visited: set[tuple[int, int]] = set()

    def collect(node: Any, current_resource: dict[str, Any]) -> None:
        if not isinstance(node, dict):
            return
        if isinstance(node.get("$id"), str):
            current_resource = node
        state = (id(node), id(current_resource))
        if state in visited:
            return
        visited.add(state)
        references.extend(
            (current_resource, node[key])
            for key in ("$ref", "$dynamicRef")
            if isinstance(node.get(key), str)
        )
        for key in ("not", "if", "then", "else"):
            collect(node.get(key), current_resource)
        dependent_schemas = node.get("dependentSchemas")
        if isinstance(dependent_schemas, dict):
            for child in dependent_schemas.values():
                collect(child, current_resource)
        for key in ("allOf", "anyOf", "oneOf"):
            children = node.get(key)
            if isinstance(children, list):
                for child in children:
                    collect(child, current_resource)

    collect(schema, resource)
    return references
