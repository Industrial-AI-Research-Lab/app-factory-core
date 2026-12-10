from __future__ import annotations

import re
from typing import Any

from utils.phase_output_contract import _resolve_local_reference_target


def schema_declares_property_path(
    schema: object, property_path: tuple[str, ...], instance: Any
) -> bool:
    import jsonschema

    visiting: set[tuple[int, int, tuple[str, ...]]] = set()

    def declares(
        node: Any,
        resource: dict[str, Any],
        remaining_path: tuple[str, ...],
        current_instance: Any,
    ) -> bool:
        if (
            not isinstance(node, dict)
            or not remaining_path
            or not isinstance(current_instance, dict)
        ):
            return False
        if node is not schema and isinstance(node.get("$id"), str):
            resource = node
        identity = (id(node), id(resource), remaining_path)
        if identity in visiting:
            return False
        visiting.add(identity)
        try:
            property_name = remaining_path[0]
            properties = node.get("properties")
            pattern_properties = node.get("patternProperties")
            property_schemas = []
            if isinstance(properties, dict) and property_name in properties:
                property_schemas.append(properties[property_name])
            if isinstance(pattern_properties, dict):
                property_schemas.extend(
                    pattern_schema
                    for pattern, pattern_schema in pattern_properties.items()
                    if isinstance(pattern, str)
                    and re.search(pattern, property_name) is not None
                )
            if property_schemas:
                if len(remaining_path) == 1:
                    return True
                nested_instance = (
                    current_instance.get(property_name)
                    if isinstance(current_instance, dict)
                    else None
                )
                if any(
                    declares(
                        property_schema,
                        resource,
                        remaining_path[1:],
                        nested_instance,
                    )
                    for property_schema in property_schemas
                ):
                    return True

            dependent_schemas = node.get("dependentSchemas")
            if isinstance(current_instance, dict) and isinstance(
                dependent_schemas, dict
            ):
                for trigger, dependent_schema in dependent_schemas.items():
                    if trigger in current_instance and declares(
                        dependent_schema,
                        resource,
                        remaining_path,
                        current_instance,
                    ):
                        return True

            if "if" in node:
                validator = jsonschema.Draft202012Validator(resource)
                branch = (
                    "then"
                    if next(validator.descend(current_instance, node["if"]), None)
                    is None
                    else "else"
                )
                if declares(
                    node.get(branch), resource, remaining_path, current_instance
                ):
                    return True

            for reference_keyword in ("$ref", "$dynamicRef"):
                reference = node.get(reference_keyword)
                if isinstance(reference, str):
                    target = _resolve_local_reference_target(resource, reference)
                    if declares(target, resource, remaining_path, current_instance):
                        return True

            all_of = node.get("allOf")
            if isinstance(all_of, list) and any(
                declares(child, resource, remaining_path, current_instance)
                for child in all_of
            ):
                return True

            for keyword in ("anyOf", "oneOf"):
                alternatives = node.get(keyword)
                if isinstance(alternatives, list) and alternatives:
                    validator = jsonschema.Draft202012Validator(resource)
                    matching = [
                        child
                        for child in alternatives
                        if next(validator.descend(current_instance, child), None)
                        is None
                    ]
                    if matching and any(
                        declares(child, resource, remaining_path, current_instance)
                        for child in matching
                    ):
                        return True
            return False
        finally:
            visiting.remove(identity)

    return (
        bool(property_path)
        and isinstance(schema, dict)
        and declares(schema, schema, property_path, instance)
    )
