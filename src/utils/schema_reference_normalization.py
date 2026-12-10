from __future__ import annotations

from copy import deepcopy
import re
from typing import Any
from urllib.parse import unquote


def schema_with_decoded_local_references(schema: dict[str, Any]) -> dict[str, Any]:
    normalized = deepcopy(schema)

    def normalize(schema_node: Any) -> None:
        if not isinstance(schema_node, dict):
            return
        for keyword in ("$ref", "$dynamicRef"):
            reference = schema_node.get(keyword)
            if isinstance(reference, str) and reference.startswith("#"):
                try:
                    fragment = reference[1:]
                    if fragment[:3].casefold() == "%2f":
                        fragment = re.sub("%2f", "/", fragment, flags=re.IGNORECASE)
                    elif not fragment.startswith("/"):
                        fragment = unquote(fragment, errors="strict")
                    schema_node[keyword] = "#" + fragment
                except UnicodeDecodeError:
                    pass
        for keyword in (
            "$defs", "definitions", "properties", "patternProperties",
            "dependentSchemas",
        ):
            children = schema_node.get(keyword)
            if isinstance(children, dict):
                for child in children.values():
                    normalize(child)
        for keyword in (
            "additionalProperties", "unevaluatedProperties", "propertyNames",
            "items", "additionalItems", "unevaluatedItems", "contains",
            "not", "if", "then", "else", "contentSchema",
        ):
            normalize(schema_node.get(keyword))
        for keyword in ("allOf", "anyOf", "oneOf", "prefixItems"):
            children = schema_node.get(keyword)
            if isinstance(children, list):
                for child in children:
                    normalize(child)

    normalize(normalized)
    return normalized
