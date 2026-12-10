from __future__ import annotations

from typing import TYPE_CHECKING, Any
from urllib.parse import unquote

from utils.llm_json import LlmJsonParseError, parse_llm_json_value
from utils.schema_violation import describe_violation
from utils.schema_reference_normalization import schema_with_decoded_local_references
from utils.schema_reference_cycles import (
    validate_non_progressing_local_reference_cycles,
)

if TYPE_CHECKING:
    import jsonschema


class PhaseOutputSchemaError(ValueError):
    pass


def validate_phase_output_schema(schema: object) -> None:
    if not isinstance(schema, dict) or not schema:
        raise PhaseOutputSchemaError("schema must be a non-empty object")

    import jsonschema

    try:
        jsonschema.Draft202012Validator.check_schema(schema)
    except jsonschema.SchemaError as exc:
        raise PhaseOutputSchemaError(str(exc.message)) from exc

    for resource, reference in _local_references(schema):
        if not _resolve_local_reference(resource, reference):
            raise PhaseOutputSchemaError(
                f"unresolvable local reference '{reference}'"
            )
    try:
        validate_non_progressing_local_reference_cycles(
            schema, _resolve_local_reference_target
        )
    except ValueError as exc:
        raise PhaseOutputSchemaError(str(exc)) from exc


def strict_output_schema_error(schema: object) -> str | None:
    return _strict_output_schema_error(schema, "")


def _strict_output_schema_error(schema: object, path: str) -> str | None:
    if isinstance(schema, list):
        for item in schema:
            error = _strict_output_schema_error(item, path)
            if error is not None:
                return error
        return None
    if not isinstance(schema, dict):
        return None

    schema_type = schema.get("type")
    properties = schema.get("properties")
    is_object = schema_type == "object" or (
        isinstance(schema_type, list) and "object" in schema_type
    ) or isinstance(properties, dict)
    if is_object:
        location = path or "/"
        if schema.get("additionalProperties") is not False:
            return f"object schema at {location} must set additionalProperties to false"
        if isinstance(properties, dict):
            required = schema.get("required")
            if (
                not isinstance(required, list)
                or not all(isinstance(name, str) for name in required)
                or set(required) != set(properties)
            ):
                return f"object schema at {location} must require every property"

    for key, value in schema.items():
        if key == "properties" and isinstance(value, dict):
            for property_name, property_schema in value.items():
                error = _strict_output_schema_error(property_schema, f"{path}/{property_name}")
                if error is not None:
                    return error
        elif key == "$defs" and isinstance(value, dict):
            for definition_name, definition_schema in value.items():
                error = _strict_output_schema_error(definition_schema, f"{path}/$defs/{definition_name}")
                if error is not None:
                    return error
        elif key not in {"properties", "$defs"}:
            error = _strict_output_schema_error(value, path)
            if error is not None:
                return error
    return None


def parse_and_validate_phase_output(
    schema: dict[str, Any], raw_output: Any
) -> tuple[Any | None, dict[str, str] | None]:
    if isinstance(raw_output, str):
        try:
            value = parse_llm_json_value(raw_output)
        except LlmJsonParseError:
            return raw_output, {
                "path": "",
                "expected": "valid JSON",
                "got": "invalid JSON",
            }
    else:
        value = raw_output
    error = validate_phase_output(schema, value)
    if error is not None and value is None and isinstance(raw_output, str):
        return raw_output, error
    return value, error


def first_phase_output_error(
    schema: dict[str, Any], value: Any
) -> jsonschema.ValidationError | None:
    import jsonschema

    validate_phase_output_schema(schema)
    validator = jsonschema.Draft202012Validator(
        schema_with_decoded_local_references(schema)
    )
    try:
        return next(iter(validator.iter_errors(value)), None)
    except Exception as exc:
        raise PhaseOutputSchemaError(f"schema evaluation failed: {exc}") from exc


def validate_phase_output(schema: dict[str, Any], value: Any) -> dict[str, str] | None:
    error = first_phase_output_error(schema, value)
    if error is None:
        return None
    path = "/" + "/".join(str(part) for part in error.absolute_path)
    if path == "/":
        path = ""
    return {
        "path": path,
        "expected": describe_violation(error)[0],
        "got": _json_type_name(error.instance),
    }


def _local_references(value: Any) -> list[tuple[dict[str, Any], str]]:
    found: list[tuple[dict[str, Any], str]] = []

    def collect(schema_node: Any, resource: dict[str, Any]) -> None:
        if not isinstance(schema_node, dict):
            return
        if schema_node is not value and isinstance(schema_node.get("$id"), str):
            resource = schema_node
        found.extend(
            (resource, schema_node[key])
            for key in ("$ref", "$dynamicRef")
            if isinstance(schema_node.get(key), str)
        )
        for key in (
            "$defs", "definitions", "properties", "patternProperties",
            "dependentSchemas",
        ):
            children = schema_node.get(key)
            if isinstance(children, dict):
                for child in children.values():
                    collect(child, resource)
        for key in (
            "additionalProperties", "unevaluatedProperties", "propertyNames",
            "items", "additionalItems", "unevaluatedItems", "contains",
            "not", "if", "then", "else", "contentSchema",
        ):
            collect(schema_node.get(key), resource)
        for key in ("allOf", "anyOf", "oneOf", "prefixItems"):
            children = schema_node.get(key)
            if isinstance(children, list):
                for child in children:
                    collect(child, resource)

    if isinstance(value, dict):
        collect(value, value)
    return found


def _resolve_local_reference(schema: dict[str, Any], reference: str) -> bool:
    return isinstance(_resolve_local_reference_target(schema, reference), (dict, bool))


def _resolve_local_reference_target(
    schema: dict[str, Any], reference: str
) -> Any | None:
    if not reference.startswith("#"):
        return None
    try:
        fragment = unquote(reference[1:], errors="strict")
    except UnicodeDecodeError:
        return None
    if not fragment:
        return schema
    if fragment.startswith("/"):
        value: Any = schema
        for segment in fragment[1:].split("/"):
            segment = segment.replace("~1", "/").replace("~0", "~")
            if isinstance(value, list) and segment.isascii() and segment.isdecimal() and (
                segment == "0" or not segment.startswith("0")
            ):
                index = int(segment)
                if index >= len(value):
                    return None
                value = value[index]
            elif isinstance(value, dict) and segment in value:
                value = value[segment]
            else:
                return None
        return value
    return _resolve_local_anchor(schema, fragment)


def _resolve_local_anchor(value: Any, anchor: str, *, root: bool = True) -> Any | None:
    if isinstance(value, dict):
        if not root and isinstance(value.get("$id"), str):
            return None
        if value.get("$anchor") == anchor or value.get("$dynamicAnchor") == anchor:
            return value
        for keyword in (
            "$defs", "definitions", "properties", "patternProperties",
            "dependentSchemas",
        ):
            children = value.get(keyword)
            if isinstance(children, dict):
                for child in children.values():
                    target = _resolve_local_anchor(child, anchor, root=False)
                    if target is not None:
                        return target
        for keyword in (
            "additionalProperties", "unevaluatedProperties", "propertyNames",
            "items", "additionalItems", "unevaluatedItems", "contains",
            "not", "if", "then", "else", "contentSchema",
        ):
            target = _resolve_local_anchor(
                value.get(keyword), anchor, root=False
            )
            if target is not None:
                return target
        for keyword in ("allOf", "anyOf", "oneOf", "prefixItems"):
            children = value.get(keyword)
            if isinstance(children, list):
                for child in children:
                    target = _resolve_local_anchor(child, anchor, root=False)
                    if target is not None:
                        return target
    elif isinstance(value, list):
        for child in value:
            target = _resolve_local_anchor(child, anchor, root=False)
            if target is not None:
                return target
    return None


def _json_type_name(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    if isinstance(value, str):
        return "string"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "number"
    return type(value).__name__
