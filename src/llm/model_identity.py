from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal


MatchMethod = Literal["auto", "alias", "unmatched"]


@dataclass(frozen=True)
class ModelIdentity:
    canonical_model_id: str | None
    match_method: MatchMethod


def _is_canonical_id(value: object) -> bool:
    if not isinstance(value, str) or value != value.strip():
        return False
    segments = value.split("/")
    return len(segments) == 2 and all(
        segment and not any(character.isspace() for character in segment)
        for segment in segments
    )


def _reference_ids(values: Sequence[str] | None) -> set[str]:
    if values is None:
        return set()
    return {value for value in values if _is_canonical_id(value)}


def resolve_model_identity(
    native_model_id: str | None,
    *,
    aliases: Mapping[str, str] | None = None,
    reference_model_ids: Sequence[str] | None = None,
    routing_prefix: str | None = None,
    provider_namespace: str | None = None,
    openrouter_reference_enabled: bool = True,
) -> ModelIdentity:
    if not isinstance(native_model_id, str) or not native_model_id:
        return ModelIdentity(None, "unmatched")

    if aliases is not None:
        if not isinstance(aliases, Mapping):
            return ModelIdentity(None, "unmatched")
        if native_model_id in aliases:
            alias = aliases[native_model_id]
            if not _is_canonical_id(alias):
                return ModelIdentity(None, "unmatched")
            return ModelIdentity(alias, "alias")

    native = native_model_id
    segments = native.split("/")
    if routing_prefix and len(segments) > 2:
        if segments[0] != routing_prefix:
            return ModelIdentity(None, "unmatched")
        native = "/".join(segments[1:])

    if _is_canonical_id(native):
        return ModelIdentity(native, "auto")

    if provider_namespace and "/" not in native and native.strip() == native:
        return ModelIdentity(f"{provider_namespace}/{native}", "auto")

    if not openrouter_reference_enabled:
        return ModelIdentity(None, "unmatched")

    references = _reference_ids(reference_model_ids)
    parts = native.split("/")
    if any(not part or part != part.strip() for part in parts):
        return ModelIdentity(None, "unmatched")

    suffix = "/".join(parts[-2:]) if len(parts) >= 2 else parts[0]
    matches = {
        model_id
        for model_id in references
        if model_id == suffix or model_id.endswith(f"/{suffix}")
        if len(parts) >= 2 or model_id.rsplit("/", 1)[-1] == suffix
    }
    if len(matches) == 1:
        return ModelIdentity(matches.pop(), "auto")
    return ModelIdentity(None, "unmatched")
