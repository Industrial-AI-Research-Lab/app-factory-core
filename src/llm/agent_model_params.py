"""Resolution and save-time validation for flat agent model parameters."""

from __future__ import annotations

import logging
import math
import os
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any, Optional
from llm.request_policy import TEMPERATURE_DEFAULTED

from llm.model_config import (
    ALL_REASONING_EFFORTS,
    ModelCapability,
    ModelConfig,
    get_model_registry,
    normalize_model_id,
)

logger = logging.getLogger(__name__)

MODEL_PARAM_FIELDS = frozenset({"model", "temperature", "reasoning_effort"})
DEFAULT_AGENT_MODEL = "gpt-5-mini"
DEFAULT_AGENT_TEMPERATURE = 1.0


@dataclass(frozen=True)
class EffectiveAgentModelParams:
    """Complete runtime model parameters plus their winning sources."""

    model: str
    temperature: Any
    reasoning_effort: Any
    sources: dict[str, str]


class ModelConfigResolutionError(RuntimeError):
    """Raised when model capabilities cannot be resolved reliably."""


class AmbiguousModelIdError(ModelConfigResolutionError):
    def __init__(self, model_id: str, candidates: list[str]) -> None:
        self.model_id = model_id
        self.candidates = candidates
        super().__init__(
            f"Ambiguous model metadata for '{model_id}': it matches "
            f"{', '.join(candidates)}; use the full model ID"
        )


class AgentModelParamsValidationError(ValueError):
    """Stable validation error returned by agent configuration APIs."""

    def __init__(
        self,
        *,
        code: str,
        message: str,
        field: str,
        model: Optional[str] = None,
        allowed: Optional[Any] = None,
        context: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.field = field
        self.model = model
        self.allowed = allowed
        self.context = dict(context or {})

    def to_detail(self) -> dict[str, Any]:
        detail: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "field": self.field,
        }
        if self.model is not None:
            detail["model"] = self.model
        if self.allowed is not None:
            detail["allowed"] = self.allowed
        detail.update(self.context)
        return detail


def materialize_agent_model_params(
    doc: dict[str, Any],
    *,
    temperature_explicit: bool = False,
) -> dict[str, Any]:
    """Return an agent document with the complete flat model contract."""
    from llm.selected_model_routes import selected_route_document

    normalized = dict(selected_route_document(doc))
    model = normalized.get("model", DEFAULT_AGENT_MODEL)
    normalized["model"] = model.strip() if isinstance(model, str) else model
    metadata = dict(normalized.get("metadata") or {})
    if temperature_explicit:
        metadata.pop(TEMPERATURE_DEFAULTED, None)
    elif "temperature" not in normalized:
        metadata[TEMPERATURE_DEFAULTED] = True
    if metadata or isinstance(normalized.get("metadata"), dict):
        normalized["metadata"] = metadata
    normalized.setdefault("temperature", DEFAULT_AGENT_TEMPERATURE)
    effort = normalized.get("reasoning_effort")
    if isinstance(effort, str):
        normalized["reasoning_effort"] = effort.strip() or None
    else:
        normalized.setdefault("reasoning_effort", None)
    return normalized


def resolve_effective_agent_model_params(
    *,
    agent_id: str,
    subsystem: str,
    agent_model: Optional[str],
    agent_temperature: Any,
    agent_reasoning_effort: Any,
    run_config: Optional[dict[str, Any]] = None,
    project_model: Optional[str] = None,
    force_project_model: bool = False,
    project_reasoning_effort: Any = None,
    project_temperature: Any = None,
) -> EffectiveAgentModelParams:
    """Resolve the same flat model contract consumed by ``SharedContext``."""
    config = dict(run_config or {})
    bare_agent_id = str(agent_id or "").split("@", 1)[0]
    agent_configs = config.get("agent_configs")
    if not isinstance(agent_configs, dict):
        agent_configs = {}
    override = agent_configs.get(bare_agent_id)
    if not isinstance(override, dict):
        override = {}
    models = config.get("models")
    if not isinstance(models, dict):
        models = {}

    if force_project_model and project_model:
        model = project_model
        model_source = "project.model"
    elif isinstance(override.get("model"), str) and override["model"].strip():
        model = override["model"].strip()
        model_source = f"run_config.agent_configs.{bare_agent_id}.model"
    elif isinstance(models.get(subsystem), str) and models[subsystem].strip():
        model = models[subsystem].strip()
        model_source = f"run_config.models.{subsystem}"
    elif isinstance(models.get("default"), str) and models["default"].strip():
        model = models["default"].strip()
        model_source = "run_config.models.default"
    elif isinstance(project_model, str) and project_model.strip():
        model = project_model.strip()
        model_source = "project.model"
    else:
        model = agent_model or DEFAULT_AGENT_MODEL
        model_source = "agent.model"

    if isinstance(override.get("temperature"), (int, float)) and not isinstance(
        override.get("temperature"), bool
    ):
        temperature = float(override["temperature"])
        temperature_source = (
            f"run_config.agent_configs.{bare_agent_id}.temperature"
        )
    elif isinstance(project_temperature, (int, float)) and not isinstance(
        project_temperature, bool
    ):
        temperature = float(project_temperature)
        temperature_source = "project.temperature"
    else:
        temperature = agent_temperature
        temperature_source = "agent.temperature"

    run_effort = override.get("reasoning_effort")
    if isinstance(run_effort, str) and run_effort.strip():
        reasoning_effort = run_effort.strip()
        reasoning_source = (
            f"run_config.agent_configs.{bare_agent_id}.reasoning_effort"
        )
    elif isinstance(project_reasoning_effort, str) and project_reasoning_effort.strip():
        reasoning_effort = project_reasoning_effort.strip()
        reasoning_source = "project.reasoning_effort"
    else:
        reasoning_effort = agent_reasoning_effort
        reasoning_source = "agent.reasoning_effort"

    return EffectiveAgentModelParams(
        model=model.strip() if isinstance(model, str) else str(model).strip(),
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        sources={
            "model": model_source,
            "temperature": temperature_source,
            "reasoning_effort": reasoning_source,
        },
    )


async def resolve_tenant_default_model(
    storage, tenant_id: Optional[str]
) -> tuple[str, str]:
    """Tenant default, then the global default, then DEFAULT_AGENT_MODEL.

    A bare name counts only on the system Bifrost connection, whose pinned
    catalog resolves it. Storage errors return DEFAULT_AGENT_MODEL: intent
    classification calls this and must not fail.
    """

    async def can_resolve(value):
        if not isinstance(value, str) or not value.strip():
            return False
        if "/" in value:
            return True
        if os.getenv("USE_BIFROST", "false").strip().lower() != "true":
            return False
        from config.bifrost_route_backfill import has_own_connection

        return not await has_own_connection(storage.db, tenant_id)

    try:
        if storage is not None and tenant_id:
            settings = await storage.get_tenant_settings(tenant_id)
            raw = (settings or {}).get("default_model")
            if await can_resolve(raw):
                return raw.strip(), "tenant_settings"
        if storage is not None:
            doc = await storage.db.system_info.find_one({"_id": "default_model"})
            if ((doc or {}).get("metadata") or {}).get("bifrost_legacy_model_values"):
                from config.bifrost_route_backfill import has_own_connection, restore_inherited_models

                if await has_own_connection(storage.db, tenant_id):
                    doc = restore_inherited_models(doc)
            from llm.selected_model_routes import read_system_model_routes

            doc = await read_system_model_routes(storage, doc, tenant_id)
            global_id = (doc or {}).get("model_id")
            if await can_resolve(global_id):
                return global_id.strip(), "system_info"
    except Exception as exc:
        logger.warning(
            "[TENANT_DEFAULT_MODEL] tenant_id=%s — resolution failed, using default: %s",
            tenant_id,
            exc,
        )
    return DEFAULT_AGENT_MODEL, "hardcoded_fallback"


async def get_model_metadata_from_cache(
    model_id: str,
    storage=None,
    *,
    strict: bool = False,
) -> Optional[dict[str, Any]]:
    """Resolve normalized catalog metadata by exact or unique legacy ID."""
    if not storage:
        from api import deps

        storage = deps.get_storage()
    if not storage:
        return None
    from llm.catalog_settings import openrouter_catalog_enabled

    if not openrouter_catalog_enabled():
        return None
    try:
        cache_doc = await storage.db.system_info.find_one({"_id": "models_cache"})
        if not cache_doc:
            return None
        models = [m for m in cache_doc.get("models", []) if isinstance(m, dict)]
        normalized_model_id = normalize_model_id(model_id)
        matches = [
            model
            for model in models
            if normalize_model_id(str(model.get("id") or "")) == normalized_model_id
        ]
        if not matches and "/" not in normalized_model_id:
            matches = [
                model
                for model in models
                if normalize_model_id(str(model.get("id") or "")).endswith(
                    f"/{normalized_model_id}"
                )
            ]
        if len(matches) == 1:
            from llm.model_catalog import normalize_model

            return normalize_model(matches[0])
        if len(matches) > 1:
            logger.warning(
                "[MODEL_CONFIG] model=%s match_count=%d — ambiguous legacy model id",
                model_id,
                len(matches),
            )
            if strict:
                raise AmbiguousModelIdError(
                    model_id, sorted(str(model.get("id") or "") for model in matches)
                )
    except ModelConfigResolutionError:
        raise
    except Exception as exc:
        logger.warning(
            "[MODEL_CONFIG] model=%s — failed to read model metadata: %s",
            model_id,
            exc,
        )
        if strict:
            raise ModelConfigResolutionError(
                f"Unable to resolve model metadata for '{model_id}'"
            ) from exc
    return None


async def resolve_model_config(
    model_id: str,
    storage=None,
    *,
    strict: bool = False,
    require_known: bool = False,
    connection_catalog: Optional[list[dict[str, Any]]] = None,
    system_bifrost: bool = False,
) -> ModelConfig:
    """Resolve registry configuration enriched with catalog capabilities."""
    if (connection_catalog is None or not connection_catalog) and not system_bifrost:
        metadata = await get_model_metadata_from_cache(model_id, storage=storage, strict=strict)
    else:
        matches = [
            row for row in (connection_catalog or [])
            if row.get("native_model_id") == model_id or row.get("canonical_model_id") == model_id
        ]
        if len(matches) > 1:
            raise ModelConfigResolutionError(f"Ambiguous connection catalog model '{model_id}'")
        row = matches[0] if matches else None
        if row:
            raw_capabilities = row.get("capabilities")
            if isinstance(raw_capabilities, dict) and raw_capabilities:
                parameters = [name for name, supported in raw_capabilities.items() if supported is True]
            elif isinstance(raw_capabilities, (list, tuple)):
                parameters = list(raw_capabilities)
            else:
                parameters = None
            raw_reasoning = row.get("reasoning")
            has_reasoning = isinstance(raw_reasoning, dict) and bool(raw_reasoning)
            if parameters is not None or has_reasoning:
                metadata = {
                    "id": row.get("canonical_model_id") or model_id,
                    "supported_parameters": parameters,
                    "is_reasoning": bool(parameters and {"reasoning", "reasoning_effort"}.intersection(parameters)),
                }
                if has_reasoning:
                    metadata["reasoning"] = raw_reasoning
                elif metadata["is_reasoning"] and not system_bifrost:
                    cached_metadata = await get_model_metadata_from_cache(
                        str(row.get("canonical_model_id") or model_id),
                        storage=storage,
                        strict=strict,
                    )
                    if isinstance(cached_metadata, dict) and isinstance(
                        cached_metadata.get("reasoning"), dict
                    ):
                        metadata["reasoning"] = cached_metadata["reasoning"]
            else:
                metadata = (
                    None if system_bifrost else await get_model_metadata_from_cache(
                        str(row.get("canonical_model_id") or model_id),
                        storage=storage,
                        strict=strict,
                    )
                )
        else:
            metadata = None
    supported_parameters = None
    catalog_reasoning = None
    if metadata is not None:
        raw_parameters = metadata.get("supported_parameters")
        supported_parameters = list(raw_parameters) if raw_parameters is not None else None
        if metadata.get("is_reasoning") and not {
            "reasoning",
            "reasoning_effort",
        }.intersection(supported_parameters or []):
            if supported_parameters is None:
                supported_parameters = []
            supported_parameters.append("reasoning")
        if isinstance(metadata.get("reasoning"), dict):
            catalog_reasoning = metadata["reasoning"]
    canonical_model_id = (
        str(metadata.get("id") or model_id) if metadata is not None else model_id
    ) if system_bifrost else (
        normalize_model_id(str(metadata.get("id") or model_id))
        if metadata is not None else normalize_model_id(model_id)
    )
    registry = get_model_registry()
    if require_known and metadata is None and not registry.has_config(model_id):
        raise ModelConfigResolutionError(
            f"Unknown model '{model_id}' in registry and model catalog"
        )
    return registry.get_config(
        canonical_model_id,
        supported_parameters=supported_parameters,
        catalog_reasoning=catalog_reasoning,
        has_catalog_metadata=metadata is not None,
        catalog_only=system_bifrost,
    )


def _validation_error(
    code: str,
    message: str,
    field: str,
    model: Optional[str] = None,
    allowed: Optional[Any] = None,
    context: Optional[dict[str, Any]] = None,
) -> AgentModelParamsValidationError:
    return AgentModelParamsValidationError(
        code=code,
        message=message,
        field=field,
        model=model,
        allowed=allowed,
        context=context,
    )


def validate_model_params_against_config(
    *,
    model: str,
    temperature: Any,
    reasoning_effort: Any,
    config: ModelConfig,
    fields_to_validate: Optional[Collection[str]] = None,
) -> ModelConfig:
    """Validate flat parameters against an already-resolved model contract."""
    validation_fields = (
        MODEL_PARAM_FIELDS
        if fields_to_validate is None
        else frozenset(fields_to_validate)
    )
    unknown_fields = validation_fields - MODEL_PARAM_FIELDS
    if unknown_fields:
        raise ValueError(
            f"Unknown agent model fields: {', '.join(sorted(unknown_fields))}"
        )
    if not validation_fields:
        raise ValueError("At least one agent model field must be validated")
    if "model" in validation_fields:
        validation_fields = MODEL_PARAM_FIELDS

    normalized_model = model.strip() if isinstance(model, str) else ""
    if not normalized_model:
        raise _validation_error(
            "invalid_model", "Model must be a non-empty string", "model"
        )
    if "temperature" in validation_fields and temperature is not None:
        if isinstance(temperature, bool) or not isinstance(temperature, (int, float)):
            raise _validation_error(
                "invalid_temperature",
                "Temperature must be a finite number or null",
                "temperature",
                normalized_model,
            )
        if not math.isfinite(float(temperature)):
            raise _validation_error(
                "invalid_temperature",
                "Temperature must be a finite number or null",
                "temperature",
                normalized_model,
            )

    if (
        "reasoning_effort" in validation_fields
        and reasoning_effort is not None
        and not config.supports(ModelCapability.REASONING)
    ):
        raise _validation_error(
            "reasoning_not_supported",
            f"Model '{normalized_model}' does not support reasoning effort",
            "reasoning_effort",
            normalized_model,
        )
    if "reasoning_effort" in validation_fields and reasoning_effort is not None:
        if not isinstance(reasoning_effort, str) or not reasoning_effort:
            raise _validation_error(
                "invalid_reasoning_effort",
                "Reasoning effort must be a non-empty string or null",
                "reasoning_effort",
                normalized_model,
            )

        reasoning = config.reasoning
        if reasoning.mandatory and reasoning_effort == "none":
            raise _validation_error(
                "reasoning_effort_required",
                f"Model '{normalized_model}' requires reasoning",
                "reasoning_effort",
                normalized_model,
                list(reasoning.allowed_efforts()),
                {
                    "default_effort": reasoning.default_effort,
                    "mandatory": True,
                },
            )

        # Catalog metadata for effort_configurable/supported_efforts is
        # frequently incomplete (deepseek-r1, most Qwen3-thinking models,
        # gpt-5.*, o1, etc. lack it despite genuinely supporting effort
        # selection) — no longer hard-blocked here. The real provider call
        # is the source of truth; llm/client.py retries without
        # reasoning_effort if the provider actually rejects it.
        allowed_efforts = reasoning.allowed_efforts()
        if (
            reasoning_effort not in ALL_REASONING_EFFORTS
            and reasoning_effort not in allowed_efforts
        ):
            raise _validation_error(
                "invalid_reasoning_effort",
                f"Unsupported reasoning effort '{reasoning_effort}'",
                "reasoning_effort",
                normalized_model,
                list(allowed_efforts),
            )

    # Temperature support/forcing/range are also catalog-derived and can be
    # just as incomplete — no longer hard-blocked at save time either.
    # resolve_temperature() no longer pre-emptively drops it at call time
    # for catalog-unsupported models either — it's sent as requested, and
    # client.py's BadRequestError retry handles an actual provider rejection.
    return config


async def validate_agent_model_params(
    *,
    model: str,
    temperature: Any,
    reasoning_effort: Any,
    storage=None,
    fields_to_validate: Optional[Collection[str]] = None,
    connection_catalog: Optional[list[dict[str, Any]]] = None,
    system_bifrost: bool = False,
    tenant_id: Optional[str] = None,
) -> ModelConfig:
    """Resolve and validate the flat agent model contract."""
    normalized_model = model.strip() if isinstance(model, str) else ""
    if not normalized_model:
        raise _validation_error(
            "invalid_model", "Model must be a non-empty string", "model"
        )
    validation_model = normalized_model
    if (
        tenant_id
        and not system_bifrost
        and connection_catalog is None
        and storage is not None
        and getattr(storage, "tenant_llm_connection_store", None) is not None
        and os.getenv("USE_BIFROST", "false").lower() == "true"
    ):
        from llm.connection_resolver import ConnectionResolutionError, resolve_connection_profile

        try:
            profile, native_model, _ = await resolve_connection_profile(
                storage, tenant_id, model_id=normalized_model
            )
        except ConnectionResolutionError as exc:
            raise _validation_error(
                exc.code, exc.message, "model", normalized_model
            ) from exc
        if profile.slug == "system" and profile.provider_type == "bifrost":
            validation_model = native_model or normalized_model
            connection_catalog = (
                [dict(profile.catalog_row)] if profile.catalog_row is not None else []
            )
            system_bifrost = True
    config = await resolve_model_config(
        validation_model,
        storage=storage,
        strict=True,
        connection_catalog=connection_catalog,
        system_bifrost=system_bifrost,
    )
    return validate_model_params_against_config(
        model=validation_model,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        config=config,
        fields_to_validate=fields_to_validate,
    )
