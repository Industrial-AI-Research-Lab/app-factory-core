"""Shared validation for fully resolved agent model parameters."""

from __future__ import annotations

from llm.selected_model_routes import SelectedModelRoute

from collections.abc import Collection
from dataclasses import dataclass, replace
import logging
from typing import Any, Iterable, Optional

from llm.agent_model_params import (
    AgentModelParamsValidationError,
    AmbiguousModelIdError,
    EffectiveAgentModelParams,
    ModelConfigResolutionError,
    get_model_metadata_from_cache,
    resolve_effective_agent_model_params,
    resolve_model_config,
    validate_agent_model_params,
)
from llm.connection_profile import (
    current_connection_profile,
    current_connection_routing_context,
    reset_connection_routing_context,
    set_connection_routing_context,
)
from llm.model_config import ModelConfig
from llm.bifrost_endpoint import connection_catalog_source_is_current
from llm.connection_resolver import (
    ConnectionResolutionError,
    resolve_connection_profile,
)

from utils.run_config import normalize_run_config


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class AgentModelParamsTarget:
    """Base model parameters and runtime identity for one agent."""

    agent_id: str
    model: Optional[str]
    temperature: Any
    reasoning_effort: Any
    subsystem: str = "agent_default"


async def _routed_catalog_for_model(
    model: str, storage
) -> tuple[str, Optional[list[dict[str, Any]]], bool]:
    routing = current_connection_routing_context()
    profile = current_connection_profile()
    catalog_storage = storage
    routed_model = model
    if routing is not None:
        profile, native_model, _ = await resolve_connection_profile(
            routing.storage,
            routing.tenant_id,
            model_id=(
                SelectedModelRoute(routing.pinned_native_model_id)
                if routing.pinned_connection_slug == "system"
                and routing.pinned_native_model_id
                and not isinstance(model, SelectedModelRoute)
                and model in {routing.pinned_model_id, routing.pinned_native_model_id}
                else model
            ),
            explicit_bifrost_key=routing.explicit_bifrost_key,
            pinned_connection_slug=(
                routing.pinned_connection_slug
                if model in {routing.pinned_model_id, routing.pinned_native_model_id}
                else None
            ),
        )
        catalog_storage = routing.storage
        routed_model = native_model or model
    if profile is None:
        return routed_model, None, False
    system_bifrost = profile.slug == "system" and profile.provider_type == "bifrost"
    if profile.catalog_row is not None:
        return routed_model, [dict(profile.catalog_row)], system_bifrost
    store = getattr(catalog_storage, "tenant_llm_connection_store", None)
    if store is None:
        return routed_model, None, system_bifrost
    if profile.slug == "system":
        status = await catalog_storage.db.system_info.find_one(
            {"_id": "llm_system_catalog"}
        )
        generation = status.get("active_catalog_generation") if status else None
        rows = (
            await store.get_catalog_generation("__system__", "system", generation)
            if generation and not status.get("catalog_stale")
            else []
        )
    else:
        connection = await store.get_connection(profile.tenant_id, profile.slug)
        rows = (
            await store.get_active_catalog(profile.tenant_id, profile.slug)
            if (
                connection
                and not connection.get("catalog_stale")
                and connection_catalog_source_is_current(connection)
            )
            else []
        )
    return routed_model, rows, system_bifrost


async def _catalog_for_tenant(
    tenant_id: Optional[str], model: str, storage
) -> tuple[str, Optional[list[dict[str, Any]]], bool]:
    if not (model and tenant_id):
        return model, None, False
    token = set_connection_routing_context(storage, tenant_id)
    try:
        routed_model, rows, system_bifrost = await _routed_catalog_for_model(model, storage)
    except ConnectionResolutionError as exc:
        logger.warning(
            "[MODEL_PARAMS] tenant_id=%s model=%s code=%s — connection catalog "
            "cannot answer, validating against models_cache",
            tenant_id,
            model,
            exc.code,
        )
        return model, None, False
    except Exception as exc:
        logger.warning(
            "[MODEL_PARAMS] tenant_id=%s model=%s — failed to read the connection "
            "catalog: %r",
            tenant_id,
            model,
            exc,
        )
        raise ModelConfigResolutionError(
            f"Unable to read the connection catalog for '{model}'"
        ) from exc
    finally:
        reset_connection_routing_context(token)
    return (routed_model, rows, system_bifrost) if rows else (model, None, False)


async def validate_agent_model_params_for_tenant(
    *,
    tenant_id: Optional[str],
    model: Any,
    temperature: Any,
    reasoning_effort: Any,
    storage,
    fields_to_validate: Optional[Collection[str]] = None,
) -> ModelConfig:
    """Validate agent params against the connection catalog row the tenant routes to.

    Falls back to the ``models_cache`` check when no row resolves, including on
    ``ConnectionResolutionError``. Any other lookup failure raises
    ``ModelConfigResolutionError``.
    """
    validation_model, connection_catalog, system_bifrost = await _catalog_for_tenant(
        tenant_id, model.strip() if isinstance(model, str) else "", storage
    )
    return await validate_agent_model_params(
        model=validation_model,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        storage=storage,
        fields_to_validate=fields_to_validate,
        connection_catalog=connection_catalog,
        system_bifrost=system_bifrost,
    )


async def require_unambiguous_model_id(model: Any, storage) -> None:
    """Refuses, as ``ambiguous_model_id``, a model ID that ``models_cache`` matches
    more than once, even when the catalog resolves it: the document keeps the ID as
    sent, and the startup audit reads ``models_cache`` whenever the catalog cannot answer.
    """
    model_id = model.strip() if isinstance(model, str) else ""
    if not model_id:
        return
    try:
        await get_model_metadata_from_cache(model_id, storage=storage, strict=True)
    except AmbiguousModelIdError as exc:
        raise AgentModelParamsValidationError(
            code="ambiguous_model_id",
            message=str(exc),
            field="model",
            model=model_id,
            allowed=exc.candidates,
        ) from exc


async def validate_agent_model_params_for_save(
    *,
    tenant_id: Optional[str],
    model: Any,
    temperature: Any,
    reasoning_effort: Any,
    storage,
    fields_to_validate: Optional[Collection[str]] = None,
) -> ModelConfig:
    await require_unambiguous_model_id(model, storage)
    return await validate_agent_model_params_for_tenant(
        tenant_id=tenant_id,
        model=model,
        temperature=temperature,
        reasoning_effort=reasoning_effort,
        storage=storage,
        fields_to_validate=fields_to_validate,
    )


async def validate_effective_agent_model_params(
    targets: Iterable[AgentModelParamsTarget],
    *,
    run_config: Optional[Any],
    storage,
    project_model: Optional[str] = None,
    force_project_model: bool = False,
    project_reasoning_effort: Any = None,
    project_temperature: Any = None,
    field_prefix: str = "agents",
    allow_legacy_reasoning_fallback: bool = False,
    catalog_tenant_id: Optional[str] = None,
) -> dict[str, EffectiveAgentModelParams]:
    """With ``catalog_tenant_id``, a routing error falls back to ``models_cache``.
    Without it, a routing error fails validation for the target.
    """
    normalized_run_config = normalize_run_config(run_config)
    effective_by_agent: dict[str, EffectiveAgentModelParams] = {}

    for target in targets:
        effective = resolve_effective_agent_model_params(
            agent_id=target.agent_id,
            subsystem=target.subsystem,
            agent_model=target.model,
            agent_temperature=target.temperature,
            agent_reasoning_effort=target.reasoning_effort,
            run_config=normalized_run_config,
            project_model=project_model,
            force_project_model=force_project_model,
            project_reasoning_effort=project_reasoning_effort,
            project_temperature=project_temperature,
        )
        try:
            if catalog_tenant_id:
                validation_model, connection_catalog, system_bifrost = await _catalog_for_tenant(
                    catalog_tenant_id, effective.model, storage
                )
            else:
                validation_model, connection_catalog, system_bifrost = await _routed_catalog_for_model(
                    effective.model, storage
                )
        except ConnectionResolutionError as exc:
            model_source = effective.sources.get("model")
            source_context = {"source": model_source} if model_source else {}
            if model_source and model_source.startswith("run_config.models."):
                source_context["model_source"] = model_source
            raise AgentModelParamsValidationError(
                code=exc.code,
                message=exc.message,
                field=f"{field_prefix}.{target.agent_id}.model",
                model=effective.model,
                context={"agent_id": target.agent_id, **source_context},
            ) from exc

        # "Use default" (reasoning_effort не выбран нигде в цепочке) не должен
        # молча означать "ничего не отправлять" для модели, которой reasoning
        # обязателен. Подставляем дефолтный effort из каталога (или "medium",
        # если каталог его не знает). Явный "none" — другой, осознанный выбор,
        # не трогаем — он всё равно упадёт на валидации ниже.
        if not effective.reasoning_effort:
            try:
                probe_config = await resolve_model_config(
                    validation_model,
                    storage=storage,
                    strict=True,
                    connection_catalog=connection_catalog,
                    system_bifrost=system_bifrost,
                )
            except ModelConfigResolutionError:
                probe_config = None
            if probe_config is not None and probe_config.reasoning.mandatory:
                default_effort = probe_config.reasoning.default_effort or "medium"
                logger.info(
                    "[MODEL_PARAMS] agent=%s model=%s — mandatory reasoning "
                    "with no effort selected, defaulting to '%s'",
                    target.agent_id,
                    effective.model,
                    default_effort,
                )
                effective = replace(effective, reasoning_effort=default_effort)

        try:
            await validate_agent_model_params(
                model=validation_model,
                temperature=effective.temperature,
                reasoning_effort=effective.reasoning_effort,
                storage=storage,
                connection_catalog=connection_catalog,
                system_bifrost=system_bifrost,
            )
        except AgentModelParamsValidationError as exc:
            source = effective.sources.get(exc.field)
            if (
                exc.field == "reasoning_effort"
                and source != "project.reasoning_effort"
                and allow_legacy_reasoning_fallback
            ):
                logger.warning(
                    "[MODEL_PARAMS] agent=%s model=%s source=%s requested=%s "
                    "allowed=%s action=omit_reasoning_effort "
                    "— incompatible inherited reasoning effort",
                    target.agent_id,
                    effective.model,
                    source,
                    effective.reasoning_effort,
                    exc.allowed,
                )
                effective_by_agent[target.agent_id] = replace(
                    effective,
                    reasoning_effort=None,
                )
                continue
            model_source = effective.sources.get("model")
            source_context = {"source": source} if source else {}
            if model_source and model_source.startswith("run_config.models."):
                source_context["model_source"] = model_source
            raise AgentModelParamsValidationError(
                code=exc.code,
                message=exc.message,
                field=f"{field_prefix}.{target.agent_id}.{exc.field}",
                model=exc.model,
                allowed=exc.allowed,
                context={
                    **exc.context,
                    "agent_id": target.agent_id,
                    **source_context,
                },
            ) from exc

        effective_by_agent[target.agent_id] = effective

    return effective_by_agent
