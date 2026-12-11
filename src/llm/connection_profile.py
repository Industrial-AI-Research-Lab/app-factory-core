from __future__ import annotations

from llm.selected_model_routes import SelectedModelRoute

from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from functools import wraps
import inspect
import os
from typing import Any, Mapping

from llm.response_cache import response_cache_policy


@dataclass(frozen=True)
class ConnectionProfile:
    tenant_id: str
    slug: str
    provider_type: str
    base_url: str | None
    api_key: str | None = field(repr=False)
    version: int = 0
    provider_options: Mapping[str, Any] = field(default_factory=dict)
    fallback_models: tuple[str, ...] | None = None
    enforce_endpoint_policy: bool = False
    catalog_row: Mapping[str, Any] | None = field(default=None, repr=False)

    @property
    def cache_key(self) -> tuple:
        # The SDK client bakes request headers in at creation, so the response
        # cache policy is part of the key: toggling it builds a new client.
        return (
            self.provider_type,
            self.tenant_id + ":" + self.slug,
            self.base_url,
            self.api_key,
            self.enforce_endpoint_policy,
            response_cache_policy(self.provider_options),
        )


@dataclass(frozen=True)
class ConnectionRoutingContext:
    storage: Any
    tenant_id: str
    explicit_bifrost_key: str | None = None
    pinned_connection_slug: str | None = None
    pinned_model_id: str | None = None
    pinned_native_model_id: str | None = None


_active_profile: ContextVar[ConnectionProfile | None] = ContextVar(
    "active_llm_connection_profile", default=None
)
_routing_context: ContextVar[ConnectionRoutingContext | None] = ContextVar(
    "llm_connection_routing_context", default=None
)


def current_connection_profile() -> ConnectionProfile | None:
    return _active_profile.get()


def current_connection_routing_context() -> ConnectionRoutingContext | None:
    return _routing_context.get()


def set_connection_profile(profile: ConnectionProfile | None) -> Token:
    return _active_profile.set(profile)


def reset_connection_profile(token: Token) -> None:
    _active_profile.reset(token)


def set_connection_routing_context(
    storage: Any,
    tenant_id: str,
    explicit_bifrost_key: str | None = None,
    *,
    pinned_connection_slug: str | None = None,
    pinned_model_id: str | None = None,
    pinned_native_model_id: str | None = None,
) -> Token:
    return _routing_context.set(ConnectionRoutingContext(
        storage, tenant_id, explicit_bifrost_key, pinned_connection_slug, pinned_model_id,
        pinned_native_model_id,
    ))


def reset_connection_routing_context(token: Token) -> None:
    _routing_context.reset(token)


def bind_project_bifrost_key(project: Mapping[str, Any] | None, key: str | None) -> str | None:
    context = project.get("shared_context") if project else None
    if key and context is not None:
        setattr(context, "_ephemeral_bifrost_key", key)
        setattr(context, "_ephemeral_api_key", key)
    return key or (
        getattr(context, "_ephemeral_bifrost_key", None) if context is not None else None
    )


def route_each_model_call(method):
    signature = inspect.signature(method)

    async def resolve(self, args, kwargs):
        routing = _routing_context.get()
        if routing is None:
            storage = getattr(self, "model_config_storage", None)
            if (
                current_connection_profile() is not None
                or os.getenv("USE_BIFROST", "false").lower() != "true"
                or storage is None
                or getattr(storage, "tenant_llm_connection_store", None) is None
            ):
                return None, args, kwargs
            bound = signature.bind_partial(self, *args, **kwargs)
            model = bound.arguments.get("model") or getattr(self, "default_model", None)
            if not isinstance(model, str) or not model:
                return None, args, kwargs
            from llm.connection_resolver import _resolve_system_model, _system_profile

            profile, native_model, _ = await _resolve_system_model(
                storage, _system_profile("__system__"), model
            )
            bound.arguments["model"] = native_model or model
            token = set_connection_profile(profile)
            return token, bound.args[1:], bound.kwargs
        bound = signature.bind_partial(self, *args, **kwargs)
        model = bound.arguments.get("model") or getattr(self, "default_model", None)
        if not isinstance(model, str) or not model:
            return None, args, kwargs
        from llm.connection_resolver import resolve_connection_profile

        storage, tenant_id, explicit_key = routing.storage, routing.tenant_id, routing.explicit_bifrost_key
        profile, native_model, _ = await resolve_connection_profile(
            storage,
            tenant_id,
            model_id=(
                SelectedModelRoute(routing.pinned_native_model_id)
                if routing.pinned_connection_slug == "system"
                and routing.pinned_native_model_id
                and not isinstance(model, SelectedModelRoute)
                and model in {routing.pinned_model_id, routing.pinned_native_model_id}
                else model
            ),
            explicit_bifrost_key=explicit_key,
            pinned_connection_slug=(
                routing.pinned_connection_slug
                if model in {routing.pinned_model_id, routing.pinned_native_model_id}
                else None
            ),
        )
        bound.arguments["model"] = native_model or model
        token = set_connection_profile(profile)
        return token, bound.args[1:], bound.kwargs

    if inspect.isasyncgenfunction(method):
        @wraps(method)
        async def generator(self, *args, **kwargs):
            token, routed_args, routed_kwargs = await resolve(self, args, kwargs)
            try:
                async for item in method(self, *routed_args, **routed_kwargs):
                    yield item
            finally:
                if token is not None:
                    reset_connection_profile(token)
        return generator

    @wraps(method)
    async def wrapper(self, *args, **kwargs):
        token, routed_args, routed_kwargs = await resolve(self, args, kwargs)
        try:
            return await method(self, *routed_args, **routed_kwargs)
        finally:
            if token is not None:
                reset_connection_profile(token)

    return wrapper


def route_project_workflow(method):
    @wraps(method)
    async def wrapper(self, project_id, *args, **kwargs):
        project = self.active_projects.get(project_id) or {}
        tenant_id = str(project.get("tenant_id") or "").strip()
        if not tenant_id:
            context = project.get("shared_context")
            tenant_id = str(getattr(context, "tenant_id", "") or "").strip()
        if not tenant_id:
            return await method(self, project_id, *args, **kwargs)
        identity = project.get("llm_connection_identity") or {}
        inherited = _routing_context.get()
        explicit_key = (
            inherited.explicit_bifrost_key
            if inherited and inherited.tenant_id == tenant_id
            else bind_project_bifrost_key(project, None)
        )
        token = set_connection_routing_context(
            self.storage,
            tenant_id,
            explicit_key,
            pinned_connection_slug=identity.get("slug") or (inherited.pinned_connection_slug if inherited else None),
            pinned_model_id=identity.get("model_id") or (inherited.pinned_model_id if inherited else None),
            pinned_native_model_id=identity.get("native_model_id") or (inherited.pinned_native_model_id if inherited else None),
        )
        try:
            return await method(self, project_id, *args, **kwargs)
        finally:
            reset_connection_routing_context(token)
    return wrapper
