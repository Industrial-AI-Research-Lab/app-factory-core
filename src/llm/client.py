"""
LLM Client Wrapper

Abstracts LLM provider (OpenAI, etc.) for easy swapping.
Handles:
- Chat completions
- Streaming
- Error handling
- Rate limiting
- Model-specific configuration gates
- Reasoning support via ModelConfigRegistry
"""

import logging
import os
import re
import time
import asyncio
import uuid
from dataclasses import replace
from contextvars import ContextVar
from functools import wraps
import inspect
from typing import Any, Callable, Dict, List, NamedTuple, Optional

import httpx
from openai import APIStatusError, AsyncOpenAI, BadRequestError
from telemetry.tracer import get_tracer

from llm.agent_model_params import (
    AgentModelParamsValidationError,
    DEFAULT_AGENT_MODEL,
    resolve_model_config,
    validate_model_params_against_config,
)
from llm.bifrost_route_receipt import route_receipt_from_headers
from llm.model_pricing import calculate_call_cost, reported_call_cost
from llm.errors import (
    ContextOverflowError,
    StructuredOutputRejectedError,
    context_overflow_from_bad_request,
)
from llm.connection_profile import current_connection_profile, route_each_model_call
from llm.spend import record_llm_spend
from llm.bifrost_endpoint import connection_catalog_source_is_current
from llm.providers.registry import get_provider_adapter
from llm.response_cache import cache_outcome
from llm.tenant_endpoint_policy import tenant_http_client
from llm.model_config import get_model_registry
from llm.reasoning_signals import ReasoningTally
from llm.request_policy import (
    DefaultTemperature,
    UNSET,
    TemperatureInput,
    resolve_temperature_input,
)
from utils.llm_json import parse_llm_json_object
from utils.phase_output_contract import strict_output_schema_error
try:
    # Optional import for typing/enum; at runtime tracer handles kind lazily
    from opentelemetry.trace import SpanKind as _SpanKind
except Exception:  # pragma: no cover - optional dep
    class _SpanKind:  # type: ignore
        CLIENT = object()

logger = logging.getLogger(__name__)


_MODEL_DATE_SUFFIX = re.compile(r"-(?:\d{4}-\d{2}-\d{2}|\d{8})$")


def _normalize_model_id(
    model: str,
    *,
    bifrost_provider: Optional[str] = None,
    strip_date: bool = False,
) -> str:
    name = model
    if bifrost_provider:
        prefix = f"{bifrost_provider}/"
        if name.startswith(prefix):
            name = name[len(prefix) :]
    name = name.rsplit("/", 1)[-1]
    if strip_date:
        name = _MODEL_DATE_SUFFIX.sub("", name)
    return name


def is_model_substituted(
    requested_model: str,
    served_model: Optional[str],
    *,
    bifrost_provider: Optional[str] = None,
) -> bool:
    """Provider prefixes are ignored on both sides. A dated snapshot suffix on the
    served model is ignored only when the request itself has no date, so
    ``gpt-4o-mini`` matches ``gpt-4o-mini-2024-07-18``, but two different dated
    snapshots stay distinct.
    """
    if not served_model:
        return False
    requested = _normalize_model_id(
        requested_model, bifrost_provider=bifrost_provider
    )
    strip_served_date = _MODEL_DATE_SUFFIX.search(requested) is None
    served = _normalize_model_id(
        served_model,
        bifrost_provider=bifrost_provider,
        strip_date=strip_served_date,
    )
    return requested != served


# Per-chunk LLM stream logging. Off by default — chunks are very high volume
# (one per ~10ms during text streaming). Set LOG_LLM_CHUNKS=true in the env to
# enable when debugging "no UI updates for N seconds" reports — the log then
# shows the actual upstream chunk timing so we can prove whether the silence
# is upstream (e.g. a model that buffers reasoning server-side and dumps at
# the end like nvidia/nemotron-3-super-120b-a12b:free) or in our pipeline.
_LOG_LLM_CHUNKS = os.getenv("LOG_LLM_CHUNKS", "").lower() == "true"


def _log_cache_outcome(model: Any, cache: Optional[Dict[str, Any]]) -> None:
    if cache is not None:
        logger.info(
            "[LLM_CACHE] model=%s hit=%s hit_type=%s cache_id=%s — gateway cache verdict",
            model, cache["hit"], cache["hit_type"], cache["cache_id"],
        )


def _normalized_usage(usage: Any, *, responses_api: bool = False) -> dict[str, Any]:
    def value(name: str) -> Any:
        return usage.get(name) if isinstance(usage, dict) else getattr(usage, name, None)

    input_tokens = value("input_tokens" if responses_api else "prompt_tokens")
    output_tokens = value("output_tokens" if responses_api else "completion_tokens")
    total_tokens = value("total_tokens")
    if total_tokens is None and isinstance(input_tokens, int) and isinstance(output_tokens, int):
        total_tokens = input_tokens + output_tokens
    normalized = {
        "prompt_tokens": input_tokens,
        "completion_tokens": output_tokens,
        "total_tokens": total_tokens,
    }
    cost = reported_call_cost(usage)
    if cost is not None:
        normalized["cost"] = {"total_cost": cost}
    return normalized


class ImageGenerationResult(NamedTuple):
    request_id: str
    served_model: str
    images: List[str]
    connection_provider: str
    text: str = ""


class ImageGenerationOutcomeUnknown(Exception):
    """Paid image call may have been charged; do not retry."""


_SAFE_IMAGE_HTTP_STATUSES = frozenset({400, 401, 403, 404, 422, 429})


def _api_status_nested_unsafe_image_code(exc: APIStatusError) -> bool:
    body = getattr(exc, "body", None)
    nested = body.get("error") if isinstance(body, dict) else None
    candidates = []
    if isinstance(nested, dict):
        candidates.append(nested.get("code"))
    if isinstance(body, dict):
        candidates.append(body.get("code"))
    candidates.append(getattr(exc, "code", None))
    for raw in candidates:
        text = str(raw or "").strip()
        if not text.isdigit():
            continue
        try:
            nested_code = int(text)
        except (TypeError, ValueError):
            continue
        if nested_code not in _SAFE_IMAGE_HTTP_STATUSES:
            return True
    return False


def _is_safe_image_gateway_retry(exc: BaseException) -> bool:
    seen: set[int] = set()
    cur: Optional[BaseException] = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, httpx.ConnectError) and not isinstance(
            cur, (httpx.ConnectTimeout, httpx.ReadTimeout)
        ):
            return True
        if isinstance(cur, APIStatusError):
            try:
                code = int(getattr(cur, "status_code", None) or 0)
            except (TypeError, ValueError):
                return False
            if code not in _SAFE_IMAGE_HTTP_STATUSES:
                return False
            if code == 400 and _api_status_nested_unsafe_image_code(cur):
                return False
            return True
        cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
    return False


def _message_from_image_choices(choices: Any) -> Any:
    if not isinstance(choices, list) or not choices:
        raise ImageGenerationOutcomeUnknown("image response choices missing or empty")
    first = choices[0]
    if isinstance(first, dict):
        if "message" not in first:
            raise ImageGenerationOutcomeUnknown("image response choice has no message")
        message = first.get("message")
    elif not hasattr(first, "message"):
        raise ImageGenerationOutcomeUnknown("image response choice has no message")
    else:
        message = getattr(first, "message", None)
    if message is None:
        raise ImageGenerationOutcomeUnknown("image response choice has no message")
    return message


def _text_from_message(message: Any) -> str:
    if isinstance(message, dict):
        content = message.get("content")
    else:
        content = getattr(message, "content", None)
    if isinstance(content, str):
        return content.strip()
    if not isinstance(content, list):
        return ""
    parts = []
    for part in content:
        text = part.get("text") if isinstance(part, dict) else getattr(part, "text", None)
        if isinstance(text, str) and text.strip():
            parts.append(text.strip())
    return "\n".join(parts)


def _image_data_urls_from_message(message: Any) -> List[str]:
    if message is None:
        return []
    if isinstance(message, dict):
        raw_images = message.get("images")
    else:
        extra = getattr(message, "model_extra", None) or {}
        raw_images = extra.get("images") if isinstance(extra, dict) else None
        if raw_images is None:
            raw_images = getattr(message, "images", None)
    if not isinstance(raw_images, list):
        return []
    urls: List[str] = []
    for item in raw_images:
        url = None
        if isinstance(item, dict):
            image_url = item.get("image_url")
            if isinstance(image_url, dict):
                url = image_url.get("url")
            elif isinstance(image_url, str):
                url = image_url
        else:
            image_url = getattr(item, "image_url", None)
            if isinstance(image_url, dict):
                url = image_url.get("url")
            elif image_url is not None:
                url = getattr(image_url, "url", None)
        if isinstance(url, str) and url.startswith("data:") and "," in url:
            urls.append(url)
    return urls


def _borrow_cached_clients(method):
    if inspect.isasyncgenfunction(method):
        @wraps(method)
        async def generator(self, *args, **kwargs):
            route_token = self._route_receipt.set(None)
            token, borrowed = self._begin_client_borrow()
            try:
                async for item in method(self, *args, **kwargs):
                    yield item
            finally:
                try:
                    await self._end_client_borrow(token, borrowed)
                finally:
                    self._route_receipt.reset(route_token)
        return generator

    @wraps(method)
    async def wrapper(self, *args, **kwargs):
        route_token = self._route_receipt.set(None)
        token, borrowed = self._begin_client_borrow()
        try:
            return await method(self, *args, **kwargs)
        finally:
            try:
                await self._end_client_borrow(token, borrowed)
            finally:
                self._route_receipt.reset(route_token)
    return wrapper


class LLMClient:
    """
    Wrapper for LLM API calls.
    
    Makes it easy to swap providers (OpenAI → Anthropic → Local, etc.)
    """
    
    def __init__(
        self,
        api_key: Optional[str] = None,
        default_model: str = DEFAULT_AGENT_MODEL,
        default_temperature: float = 0.2,
        use_bifrost: bool = False,
        fallback_models: Optional[List[str]] = None,
        model_config_storage: Any = None,
        http_client_factory: Optional[Callable[..., httpx.AsyncClient]] = None,
    ):
        """
        Args:
            api_key: OpenAI API key (or get from env)
            default_model: Default model to use
            default_temperature: Default temperature
            use_bifrost: If True, route all LLM calls through Bifrost gateway
            fallback_models: List of fallback models (used with Bifrost)
            model_config_storage: Optional storage backend for catalog capabilities
        """
        self.api_key = api_key or os.getenv("OPENAI_API_KEY")
        self.default_model = default_model
        self.default_temperature = default_temperature
        self.use_bifrost = use_bifrost or os.getenv("USE_BIFROST", "false").lower() == "true"
        self.model_config_storage = model_config_storage
        self._http_client_factory = http_client_factory
        
        # Bifrost virtual key for x-bf-vk header
        self.bifrost_vk = os.getenv("BIFROST_VK")
        self.bifrost_url = os.getenv("BIFROST_URL", "http://localhost:8080/v1")
        self.bifrost_provider = os.getenv("BIFROST_PROVIDER", "openrouter")
        self._fallback_models_explicit = (
            fallback_models is not None or "BIFROST_FALLBACK_MODELS" in os.environ
        )
        
        if fallback_models is not None:
            self.fallback_models = list(fallback_models)
        elif "BIFROST_FALLBACK_MODELS" in os.environ:
            raw = os.environ["BIFROST_FALLBACK_MODELS"].strip()
            self.fallback_models = (
                [m.strip() for m in raw.split(",") if m.strip()] if raw else []
            )
        else:
            self.fallback_models = []
        
        # Cache for override clients to avoid resource leaks
        self._override_clients: Dict[tuple, AsyncOpenAI] = {}
        self._client_borrow_counts: Dict[int, int] = {}
        self._retired_clients: Dict[int, AsyncOpenAI] = {}
        self._borrowed_clients: ContextVar[dict[int, AsyncOpenAI] | None] = ContextVar(
            f"llm_client_borrowed_{id(self)}", default=None
        )
        self._route_receipt: ContextVar[dict | None] = ContextVar(
            f"llm_route_receipt_{id(self)}", default=None
        )
        
        # Configure default client
        self.client = self._create_client()
        if self.use_bifrost:
            vk_status = "[SET]" if self.bifrost_vk else "[MISSING]"
            if self.client:
                logger.info(f"✅ Bifrost enabled at {self.bifrost_url} | VK={vk_status} | fallbacks={self.fallback_models}")
            else:
                logger.error(f"❌ Bifrost enabled but client is None - BIFROST_VK={vk_status}")
        # Tracing
        self.tracer = get_tracer()

    async def _record_run_spend(
        self,
        *,
        response_id: Optional[str],
        usage: Any,
        requested_model: Optional[str] = None,
        served_model: Optional[str] = None,
    ) -> None:
        substituted = is_model_substituted(
            requested_model or "",
            served_model,
            bifrost_provider=getattr(self, "bifrost_provider", None),
        )
        await record_llm_spend(
            response_id=response_id,
            usage=usage,
            model=served_model or requested_model,
            model_substituted=substituted,
        )
    
    def _get_or_create_client(self, api_key_override: Optional[str] = None) -> Optional[AsyncOpenAI]:
        """
        Get or create an OpenAI client. Caches override clients to avoid resource leaks.
        """
        profile = current_connection_profile()
        if profile is not None:
            if api_key_override and api_key_override != profile.api_key:
                profile = replace(profile, api_key=api_key_override)
            cache_key = profile.cache_key
            if cache_key not in self._override_clients:
                client = self._create_profile_client(profile)
                if client:
                    self._override_clients[cache_key] = client
                    if len(self._override_clients) > 128:
                        oldest_key = next(iter(self._override_clients))
                        evicted = self._override_clients.pop(oldest_key)
                        self._retire_client(evicted)
            return self._track_client_borrow(self._override_clients.get(cache_key))

        if not api_key_override:
            return self._track_client_borrow(self.client)
        
        # Check cache first
        if api_key_override in self._override_clients:
            return self._track_client_borrow(self._override_clients[api_key_override])
        
        # Create and cache new client
        client = self._create_client(api_key_override)
        if client:
            self._override_clients[api_key_override] = client
            if len(self._override_clients) > 128:
                oldest_key = next(iter(self._override_clients))
                evicted = self._override_clients.pop(oldest_key)
                self._retire_client(evicted)
        return self._track_client_borrow(client)

    def _begin_client_borrow(self):
        borrowed: dict[int, AsyncOpenAI] = {}
        return self._borrowed_clients.set(borrowed), borrowed

    def _track_client_borrow(self, client):
        borrowed = self._borrowed_clients.get()
        if client is None or borrowed is None or id(client) in borrowed:
            return client
        client_id = id(client)
        borrowed[client_id] = client
        self._client_borrow_counts[client_id] = self._client_borrow_counts.get(client_id, 0) + 1
        return client

    async def _end_client_borrow(self, token, borrowed) -> None:
        self._borrowed_clients.reset(token)
        closable = []
        for client_id in borrowed:
            remaining = self._client_borrow_counts.get(client_id, 0) - 1
            if remaining > 0:
                self._client_borrow_counts[client_id] = remaining
                continue
            self._client_borrow_counts.pop(client_id, None)
            client = self._retired_clients.pop(client_id, None)
            if client is not None:
                closable.append(client)
        if closable:
            await asyncio.gather(*(client.close() for client in closable), return_exceptions=True)

    def _retire_client(self, client) -> None:
        client_id = id(client)
        self._retired_clients[client_id] = client
        if self._client_borrow_counts.get(client_id, 0) == 0:
            asyncio.create_task(self._close_retired_client(client_id))

    async def _close_retired_client(self, client_id: int) -> None:
        client = self._retired_clients.pop(client_id, None)
        if client is not None:
            await client.close()

    async def close(self) -> None:
        clients = list(self._override_clients.values()) + list(self._retired_clients.values())
        self._override_clients.clear()
        self._retired_clients.clear()
        self._client_borrow_counts.clear()
        if self.client:
            clients.append(self.client)
            self.client = None
        await asyncio.gather(*(client.close() for client in clients), return_exceptions=True)

    def _create_profile_client(self, profile) -> Optional[AsyncOpenAI]:
        adapter = get_provider_adapter(profile.provider_type)
        if not profile.api_key:
            logger.warning(
                "[LLM_CONNECTION] tenant_id=%s connection=%s provider=%s — credential missing",
                profile.tenant_id,
                profile.slug,
                profile.provider_type,
            )
            return None
        headers = adapter.request_headers(profile)
        factory = self._http_client_factory or (
            tenant_http_client if profile.enforce_endpoint_policy else httpx.AsyncClient
        )
        http_client = factory(headers=headers or None)
        if adapter.strips_authorization:
            async def strip_authorization(request: httpx.Request) -> None:
                request.headers.pop("authorization", None)
            http_client.event_hooks["request"].append(strip_authorization)
        if profile.provider_type == "bifrost":
            http_client.event_hooks["response"].append(self._record_bifrost_response)
        return AsyncOpenAI(
            api_key=profile.api_key if not adapter.strips_authorization else "bifrost",
            base_url=adapter.normalize_base_url(profile),
            http_client=http_client,
        )

    def _uses_bifrost(self) -> bool:
        profile = current_connection_profile()
        return profile.provider_type == "bifrost" if profile else self.use_bifrost

    async def _record_bifrost_response(self, response: httpx.Response) -> None:
        self._route_receipt.set(route_receipt_from_headers(response.headers))

    def _confirmed_route_metadata(self) -> dict:
        return dict(self._route_receipt.get() or {}) if self._uses_bifrost() else {}

    async def _confirmed_route_cost(self, usage: Any) -> float | None:
        receipt = self._confirmed_route_metadata()
        route = receipt.get("actual_route")
        profile = current_connection_profile()
        if (
            not route or usage is None
            or (profile is not None and profile.slug != "system")
        ):
            return None
        reported = reported_call_cost(usage)
        if reported is not None:
            return reported
        storage = self.model_config_storage
        if storage is None:
            return None
        try:
            status = await storage.db.system_info.find_one({"_id": "llm_system_catalog"})
            generation = status.get("active_catalog_generation") if status else None
            if not generation or status.get("catalog_stale"):
                return None
            rows = await storage.tenant_llm_connection_store.get_catalog_generation_matches(
                "__system__", "system", generation, route
            )
            if len(rows) != 1:
                return None

            def token_count(*names):
                for name in names:
                    value = usage.get(name) if isinstance(usage, dict) else getattr(usage, name, None)
                    if value is not None:
                        return value
                return None

            return calculate_call_cost(
                rows[0].get("provider_input_price"),
                rows[0].get("provider_output_price"),
                token_count("prompt_tokens", "input_tokens"),
                token_count("completion_tokens", "output_tokens"),
            )
        except Exception:
            logger.warning(
                "[LLM_COST] route_cost=unavailable route=%s", route, exc_info=True
            )
            return None

    def _active_fallback_models(self):
        profile = current_connection_profile()
        if profile and profile.fallback_models is not None:
            return profile.fallback_models
        if (
            profile is not None
            and profile.slug != "system"
            and profile.provider_type == "bifrost"
            and not self._fallback_models_explicit
        ):
            return ["openrouter/openai/gpt-5-mini", "openrouter/openai/gpt-4o"]
        return self.fallback_models
    
    def _create_client(self, api_key_override: Optional[str] = None) -> Optional[AsyncOpenAI]:
        """
        Create an OpenAI client, configured for Bifrost if enabled.
        
        For Bifrost, uses x-bf-vk header with virtual key.
        """
        if self.use_bifrost:
            # Use Bifrost with virtual key header
            vk = api_key_override or self.bifrost_vk
            if not vk:
                logger.warning("Bifrost enabled but BIFROST_VK not set (override=%s, env=%s)", 
                              '[SET]' if api_key_override else '[NONE]',
                              '[SET]' if self.bifrost_vk else '[MISSING]')
                return None
            logger.debug("[LLM_CONNECTION] provider=bifrost credential=%s — creating SDK client", "[SET]" if vk else "[MISSING]")
            # Use custom httpx client with headers explicitly set.
            # Also strip Authorization header to match the working curl/Postman requests
            # (Bifrost auth should be via x-bf-vk).
            async def preprocess_request(request: httpx.Request) -> None:
                request.headers.pop("authorization", None)
                has_vk = "x-bf-vk" in request.headers
                has_auth = "authorization" in request.headers
                logger.info(
                    "[HTTPX] %s %s | x-bf-vk=%s auth=%s",
                    request.method,
                    request.url,
                    "[SET]" if has_vk else "[MISSING]",
                    "[PRESENT]" if has_auth else "[STRIPPED]",
                )

            http_client = httpx.AsyncClient(
                headers={"x-bf-vk": vk},
                event_hooks={"request": [preprocess_request], "response": [self._record_bifrost_response]},
            )
            return AsyncOpenAI(
                api_key="bifrost",  # Required by SDK, actual auth via x-bf-vk header
                base_url=self.bifrost_url,
                http_client=http_client
            )
        else:
            # Direct OpenAI
            key = api_key_override or self.api_key
            if not key:
                return None
            return AsyncOpenAI(api_key=key)
    
    def _apply_model_gates(
        self,
        model: str,
        temperature: Optional[float],
        **kwargs,
    ) -> tuple:
        """
        Apply temperature constraints from the shared model registry.
        
        Args:
            model: Model name (without provider prefix)
            temperature: Requested temperature
            **kwargs: Other parameters
        
        Returns:
            (modified_temperature, modified_kwargs)
        """
        config = get_model_registry().get_config(model)
        effective_temperature = config.resolve_temperature(temperature)
        if temperature != effective_temperature:
            logger.info(
                "[MODEL_CONFIG] model=%s requested_temperature=%s "
                "effective_temperature=%s — applying temperature policy",
                model,
                temperature,
                effective_temperature,
            )

        return effective_temperature, kwargs

    async def _resolve_model_config(self, model: str):
        """Resolve catalog capabilities when storage is explicitly available."""
        if self.model_config_storage is None:
            return get_model_registry().get_config(model)
        profile = current_connection_profile()
        if profile is not None:
            if profile.catalog_row is not None:
                return await resolve_model_config(
                    model,
                    storage=self.model_config_storage,
                    connection_catalog=[dict(profile.catalog_row)],
                    system_bifrost=profile.slug == "system" and profile.provider_type == "bifrost",
                )
            store = getattr(self.model_config_storage, "tenant_llm_connection_store", None)
            if store is not None:
                rows = []
                if profile.slug == "system":
                    status_doc = await self.model_config_storage.db.system_info.find_one({"_id": "llm_system_catalog"})
                    generation = status_doc.get("active_catalog_generation") if status_doc else None
                    if generation and not status_doc.get("catalog_stale"):
                        rows = await store.get_catalog_generation("__system__", "system", generation)
                else:
                    connection = await store.get_connection(profile.tenant_id, profile.slug)
                    if (
                        connection
                        and not connection.get("catalog_stale")
                        and connection_catalog_source_is_current(connection)
                    ):
                        rows = await store.get_active_catalog(profile.tenant_id, profile.slug)
                return await resolve_model_config(
                    model,
                    storage=self.model_config_storage,
                    connection_catalog=rows,
                    system_bifrost=profile.slug == "system" and profile.provider_type == "bifrost",
                )
        return await resolve_model_config(
            model,
            storage=self.model_config_storage,
        )

    async def _resolve_temperature_policy(
        self,
        model: str,
        requested_temperature: TemperatureInput = UNSET,
    ):
        config = await self._resolve_model_config(model)
        selected_temperature = resolve_temperature_input(
            requested_temperature, default_temperature=self.default_temperature,
        )
        effective_temperature = config.resolve_temperature(selected_temperature)
        profile = current_connection_profile()
        if (
            profile is not None
            and profile.slug == "system"
            and profile.provider_type == "bifrost"
            and config.supports_temperature is not True
            and config.force_temperature is None
            and (requested_temperature is UNSET or isinstance(requested_temperature, DefaultTemperature))
        ):
            effective_temperature = None
        if requested_temperature != effective_temperature:
            logger.info(
                "[MODEL_CONFIG] model=%s requested_temperature=%s "
                "effective_temperature=%s supported=%s — applying temperature policy",
                model,
                requested_temperature,
                effective_temperature,
                config.supports_temperature,
            )
        return config, effective_temperature

    @staticmethod
    def _validate_runtime_reasoning_effort(
        *,
        model: str,
        model_config,
        reasoning_effort: Optional[str],
    ) -> Optional[str]:
        """Log (but no longer block) when runtime input violates catalog efforts.

        Catalog metadata is often incomplete/wrong (see agent_model_params.py),
        so this never fails closed anymore — the real provider call is the
        source of truth, and the caller retries without reasoning_effort if
        the provider actually rejects it (see client.py's BadRequestError
        retry handling).
        """
        from llm.model_config import ModelCapability

        if not reasoning_effort:
            # A caller that skipped the agent-level resolver (validate_
            # effective_agent_model_params) — e.g. /api/settings/test-model,
            # title generation, any future direct LLMClient use — can still
            # reach this with an empty effort on a model that can't run
            # without reasoning. Apply the same catalog-default substitution
            # here as a last line of defense, so every caller of chat_
            # completion/stream_responses/stream_completion_with_callback is
            # covered, not just the ones that went through the resolver.
            if model_config.reasoning.mandatory:
                default_effort = model_config.reasoning.default_effort or "medium"
                logger.info(
                    "[MODEL_PARAMS] model=%s — mandatory reasoning with no "
                    "effort provided at call time, defaulting to '%s'",
                    model,
                    default_effort,
                )
                return default_effort
            return None
        if not model_config.supports(ModelCapability.REASONING):
            return None
        try:
            validate_model_params_against_config(
                model=model,
                temperature=None,
                reasoning_effort=reasoning_effort,
                config=model_config,
                fields_to_validate={"reasoning_effort"},
            )
        except AgentModelParamsValidationError as exc:
            logger.warning(
                "[MODEL_CONFIG] model=%s field=%s value=%s allowed=%s "
                "— catalog flags this reasoning effort, letting the provider decide",
                model,
                exc.field,
                reasoning_effort,
                exc.allowed,
            )
        return reasoning_effort

    def _supports_json_mode(self, model: str) -> bool:
        """Return True if `model` accepts OpenAI-style response_format=json_object.

        Falls back to the registry's generic-config inference for unknown
        model IDs — only OpenAI-family models default to JSON_MODE there.
        """
        try:
            from llm.model_config import ModelCapability
            registry = get_model_registry()
            cfg = registry.get_config(model)
            return cfg.supports(ModelCapability.JSON_MODE)
        except Exception as e:
            # If the registry is broken for some reason, fail open so we don't
            # break callers that previously worked. The provider call will
            # error out cleanly if the model truly doesn't support it.
            logger.debug(f"_supports_json_mode lookup failed for {model}: {e}")
            return True

    def supports_json_schema_output(self, model: str) -> bool:
        try:
            from llm.model_config import ModelCapability

            return get_model_registry().get_config(model).supports(
                ModelCapability.JSON_SCHEMA
            )
        except Exception as exc:
            logger.debug(
                "json schema output capability lookup failed model=%s error=%s",
                model,
                exc,
            )
            return False

    def phase_output_response_format(
        self, model: str, schema: dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        if not self.supports_json_schema_output(model):
            return None
        compatibility_error = strict_output_schema_error(schema)
        if compatibility_error is not None:
            logger.warning(
                "[PHASE] model=%s native structured output disabled: %s",
                model,
                compatibility_error,
            )
            return None
        return {
            "type": "json_schema",
            "json_schema": {
                "name": "phase_output",
                "strict": True,
                "schema": schema,
            },
        }

    def _format_model_name(self, model: str) -> str:
        """
        Format model name for Bifrost compatibility.
        
        Bifrost requires 'provider/model' format (e.g., 'openrouter/gpt-5-mini').
        Provider prefix is set via BIFROST_PROVIDER env var (default: openrouter).
        If already in correct format or not using Bifrost, returns as-is.
        """
        profile = current_connection_profile()
        if profile:
            adapter = get_provider_adapter(profile.provider_type)
            formatter = getattr(adapter, "native_model_id", None)
            return formatter(model, profile) if formatter else model
        if not self.use_bifrost:
            return model

        provider_prefix = f"{self.bifrost_provider}/"

        # When using Bifrost we always want the top-level provider prefix (default: openrouter)
        # even if the underlying model id itself contains slashes (e.g. openai/gpt-4o).
        if model.startswith(provider_prefix):
            return model

        return f"{provider_prefix}{model}"

    @route_each_model_call
    @_borrow_cached_clients
    async def generate_image(
        self,
        model: Optional[str],
        *,
        image_model: str,
        prompt: str,
    ) -> "ImageGenerationResult":
        """Writes no LLM spend row: the caller records one ``kind=image`` row,
        so the call is not charged twice."""
        client = self._get_or_create_client()
        if not client:
            raise ValueError("OpenAI API key or BIFROST_VK not provided")
        profile = current_connection_profile()
        connection_provider = profile.provider_type if profile else "image"
        provider = (os.getenv("IMAGE_GEN_PROVIDER") or "").strip()
        model_name = (
            f"{provider}/{image_model}"
            if provider
            else self._format_model_name(image_model)
        )
        # Paid call: AsyncOpenAI retries 429/5xx by default; one gateway 200 is one charge.
        try:
            raw = await client.with_options(max_retries=0).chat.completions.with_raw_response.create(
                model=model_name,
                messages=[{"role": "user", "content": prompt}],
                extra_body={"modalities": ["image", "text"]},
                timeout=120.0,
            )
        except Exception as exc:
            if _is_safe_image_gateway_retry(exc):
                raise
            raise ImageGenerationOutcomeUnknown(
                f"{type(exc).__name__}: {exc}"
            ) from exc
        try:
            body = raw.parse()
            message = _message_from_image_choices(getattr(body, "choices", None))
        except ImageGenerationOutcomeUnknown:
            raise
        except Exception as exc:
            raise ImageGenerationOutcomeUnknown(
                f"{type(exc).__name__}: {exc}"
            ) from exc
        header_id = ""
        headers = getattr(raw, "headers", None)
        if headers is not None:
            header_id = str(headers.get("x-request-id") or "").strip()
        body_id = str(getattr(body, "id", None) or "").strip()
        request_id = header_id or body_id or f"image-local-{uuid.uuid4().hex}"
        served_model = str(getattr(body, "model", None) or model_name)
        return ImageGenerationResult(
            request_id=request_id,
            served_model=served_model,
            images=_image_data_urls_from_message(message),
            connection_provider=connection_provider,
            text=_text_from_message(message),
        )

    @staticmethod
    def _merge_extra_body(
        request_params: Dict[str, Any],
        extra_body: Optional[Dict[str, Any]],
    ) -> None:
        """Merge caller/model extras with fields already prepared for the request."""
        if extra_body is None:
            return

        merged_extra_body = dict(request_params.get("extra_body") or {})
        merged_extra_body.update(extra_body)
        if merged_extra_body:
            request_params["extra_body"] = merged_extra_body

    def _apply_chat_reasoning_effort(
        self,
        request_params: Dict[str, Any],
        reasoning_effort: Optional[str],
    ) -> None:
        """Add reasoning effort using the active Chat Completions transport contract."""
        if not reasoning_effort:
            return

        extra_body = dict(request_params.get("extra_body") or {})
        extra_body.pop("reasoning", None)
        extra_body.pop("reasoning_effort", None)
        if extra_body:
            request_params["extra_body"] = extra_body
        else:
            request_params.pop("extra_body", None)

        profile = current_connection_profile()
        adapter = get_provider_adapter(profile.provider_type) if profile else None
        field, value = adapter.chat_reasoning(reasoning_effort) if adapter else (
            ("extra_body.reasoning", {"effort": reasoning_effort})
            if self.use_bifrost else ("reasoning_effort", reasoning_effort)
        )
        request_params.pop("reasoning_effort", None)
        if field == "extra_body.reasoning":
            extra_body["reasoning"] = value
            request_params["extra_body"] = extra_body
        else:
            request_params[field] = value

    @staticmethod
    def _bad_request_named_sampling_params(exc: BadRequestError) -> set:
        """Which of {'temperature', 'reasoning'} this 400's body actually
        names as the offending field — never both just because one was named.

        Bifrost proxies upstream failures (rate limits, capacity) through a
        generic HTTP 400 envelope too — those carry a nested `error.code`
        that is itself a non-4xx upstream status (e.g. `'code': '502'`) and
        have nothing to do with our request parameters. Only param/message
        evidence — not "it was an HTTP 400" — earns a strip-and-retry;
        anything else re-raises so the caller's existing backoff/retry
        handles it instead.

        Returning the *specific* named param(s) (not just a bool) matters:
        a 400 that names only temperature must not also cost the caller its
        reasoning_effort, and vice versa — see _strip_named_sampling_params.
        """
        body = exc.body if isinstance(exc.body, dict) else {}
        nested_error = body.get("error") if isinstance(body.get("error"), dict) else {}

        param = (exc.param or body.get("param") or nested_error.get("param") or "").lower()
        named = {key for key in ("temperature", "reasoning") if key in param}
        if named:
            return named

        for raw_code in (nested_error.get("code"), body.get("code"), exc.code):
            code = str(raw_code or "")
            if code.isdigit() and not code.startswith("4"):
                # A numeric, non-4xx code (nested or top-level) means the
                # gateway is relaying an upstream failure — not rejecting
                # our request parameters.
                return set()

        message = f"{exc.message or ''} {nested_error.get('message') or ''}".lower()
        return {key for key in ("temperature", "reasoning") if key in message}

    @staticmethod
    def _bad_request_rejects_response_format(exc: BadRequestError) -> bool:
        body = exc.body if isinstance(exc.body, dict) else {}
        nested_error = body.get("error") if isinstance(body.get("error"), dict) else {}
        param = str(
            getattr(exc, "param", None)
            or body.get("param")
            or nested_error.get("param")
            or ""
        ).lower()
        if param == "response_format" or param.startswith("response_format."):
            return True

        message = f"{exc.message or ''} {nested_error.get('message') or ''}".lower()
        if any(phrase in message for phrase in (
            "response_format",
            "response format",
            "json_schema",
            "json schema",
        )):
            return True

        codes = {
            str(code or "").lower()
            for code in (
                getattr(exc, "code", None),
                body.get("code"),
                nested_error.get("code"),
            )
        }
        if codes & {
            "invalid_response_format",
            "unsupported_response_format",
            "response_format_not_supported",
            "invalid_json_schema",
            "unsupported_json_schema",
            "json_schema_not_supported",
        }:
            return True

        return False

    @staticmethod
    def _bad_request_blames_sampling_params(exc: BadRequestError) -> bool:
        """True if the 400 names temperature and/or reasoning at all."""
        return bool(LLMClient._bad_request_named_sampling_params(exc))

    @staticmethod
    def _strip_named_sampling_params(
        request_params: Dict[str, Any],
        named: set,
        *,
        reasoning_mandatory: bool = False,
    ) -> Dict[str, Any]:
        """Remove only the sampling knobs the provider actually named, in place.

        Never strips the other, unnamed param — a 400 about temperature must
        not also cost the caller its reasoning_effort (or vice versa).

        For a model where reasoning is mandatory (reasoning.mandatory=True),
        'reasoning' is deliberately NOT stripped even if named: an omitted
        reasoning param would itself violate that model's own contract and
        likely 400 again on the retry, with no backoff for a third attempt.
        Leaving it untouched here means the caller's `if not dropped: raise`
        fires instead — a clean failure instead of a guaranteed second one.

        Handles both wire shapes used across this client: flat
        temperature/reasoning_effort/reasoning (Chat Completions without
        Bifrost, and the Responses API) and extra_body-nested
        reasoning/reasoning_effort (Chat Completions via Bifrost).
        """
        dropped: Dict[str, Any] = {}
        if "temperature" in named and "temperature" in request_params:
            dropped["temperature"] = request_params.pop("temperature")

        if "reasoning" in named and not reasoning_mandatory:
            for key in ("reasoning_effort", "reasoning"):
                if key in request_params:
                    dropped[key] = request_params.pop(key)
            extra_body = request_params.get("extra_body")
            if extra_body:
                for key in ("reasoning", "reasoning_effort"):
                    if key in extra_body:
                        dropped[f"extra_body.{key}"] = extra_body.pop(key)
                if not extra_body:
                    request_params.pop("extra_body", None)

        return dropped
    
    @route_each_model_call
    @_borrow_cached_clients
    async def chat_completion(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: TemperatureInput = UNSET,
        max_tokens: Optional[int] = None,
        tools: Optional[List[Dict]] = None,
        tool_choice: Optional[str] = None,
        api_key_override: Optional[str] = None,
        fallback_models_override: Optional[List[str]] = None,
        reasoning: Optional[bool] = None,  # Enable/disable reasoning for this call
        **kwargs
    ) -> Dict[str, Any]:
        """
        Get chat completion from LLM.
        
        Args:
            messages: List of {"role": "user/assistant/system", "content": "..."}
            model: Model to use (defaults to default_model)
            temperature: Temperature (0-2); explicit None uses the model default
            max_tokens: Max response tokens
            tools: List of tool definitions for function calling
            tool_choice: "auto", "none", or {"type": "function", "function": {"name": "..."}}
            reasoning: Enable/disable reasoning for models that support it (None = use model default)
        
        Returns:
            Dict with 'content' and optional 'tool_calls'
        """
        request_params: Dict[str, Any] = {}
        try:
            # Determine model and temperature
            selected_model = model or self.default_model
            selected_temperature = temperature
            
            # Get model config and apply model-specific parameters
            model_config, effective_temperature = await self._resolve_temperature_policy(
                selected_model, selected_temperature
            )
            config_params = model_config.get_request_params(
                requested_reasoning=reasoning,
                requested_temperature=effective_temperature,
            )
            
            selected_temperature = config_params.get("temperature")
            
            # Merge extra_body from config into kwargs
            if "extra_body" in config_params:
                existing_extra = kwargs.get("extra_body", {})
                existing_extra.update(config_params["extra_body"])
                kwargs["extra_body"] = existing_extra
            
            # Format model name for provider (Bifrost)
            model_name = self._format_model_name(selected_model)
            
            # Prepare request parameters
            request_params = {
                "model": model_name,
                "messages": messages,
            }
            if selected_temperature is not None:
                request_params["temperature"] = selected_temperature
            
            if max_tokens:
                request_params["max_tokens"] = max_tokens
            
            # Add tools for function calling
            if tools:
                request_params["tools"] = tools
                if tool_choice:
                    request_params["tool_choice"] = tool_choice
            
            # Add Bifrost fallbacks if enabled. None = caller didn't override,
            # use the instance default; [] = caller explicitly disabled fallback.
            effective_fallback_models = (
                fallback_models_override if fallback_models_override is not None else self._active_fallback_models()
            )
            if (
                self._uses_bifrost()
                and effective_fallback_models
                and kwargs.get("response_format") is None
            ):
                request_params['extra_body'] = {'fallbacks': effective_fallback_models}
            
            # Merge any additional kwargs without losing Bifrost fallbacks.
            additional_extra_body = kwargs.pop("extra_body", None)
            request_params.update(kwargs)
            self._merge_extra_body(request_params, additional_extra_body)
            
            reasoning_effort = request_params.pop("reasoning_effort", None)
            effective_reasoning_effort = self._validate_runtime_reasoning_effort(
                model=selected_model,
                model_config=model_config,
                reasoning_effort=reasoning_effort,
            )
            self._apply_chat_reasoning_effort(
                request_params,
                effective_reasoning_effort,
            )

            # Choose client (override or default) - uses cache to avoid resource leaks
            client = self._get_or_create_client(api_key_override)
            if not client:
                raise ValueError("OpenAI API key or BIFROST_VK not provided")
            # Trace the LLM request using GenAI semantic conventions
            # Extract short model name for span (e.g., "gpt-4" from "openai/gpt-4-turbo")
            short_model = model_name.split("/")[-1].split("-")[0] if "/" in model_name else model_name.split("-")[0]
            with self.tracer.start_span(
                f"llm.chat_completion.{short_model}",
                attributes={
                    "gen_ai.system": "openai",
                    "gen_ai.request.model": model_name,
                    "gen_ai.request.temperature": selected_temperature,
                    "gen_ai.request.max_tokens": max_tokens or 0,
                    "bifrost.used": self._uses_bifrost(),
                    "AppFactory.llm.provider": "openai",
                    "AppFactory.llm.gateway": "bifrost" if self._uses_bifrost() else "direct",
                    "AppFactory.llm.request_type": "chat_completion",
                    "AppFactory.llm.model_family": model_name.split("-")[0] if "-" in model_name else model_name
                },
                kind=_SpanKind.CLIENT,
            ) as span:
                # Add request preview as a Jaeger event (no truncation; last 10 messages for sanity)
                try:
                    msgs_preview = []
                    for m in messages[-10:]:  # last 10 msgs
                        role = m.get("role", "")
                        content = m.get("content", "")
                        # Include full content as requested
                        msgs_preview.append({"role": role, "content": content})

                    self.tracer.add_event(span, "llm.request", {
                        "model": model_name,
                        "temperature": selected_temperature,
                        "messages": str(msgs_preview)
                    })
                except Exception:
                    pass

                try:
                    response = await client.chat.completions.create(**request_params)
                    param_downgrade = None
                except BadRequestError as exc:
                    named = self._bad_request_named_sampling_params(exc)
                    if not named:
                        raise
                    dropped = self._strip_named_sampling_params(
                        request_params, named,
                        reasoning_mandatory=model_config.reasoning.mandatory,
                    )
                    if not dropped:
                        raise
                    logger.warning(
                        "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                        model_name, dropped, exc,
                    )
                    response = await client.chat.completions.create(**request_params)
                    param_downgrade = {"dropped": dropped, "reason": str(exc)}

                served_model = getattr(response, "model", None)
                if served_model is None and isinstance(response, dict):
                    served_model = response.get("model")
                self._warn_if_model_substituted(model_name, served_model)

                # Handle both Pydantic objects and raw dicts (some providers return dicts)
                reasoning_content = None
                if isinstance(response, dict):
                    choices = response.get("choices", [])
                    first_choice = choices[0] if choices else {}
                    message = first_choice.get("message", {}) if isinstance(first_choice, dict) else getattr(first_choice, "message", {})
                    if isinstance(message, dict):
                        content = message.get("content", "")
                        tool_calls = message.get("tool_calls")
                        # Extract reasoning content (OpenRouter returns it in message.reasoning or message.reasoning_content)
                        reasoning_content = message.get("reasoning") or message.get("reasoning_content")
                    else:
                        content = getattr(message, "content", "")
                        tool_calls = getattr(message, "tool_calls", None)
                        reasoning_content = getattr(message, "reasoning", None) or getattr(message, "reasoning_content", None)
                    finish_reason = first_choice.get("finish_reason", "") if isinstance(first_choice, dict) else getattr(first_choice, "finish_reason", "")
                    usage = response.get("usage", {})
                    resp_model = response.get("model", "")
                    response_id = response.get("id") or None
                else:
                    message = response.choices[0].message
                    content = getattr(message, "content", "")
                    tool_calls = getattr(message, "tool_calls", None)
                    reasoning_content = getattr(message, "reasoning", None) or getattr(message, "reasoning_content", None)
                    finish_reason = response.choices[0].finish_reason
                    usage = getattr(response, "usage", None)
                    resp_model = getattr(response, "model", "")
                    response_id = getattr(response, "id", None) or None
                cache = cache_outcome(response)
                _log_cache_outcome(resp_model, cache)
                
                # Add response preview as a Jaeger event (no truncation)
                try:
                    content_preview = content or ""
                    self.tracer.add_event(span, "llm.response", {
                        "model": resp_model,
                        "finish_reason": finish_reason,
                        "content": content_preview,
                    })
                except Exception:
                    pass
                try:
                    if usage and span:
                        if isinstance(usage, dict):
                            span.set_attribute("gen_ai.usage.input_tokens", usage.get("prompt_tokens"))
                            span.set_attribute("gen_ai.usage.output_tokens", usage.get("completion_tokens"))
                            span.set_attribute("gen_ai.usage.total_tokens", usage.get("total_tokens"))
                        else:
                            span.set_attribute("gen_ai.usage.input_tokens", getattr(usage, "prompt_tokens", None))
                            span.set_attribute("gen_ai.usage.output_tokens", getattr(usage, "completion_tokens", None))
                            span.set_attribute("gen_ai.usage.total_tokens", getattr(usage, "total_tokens", None))
                    if span:
                        span.set_attribute("gen_ai.response.model", resp_model)
                        span.set_attribute("gen_ai.response.finish_reason", finish_reason)
                        self.tracer.set_success(span)
                except Exception:
                    pass
            
            await self._record_run_spend(
                response_id=response_id,
                usage=usage,
                requested_model=model_name,
                served_model=served_model or resp_model or None,
            )
            # Return content, tool calls, and reasoning
            return {
                "content": content,
                "tool_calls": tool_calls,
                "finish_reason": finish_reason,
                "usage": usage,
                "reasoning": reasoning_content,  # Reasoning/thinking content from models that support it
                "param_downgrade": param_downgrade,  # Set if temperature/reasoning_effort got stripped and retried
                "response_id": response_id,
                "cache": cache,
                "requested_route": model_name,
                "response_model": served_model,
                "cost_usd": await self._confirmed_route_cost(usage),
                **self._confirmed_route_metadata(),
            }

            
        except AgentModelParamsValidationError:
            raise
        except Exception as e:
            # record error if there was an active span
            try:
                self.tracer.set_error(span, e)  # type: ignore[name-defined]
            except Exception:
                pass
            if (
                isinstance(e, BadRequestError)
                and "response_format" in request_params
                and self._bad_request_rejects_response_format(e)
            ):
                raise StructuredOutputRejectedError(e) from e
            raise RuntimeError(f"LLM call failed: {str(e)}") from e
    
    @route_each_model_call
    @_borrow_cached_clients
    async def chat_completion_with_json(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: TemperatureInput = UNSET,
        api_key_override: Optional[str] = None,
        return_reasoning: bool = False,
        **kwargs
    ) -> Dict:
        """
        Get JSON response from LLM.
        
        Uses structured output mode if available.
        
        Args:
            return_reasoning: If True, returns {"result": parsed_json, "reasoning": str|None}
        """
        try:
            # Determine model and temperature
            selected_model = model or self.default_model
            selected_temperature = temperature
            
            _model_config, selected_temperature = await self._resolve_temperature_policy(
                selected_model,
                selected_temperature,
            )
            
            # Format model name for provider (Bifrost)
            model_name = self._format_model_name(selected_model)

            # Prepare request parameters
            request_params = {
                "model": model_name,
                "messages": messages,
            }
            if selected_temperature is not None:
                request_params["temperature"] = selected_temperature
            # Only request OpenAI-style JSON mode when the model supports it.
            # Many OpenRouter-routed providers (e.g. Tencent Hy3) reject the
            # response_format param and return a generic "Provider returned error".
            # The system prompt is expected to mandate JSON; json.loads below still parses it.
            if self._supports_json_mode(selected_model):
                request_params["response_format"] = {"type": "json_object"}
            else:
                logger.debug(
                    f"chat_completion_with_json: skipping response_format for {selected_model} "
                    f"(model not flagged JSON_MODE-capable)"
                )

            # NOTE: Do NOT add extra_body with response_format - causes API format errors
            # Bifrost fallbacks are disabled for JSON mode to avoid conflicts
            # TODO: Find a way to support both simultaneously

            # Merge any additional kwargs
            request_params.update(kwargs)

            client = self._get_or_create_client(api_key_override)
            if not client:
                logger.error(f"chat_completion_with_json: No client - api_key_override={'[SET]' if api_key_override else '[NONE]'}, use_bifrost={self.use_bifrost}, bifrost_vk={'[SET]' if self.bifrost_vk else '[MISSING]'}")
                raise ValueError("OpenAI API key or BIFROST_VK not provided")

            try:
                response = await client.chat.completions.create(**request_params)
                param_downgrade = None
            except BadRequestError as exc:
                named = self._bad_request_named_sampling_params(exc)
                if not named:
                    raise
                dropped = self._strip_named_sampling_params(
                    request_params, named,
                    reasoning_mandatory=_model_config.reasoning.mandatory,
                )
                if not dropped:
                    raise
                logger.warning(
                    "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                    model_name, dropped, exc,
                )
                response = await client.chat.completions.create(**request_params)
                param_downgrade = {"dropped": dropped, "reason": str(exc)}

            served_model = getattr(response, "model", None)
            if served_model is None and isinstance(response, dict):
                served_model = response.get("model")
            self._warn_if_model_substituted(model_name, served_model)

            # Handle both Pydantic objects and raw dicts
            reasoning_content = None
            if isinstance(response, dict):
                choices = response.get("choices", [])
                first_choice = choices[0] if choices else {}
                message = first_choice.get("message", {}) if isinstance(first_choice, dict) else getattr(first_choice, "message", {})
                if isinstance(message, dict):
                    content = message.get("content", "")
                    reasoning_content = message.get("reasoning") or message.get("reasoning_content")
                else:
                    content = getattr(message, "content", "")
                    reasoning_content = getattr(message, "reasoning", None) or getattr(message, "reasoning_content", None)
                usage = response.get("usage")
                response_id = response.get("id")
            else:
                message = response.choices[0].message
                content = getattr(message, "content", "")
                reasoning_content = getattr(message, "reasoning", None) or getattr(message, "reasoning_content", None)
                usage = getattr(response, "usage", None)
                response_id = getattr(response, "id", None)

            await self._record_run_spend(
                response_id=response_id,
                usage=usage,
                requested_model=model_name,
                served_model=served_model,
            )
            parsed = parse_llm_json_object(content)

            if return_reasoning:
                return {"result": parsed, "reasoning": reasoning_content, "param_downgrade": param_downgrade}
            return parsed
            
        except Exception as e:
            raise RuntimeError(f"LLM JSON call failed: {str(e)}") from e

    @route_each_model_call
    @_borrow_cached_clients
    async def stream_completion_with_callback(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: TemperatureInput = UNSET,
        api_key_override: Optional[str] = None,
        fallback_models_override: Optional[List[str]] = None,
        event_callback: Optional[Callable] = None,
        **kwargs
    ) -> Dict:
        """
        Stream chat completion with callback for reasoning events.
        Returns dict with 'content', 'reasoning', and optionally 'tool_calls'.
        """
        import time

        request_params: Dict[str, Any] = {}
        try:
            selected_model = model or self.default_model
            selected_temperature = temperature
            
            model_cfg, selected_temperature = await self._resolve_temperature_policy(
                selected_model,
                selected_temperature,
            )
            
            model_name = self._format_model_name(selected_model)
            
            request_params = {
                "model": model_name,
                "messages": messages,
                "stream": True,
                "stream_options": {"include_usage": True}
            }
            if selected_temperature is not None:
                request_params["temperature"] = selected_temperature

            effective_fallback_models = (
                fallback_models_override if fallback_models_override is not None else self._active_fallback_models()
            )
            if (
                self._uses_bifrost()
                and effective_fallback_models
                and kwargs.get("response_format") is None
            ):
                request_params['extra_body'] = {'fallbacks': effective_fallback_models}

            reasoning_effort = kwargs.pop("reasoning_effort", None)
            additional_extra_body = kwargs.pop("extra_body", None)
            request_params.update(kwargs)
            self._merge_extra_body(request_params, additional_extra_body)
            effective_reasoning_effort = self._validate_runtime_reasoning_effort(
                model=selected_model,
                model_config=model_cfg,
                reasoning_effort=reasoning_effort,
            )
            self._apply_chat_reasoning_effort(
                request_params,
                effective_reasoning_effort,
            )
            
            client = self._get_or_create_client(api_key_override)
            if not client:
                raise ValueError("OpenAI API key or BIFROST_VK not provided")

            try:
                stream = await client.chat.completions.create(**request_params)
                param_downgrade = None
            except BadRequestError as exc:
                named = self._bad_request_named_sampling_params(exc)
                if not named:
                    raise
                dropped = self._strip_named_sampling_params(
                    request_params, named,
                    reasoning_mandatory=model_cfg.reasoning.mandatory,
                )
                if not dropped:
                    raise
                logger.warning(
                    "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                    model_name, dropped, exc,
                )
                stream = await client.chat.completions.create(**request_params)
                param_downgrade = {"dropped": dropped, "reason": str(exc)}
                if event_callback:
                    try:
                        await event_callback({"type": "param_downgrade", "dropped": dropped})
                    except Exception:
                        pass

            thinking_start = None
            thinking_content = ""
            text_content = ""
            tool_calls_data = []
            usage_data = None
            spend_recorded = False
            substitution_checked = False
            served_model = None
            final_finish_reason = None
            response_id = None
            
            async for chunk in stream:
                if not substitution_checked:
                    served_model = getattr(chunk, "model", None)
                    if served_model:
                        substitution_checked = True
                    self._warn_if_model_substituted(model_name, served_model)
                if response_id is None and getattr(chunk, "id", None):
                    response_id = chunk.id

                # Capture usage from final chunk (OpenAI/OpenRouter include it there)
                if hasattr(chunk, 'usage') and chunk.usage:
                    usage_data = _normalized_usage(chunk.usage)
                    if not spend_recorded:
                        await self._record_run_spend(
                            response_id=response_id,
                            usage=usage_data,
                            requested_model=model_name,
                            served_model=served_model,
                        )
                        spend_recorded = True

                if not chunk.choices:
                    continue
                
                delta = chunk.choices[0].delta
                
                # Handle reasoning
                reasoning = getattr(delta, 'reasoning', None) or getattr(delta, 'reasoning_content', None)
                if reasoning is None and hasattr(delta, '__dict__'):
                    reasoning = delta.__dict__.get('reasoning') or delta.__dict__.get('reasoning_content')
                
                if reasoning and event_callback:
                    if thinking_start is None:
                        thinking_start = time.time()
                    thinking_content += reasoning
                    try:
                        await event_callback({"type": "thinking.delta", "content": reasoning})
                    except Exception:
                        pass
                
                # Handle text content
                content = getattr(delta, 'content', None)
                if content:
                    if thinking_content and thinking_start and event_callback:
                        thinking_time = time.time() - thinking_start
                        # Diagnostic: track which emission site fired and the
                        # content length so we can detect duplicate emissions
                        # in backend.log when investigating "double thought
                        # block" reports. Two sites in this function emit
                        # thinking.done — this one (text-content-arrived) and
                        # the finish_reason one below — and they should be
                        # mutually exclusive per call. Mismatch in the log
                        # means thinking_content/start weren't cleared.
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion#text-arrived "
                            "model=%s elapsed=%.3fs chars=%d",
                            model_name, thinking_time, len(thinking_content),
                        )
                        try:
                            await event_callback({
                                "type": "thinking.done",
                                "content": thinking_content,
                                "thinking_time": thinking_time,
                                "usage": usage_data
                            })
                        except Exception:
                            pass
                        thinking_content = ""
                        thinking_start = None
                    text_content += content
                    # Emit per-chunk text.delta so the UI can render the
                    # streaming content live. Without this, the entire
                    # output-streaming portion of the call is invisible to
                    # users (see the 18s "Ready" gap diagnosed against
                    # project 0a711fa7-c0ab-4e56-b458-e1efb007fb2e).
                    if event_callback:
                        try:
                            await event_callback({"type": "text.delta", "content": content})
                        except Exception:
                            pass

                # Handle tool calls
                if hasattr(delta, 'tool_calls') and delta.tool_calls:
                    for tc in delta.tool_calls:
                        idx = tc.index if hasattr(tc, 'index') else 0
                        while len(tool_calls_data) <= idx:
                            tool_calls_data.append({"id": "", "type": "function", "function": {"name": "", "arguments": ""}})
                        if hasattr(tc, 'id') and tc.id:
                            tool_calls_data[idx]["id"] = tc.id
                        if hasattr(tc, 'function') and tc.function:
                            if hasattr(tc.function, 'name') and tc.function.name:
                                tool_calls_data[idx]["function"]["name"] += tc.function.name
                            if hasattr(tc.function, 'arguments') and tc.function.arguments:
                                tool_calls_data[idx]["function"]["arguments"] += tc.function.arguments
                
                # Check finish
                if chunk.choices[0].finish_reason:
                    final_finish_reason = chunk.choices[0].finish_reason
                    if thinking_content and thinking_start and event_callback:
                        thinking_time = time.time() - thinking_start
                        # See companion log at site=stream_completion#text-arrived.
                        # If both sites fire for the same call, thinking_content
                        # wasn't cleared after the first emit — that's a bug.
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion#finish_reason "
                            "model=%s elapsed=%.3fs chars=%d finish=%s",
                            model_name, thinking_time, len(thinking_content),
                            chunk.choices[0].finish_reason,
                        )
                        try:
                            await event_callback({
                                "type": "thinking.done",
                                "content": thinking_content,
                                "thinking_time": thinking_time,
                                "usage": usage_data
                            })
                        except Exception:
                            pass

            # Tell the UI the streaming output finished — pairs with the
            # text.delta events emitted per chunk above.
            if event_callback and text_content:
                try:
                    await event_callback({
                        "type": "text.done",
                        "content": text_content,
                        "usage": usage_data,
                    })
                except Exception:
                    pass

            result = {"content": text_content}
            result["requested_route"] = model_name
            result["response_model"] = served_model
            result["cost_usd"] = await self._confirmed_route_cost(usage_data)
            result.update(self._confirmed_route_metadata())
            if final_finish_reason is not None:
                result["finish_reason"] = final_finish_reason
            if thinking_content:
                result["reasoning"] = thinking_content
            if tool_calls_data:
                result["tool_calls"] = tool_calls_data
            if usage_data:
                result["usage"] = usage_data
            if param_downgrade:
                result["param_downgrade"] = param_downgrade
            if response_id:
                result["response_id"] = response_id
            if not spend_recorded:
                await self._record_run_spend(
                    response_id=response_id,
                    usage=usage_data,
                    requested_model=model_name,
                    served_model=served_model,
                )
            return result
            
        except AgentModelParamsValidationError:
            raise
        except Exception as e:
            if (
                isinstance(e, BadRequestError)
                and "response_format" in request_params
                and self._bad_request_rejects_response_format(e)
            ):
                raise StructuredOutputRejectedError(e) from e
            raise RuntimeError(f"LLM streaming call failed: {str(e)}") from e
    
    @route_each_model_call
    @_borrow_cached_clients
    async def stream_completion_with_json(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: TemperatureInput = UNSET,
        api_key_override: Optional[str] = None,
        event_callback: Optional[Callable] = None,
        **kwargs
    ) -> Dict:
        """
        Stream chat completion with JSON response, emitting reasoning events during streaming.

        Args:
            event_callback: Async callback(event_dict) called for each thinking event

        Returns:
            Parsed JSON response
        """
        import time
        
        try:
            selected_model = model or self.default_model
            selected_temperature = temperature
            
            _model_config, selected_temperature = await self._resolve_temperature_policy(
                selected_model,
                selected_temperature,
            )
            
            model_name = self._format_model_name(selected_model)
            
            request_params = {
                "model": model_name,
                "messages": messages,
                "stream": True,
                "stream_options": {"include_usage": True},
            }
            if selected_temperature is not None:
                request_params["temperature"] = selected_temperature
            if self._supports_json_mode(selected_model):
                request_params["response_format"] = {"type": "json_object"}
            else:
                logger.debug(
                    f"stream_completion_with_json: skipping response_format for {selected_model} "
                    f"(model not flagged JSON_MODE-capable)"
                )

            # NOTE: Do NOT add extra_body with response_format - causes API format errors.
            # Bifrost fallbacks are disabled for JSON mode to avoid conflicts, same as
            # chat_completion_with_json — no tenant/force override to plumb here since
            # fallback is never sent regardless.
            # TODO: Find a way to support both simultaneously

            request_params.update(kwargs)

            client = self._get_or_create_client(api_key_override)
            if not client:
                raise ValueError("OpenAI API key or BIFROST_VK not provided")

            try:
                stream = await client.chat.completions.create(**request_params)
            except BadRequestError as exc:
                named = self._bad_request_named_sampling_params(exc)
                if not named:
                    raise
                dropped = self._strip_named_sampling_params(
                    request_params, named,
                    reasoning_mandatory=_model_config.reasoning.mandatory,
                )
                if not dropped:
                    raise
                logger.warning(
                    "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                    model_name, dropped, exc,
                )
                stream = await client.chat.completions.create(**request_params)
                if event_callback:
                    try:
                        await event_callback({"type": "param_downgrade", "dropped": dropped})
                    except Exception:
                        pass

            thinking_start = None
            thinking_content = ""
            text_content = ""
            usage_data = None
            spend_recorded = False
            response_id = None
            substitution_checked = False
            served_model = None

            async for chunk in stream:
                if not substitution_checked:
                    served_model = getattr(chunk, "model", None)
                    if served_model:
                        substitution_checked = True
                    self._warn_if_model_substituted(model_name, served_model)
                if response_id is None and getattr(chunk, "id", None):
                    response_id = chunk.id
                # Capture usage from final chunk
                if hasattr(chunk, 'usage') and chunk.usage:
                    usage_data = _normalized_usage(chunk.usage)
                    if not spend_recorded:
                        await self._record_run_spend(
                            response_id=response_id,
                            usage=usage_data,
                            requested_model=model_name,
                            served_model=served_model,
                        )
                        spend_recorded = True

                if not chunk.choices:
                    continue
                
                delta = chunk.choices[0].delta
                
                # Handle reasoning (OpenRouter returns in delta.reasoning)
                reasoning = getattr(delta, 'reasoning', None) or getattr(delta, 'reasoning_content', None)
                if reasoning is None and hasattr(delta, '__dict__'):
                    reasoning = delta.__dict__.get('reasoning') or delta.__dict__.get('reasoning_content')
                
                if reasoning and event_callback:
                    if thinking_start is None:
                        thinking_start = time.time()
                    thinking_content += reasoning
                    try:
                        await event_callback({"type": "thinking.delta", "content": reasoning})
                    except Exception:
                        pass
                
                # Handle text content
                content = getattr(delta, 'content', None)
                if content:
                    # Emit thinking.done when transitioning from thinking to content
                    if thinking_content and thinking_start and event_callback:
                        thinking_time = time.time() - thinking_start
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion_with_json#text-arrived "
                            "model=%s elapsed=%.3fs chars=%d",
                            model_name, thinking_time, len(thinking_content),
                        )
                        try:
                            await event_callback({
                                "type": "thinking.done",
                                "content": thinking_content,
                                "thinking_time": thinking_time,
                                "usage": usage_data
                            })
                        except Exception:
                            pass
                        thinking_content = ""
                        thinking_start = None

                    text_content += content
                    # Emit per-chunk text.delta. JSON-mode streams previously
                    # went silent for the whole content phase; that's the 18s
                    # gap reproduced on project 0a711fa7-c0ab-4e56-b458-e1efb007fb2e
                    # (thinking.done at 16:41:49.692, message_appended at
                    # 16:42:07.564, [STREAM.end] elapsed=26.91s). Streaming
                    # the raw JSON chunks lets the UI show what the model is
                    # actually producing instead of a generic "doing
                    # something" placeholder.
                    if event_callback:
                        try:
                            await event_callback({"type": "text.delta", "content": content})
                        except Exception:
                            pass

                # Check finish
                if chunk.choices[0].finish_reason:
                    # Emit any remaining thinking
                    if thinking_content and thinking_start and event_callback:
                        thinking_time = time.time() - thinking_start
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion_with_json#finish_reason "
                            "model=%s elapsed=%.3fs chars=%d finish=%s",
                            model_name, thinking_time, len(thinking_content),
                            chunk.choices[0].finish_reason,
                        )
                        try:
                            await event_callback({
                                "type": "thinking.done",
                                "content": thinking_content,
                                "thinking_time": thinking_time,
                                "usage": usage_data
                            })
                        except Exception:
                            pass

            # Notify the UI that the streaming output is finalised. This is
            # the signal LiveActivity uses to drop the live "writing" box.
            if event_callback and text_content:
                try:
                    await event_callback({
                        "type": "text.done",
                        "content": text_content,
                        "usage": usage_data,
                    })
                except Exception:
                    pass

            if not spend_recorded:
                await self._record_run_spend(
                    response_id=response_id,
                    usage=usage_data,
                    requested_model=model_name,
                    served_model=served_model,
                )
            # Parse JSON from accumulated text
            return parse_llm_json_object(text_content)
            
        except Exception as e:
            raise RuntimeError(f"LLM streaming JSON call failed: {str(e)}") from e

    @route_each_model_call
    @_borrow_cached_clients
    async def stream_completion(
        self,
        messages: List[Dict[str, str]],
        model: Optional[str] = None,
        temperature: TemperatureInput = UNSET,
        api_key_override: Optional[str] = None,
        fallback_models_override: Optional[List[str]] = None,
        **kwargs
    ):
        """
        Stream chat completion with reasoning support.
        
        Yields:
            Dict events with type 'text.delta', 'thinking.delta', 'thinking.done', or 'text.done'
        """
        import time
        
        try:
            # Determine model and temperature
            selected_model = model or self.default_model
            selected_temperature = temperature
            
            _model_config, selected_temperature = await self._resolve_temperature_policy(
                selected_model,
                selected_temperature,
            )
            
            # Format model name for provider (Bifrost)
            model_name = self._format_model_name(selected_model)
            
            # Prepare request parameters
            request_params = {
                "model": model_name,
                "messages": messages,
                "stream": True,
                "stream_options": {"include_usage": True}
            }
            if selected_temperature is not None:
                request_params["temperature"] = selected_temperature
            
            # Add Bifrost fallbacks if enabled. None = caller didn't override,
            # use the instance default; [] = caller explicitly disabled fallback.
            effective_fallback_models = (
                fallback_models_override if fallback_models_override is not None else self._active_fallback_models()
            )
            if self._uses_bifrost() and effective_fallback_models:
                request_params['extra_body'] = {'fallbacks': effective_fallback_models}
            
            # Merge any additional kwargs
            request_params.update(kwargs)
            
            client = self._get_or_create_client(api_key_override)
            if not client:
                raise ValueError("OpenAI API key or BIFROST_VK not provided")
            try:
                stream = await client.chat.completions.create(**request_params)
            except BadRequestError as exc:
                named = self._bad_request_named_sampling_params(exc)
                if not named:
                    raise
                dropped = self._strip_named_sampling_params(
                    request_params, named,
                    reasoning_mandatory=_model_config.reasoning.mandatory,
                )
                if not dropped:
                    raise
                logger.warning(
                    "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                    model_name, dropped, exc,
                )
                stream = await client.chat.completions.create(**request_params)
                yield {"type": "param_downgrade", "dropped": dropped}

            thinking_start = None

            thinking_content = ""
            text_content = ""
            usage_data = None
            spend_recorded = False
            response_id = None
            # Once thinking.done has been emitted for this stream, we must not
            # emit it again — even if the upstream sends another chunk that
            # carries finish_reason. Verified on project 21ee263f-...: two
            # finish_reason chunks arrived 3ms apart, both triggering
            # thinking.done with the same content (chars=3630, elapsed=0.239s
            # vs 0.242s). Before this guard, the duplicate was emitted to the
            # UI as two collapsed-thought bubbles for the same agent.
            thinking_done_emitted = False

            stream_started_at = time.time()
            chunk_count = 0
            last_chunk_at = stream_started_at
            substitution_checked = False
            served_model = None

            async for chunk in stream:
                chunk_count += 1
                if not substitution_checked:
                    served_model = getattr(chunk, "model", None)
                    if served_model:
                        substitution_checked = True
                    self._warn_if_model_substituted(model_name, served_model)
                if response_id is None and getattr(chunk, "id", None):
                    response_id = chunk.id
                if hasattr(chunk, "usage") and chunk.usage:
                    usage_data = {
                        "prompt_tokens": getattr(chunk.usage, "prompt_tokens", 0),
                        "completion_tokens": getattr(chunk.usage, "completion_tokens", 0),
                        "total_tokens": getattr(chunk.usage, "total_tokens", 0),
                    }
                    if not spend_recorded:
                        await self._record_run_spend(
                            response_id=response_id,
                            usage=usage_data,
                            requested_model=model_name,
                            served_model=served_model,
                        )
                        spend_recorded = True
                # ----- D: per-chunk diagnostic logging -----
                # Off by default. Enable with LOG_LLM_CHUNKS=true to capture the
                # upstream chunk timing — proves whether a "47s of silence"
                # report is genuine upstream buffering or a pipeline bug.
                if _LOG_LLM_CHUNKS:
                    now = time.time()
                    gap_ms = (now - last_chunk_at) * 1000
                    last_chunk_at = now
                    if chunk.choices:
                        _d = chunk.choices[0].delta
                        _reason = getattr(_d, 'reasoning', None) or getattr(_d, 'reasoning_content', None)
                        if _reason is None and hasattr(_d, '__dict__'):
                            _reason = _d.__dict__.get('reasoning') or _d.__dict__.get('reasoning_content')
                        _content = getattr(_d, 'content', None)
                        _finish = chunk.choices[0].finish_reason
                        logger.info(
                            "[LLM_CHUNK] model=%s idx=%d gap=%.1fms reasoning=%d content=%d finish=%s",
                            model_name, chunk_count, gap_ms,
                            len(_reason) if _reason else 0,
                            len(_content) if _content else 0,
                            _finish,
                        )
                    else:
                        logger.info(
                            "[LLM_CHUNK] model=%s idx=%d gap=%.1fms no_choices=1 has_usage=%s",
                            model_name, chunk_count, gap_ms,
                            getattr(chunk, 'usage', None) is not None,
                        )

                if not chunk.choices:
                    continue

                delta = chunk.choices[0].delta

                # Handle reasoning/thinking content (OpenRouter returns in delta.reasoning)
                reasoning = getattr(delta, 'reasoning', None) or getattr(delta, 'reasoning_content', None)
                if reasoning is None and hasattr(delta, '__dict__'):
                    reasoning = delta.__dict__.get('reasoning') or delta.__dict__.get('reasoning_content')

                if reasoning:
                    if thinking_start is None:
                        thinking_start = time.time()
                    thinking_content += reasoning
                    yield {"type": "thinking.delta", "content": reasoning}

                # Handle regular text content
                content = getattr(delta, 'content', None)
                if content:
                    # If we were thinking and now getting content, emit thinking.done
                    if thinking_content and thinking_start and not thinking_done_emitted:
                        thinking_time = time.time() - thinking_start
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion#text-arrived "
                            "model=%s elapsed=%.3fs chars=%d",
                            model_name, thinking_time, len(thinking_content),
                        )
                        yield {"type": "thinking.done", "content": thinking_content, "thinking_time": thinking_time}
                        thinking_done_emitted = True
                        thinking_content = ""
                        thinking_start = None

                    text_content += content
                    yield {"type": "text.delta", "content": content}

                # Check finish reason
                finish_reason = chunk.choices[0].finish_reason
                if finish_reason:
                    # Emit any remaining thinking content (only once per stream).
                    if thinking_content and thinking_start and not thinking_done_emitted:
                        thinking_time = time.time() - thinking_start
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_completion#finish_reason "
                            "model=%s elapsed=%.3fs chars=%d finish=%s",
                            model_name, thinking_time, len(thinking_content),
                            finish_reason,
                        )
                        yield {"type": "thinking.done", "content": thinking_content, "thinking_time": thinking_time}
                        thinking_done_emitted = True
                        thinking_content = ""
                        thinking_start = None
                    yield {"type": "text.done", "content": text_content, "finish_reason": finish_reason}

            if not spend_recorded:
                await self._record_run_spend(
                    response_id=response_id,
                    usage=usage_data,
                    requested_model=model_name,
                    served_model=served_model,
                )

        except Exception as e:
            raise RuntimeError(f"LLM streaming failed: {str(e)}") from e

    # ------------------------------------------------------------------
    # Chat Completions helpers (used for multi-turn tool call rounds)
    # ------------------------------------------------------------------

    @staticmethod
    def _sanitize_fn_name(name: str) -> str:
        """Clamp/sanitize Chat Completions function names to [a-zA-Z0-9_-] and max 64 chars."""
        from tools.mcp_tool_ids import OPENAI_FUNCTION_NAME_MAX_LEN, clamp_openai_function_name

        sanitized = re.sub(r"[^a-zA-Z0-9_-]", "_", str(name or ""))
        return clamp_openai_function_name(sanitized, max_len=OPENAI_FUNCTION_NAME_MAX_LEN)

    def _warn_if_model_substituted(
        self, requested_model: str, served_model: Optional[str]
    ) -> bool:
        """Bifrost can silently serve a different model than the one
        requested (its own fallback chain kicking in on an error) — the
        response/chunk always says which model actually answered. Without
        this, a substitution like gpt-5-mini → gpt-4o leaves zero trace
        anywhere in our own logs. Shared by both the Responses path (round 1)
        and the Chat Completions path (round 2+, tool-result rounds) so a
        fallback landing on either round is equally visible.
        """
        actual_route = self._confirmed_route_metadata().get("actual_route")
        if actual_route and actual_route != requested_model:
            logger.warning(
                "[MODEL_SUBSTITUTION] requested=%s actual=%s — Bifrost reported a different route",
                requested_model, actual_route,
            )
            return True
        if not is_model_substituted(
            requested_model, served_model, bifrost_provider=self.bifrost_provider
        ):
            return False
        logger.warning(
            "[MODEL_SUBSTITUTION] requested=%s served=%s "
            "— provider served a different model than "
            "requested (likely a Bifrost fallback)",
            requested_model,
            served_model,
        )
        return True

    @staticmethod
    def _convert_input_to_chat_messages(
        input_items: List[Dict[str, Any]],
        name_fwd: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]:
        """Convert Responses API input items to Chat Completions messages format.

        Groups consecutive function_call items into a single assistant message
        with tool_calls, and maps function_call_output to role=tool messages.

        name_fwd: optional mapping {original_name → sanitized_name} used to
        sanitize function names so they conform to Chat Completions rules.
        """
        messages: List[Dict[str, Any]] = []
        pending_tool_calls: List[Dict[str, Any]] = []

        def flush_tool_calls() -> None:
            if pending_tool_calls:
                # Omit "content" entirely (not null) — some routers reject content:null
                messages.append({"role": "assistant", "tool_calls": list(pending_tool_calls)})
                pending_tool_calls.clear()

        for item in input_items:
            if not isinstance(item, dict):
                continue
            item_type = item.get("type")

            if item_type == "message":
                flush_tool_calls()
                role = item.get("role", "user")
                content = item.get("content", "")
                if isinstance(content, list):
                    # Preserve vision parts for Chat Completions; flatten text-only otherwise.
                    parts: List[Dict[str, Any]] = []
                    has_image = False
                    for block in content:
                        if not isinstance(block, dict):
                            continue
                        btype = block.get("type")
                        if btype in ("text", "input_text"):
                            parts.append({"type": "text", "text": block.get("text", "")})
                        elif btype in ("input_image", "image_url"):
                            url = block.get("image_url")
                            if isinstance(url, dict):
                                url = url.get("url")
                            if isinstance(url, str) and url:
                                has_image = True
                                parts.append(
                                    {"type": "image_url", "image_url": {"url": url}}
                                )
                    content = parts if has_image else "\n".join(
                        p.get("text", "") for p in parts if p.get("type") == "text"
                    )
                messages.append({"role": role, "content": content})

            elif item_type == "function_call":
                original_name = item.get("name", "")
                fn_name = (name_fwd or {}).get(original_name, original_name)
                pending_tool_calls.append({
                    "id": item.get("call_id") or item.get("id", ""),
                    "type": "function",
                    "function": {
                        "name": fn_name,
                        "arguments": item.get("arguments", ""),
                    },
                })

            elif item_type == "function_call_output":
                flush_tool_calls()
                messages.append({
                    "role": "tool",
                    "tool_call_id": item.get("call_id", ""),
                    "content": item.get("output", ""),
                })

        flush_tool_calls()
        return messages

    @staticmethod
    def _normalize_tools_for_chat(tools: Optional[List[Dict]]) -> Optional[List[Dict]]:
        """Convert tools to Chat Completions format (nested under 'function' key)."""
        if not tools:
            return None
        result = []
        for t in tools:
            if not isinstance(t, dict):
                continue
            if t.get("type") == "function":
                # Already Chat Completions format if has nested "function" key
                if "function" in t:
                    result.append(t)
                    continue
                # Responses API format: {type, name, parameters, description}
                fn_name = t.get("name", "")
                fn_params = t.get("parameters", {})
                fn_desc = t.get("description")
                if fn_name:
                    entry: Dict[str, Any] = {
                        "type": "function",
                        "function": {"name": fn_name, "parameters": fn_params},
                    }
                    if fn_desc:
                        entry["function"]["description"] = fn_desc
                    result.append(entry)
        return result or None

    async def _stream_via_chat_completions(
        self,
        input_items: List[Dict[str, Any]],
        model_name: str,
        cc_tools: Optional[List[Dict]],
        api_key_override: Optional[str] = None,
        fallback_models_override: Optional[List[str]] = None,
        temperature: Optional[float] = None,
        reasoning_effort: Optional[str] = None,
        reasoning_mandatory: bool = False,
    ):
        """Use Chat Completions streaming API and emit the same event format as stream_responses.

        This is used for round 2+ when there are function_call_output items in the
        input, because the Responses API stateless multi-turn with parallel tool calls
        is not reliably supported by OpenRouter.

        Tool names are sanitized to [a-zA-Z0-9_-] (Chat Completions requirement).
        MCP tools use dot-notation (e.g. 'time.get_current_time') which is invalid —
        dots are replaced with underscores.  A reverse map restores original names
        before yielding tool_call.start events so streaming_agent_runner can route them.
        """
        # Build name maps: original → sanitized, sanitized → original
        name_fwd: Dict[str, str] = {}
        name_rev: Dict[str, str] = {}
        cc_tools_sanitized: Optional[List[Dict]] = None
        if cc_tools:
            cc_tools_sanitized = []
            for tool in cc_tools:
                tool_copy = dict(tool)
                if "function" in tool_copy:
                    fn = dict(tool_copy["function"])
                    original = fn.get("name", "")
                    sanitized = self._sanitize_fn_name(original)
                    if original != sanitized:
                        name_fwd[original] = sanitized
                        name_rev[sanitized] = original
                        fn["name"] = sanitized
                        tool_copy["function"] = fn
                cc_tools_sanitized.append(tool_copy)

        messages = self._convert_input_to_chat_messages(input_items, name_fwd)
        client = self._get_or_create_client(api_key_override)
        if not client:
            raise ValueError("OpenAI API key or BIFROST_VK not provided")

        request_params: Dict[str, Any] = {
            "model": model_name,
            "messages": messages,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if cc_tools_sanitized:
            request_params["tools"] = cc_tools_sanitized
        effective_fallback_models = (
            fallback_models_override if fallback_models_override is not None else self._active_fallback_models()
        )
        if self._uses_bifrost() and effective_fallback_models:
            request_params["extra_body"] = {"fallbacks": effective_fallback_models}
        self._apply_chat_reasoning_effort(request_params, reasoning_effort)
        if temperature is not None:
            request_params["temperature"] = temperature


        msg_summary = [
            f"{m.get('role')}({'tool_calls:' + str(len(m.get('tool_calls', []))) if 'tool_calls' in m else 'tool_call_id:' + str(m.get('tool_call_id','')) if m.get('role') == 'tool' else 'len:' + str(len(str(m.get('content', ''))))})"
            for m in messages
        ]
        logger.info(
            "[CHAT_CC] Starting chat completions stream model=%s messages=%d tools=%d sanitized=%s structure=%s",
            model_name, len(messages), len(cc_tools_sanitized) if cc_tools_sanitized else 0,
            list(name_fwd.keys()), msg_summary,
        )

        try:
            stream = await client.chat.completions.create(**request_params)
        except BadRequestError as exc:
            # A context-window 400 names no sampling param, so it would fall
            # through to the re-raise below as an untyped BadRequestError and the
            # overflow hook would never see it. Convert first.
            overflow = context_overflow_from_bad_request(exc, model=model_name)
            if overflow is not None:
                raise overflow
            named = self._bad_request_named_sampling_params(exc)
            if not named:
                raise
            dropped = self._strip_named_sampling_params(
                request_params, named,
                reasoning_mandatory=reasoning_mandatory,
            )
            if not dropped:
                raise
            logger.warning(
                "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                model_name, dropped, exc,
            )
            stream = await client.chat.completions.create(**request_params)
            yield {"type": "param_downgrade", "dropped": dropped}

        text_content = ""

        # index -> accumulated tool call data
        tool_calls_acc: Dict[int, Dict[str, str]] = {}
        emitted_start: set = set()
        usage_data: Optional[Dict[str, Any]] = None
        cache: Optional[Dict[str, Any]] = None
        spend_recorded = False
        reasoning = ReasoningTally()
        final_finish_reason: Optional[str] = None
        work_flushed = False
        response_id: Optional[str] = None

        def _work_events() -> List[Dict[str, Any]]:
            """tool_call.done / text.done for the model's completed output."""
            evs: List[Dict[str, Any]] = []
            if final_finish_reason == "tool_calls":
                for idx, tc in sorted(tool_calls_acc.items()):
                    evs.append({
                        "type": "tool_call.done",
                        "call_id": tc["call_id"],
                        "name": name_rev.get(tc["name"], tc["name"]),
                        "arguments": tc["arguments"],
                    })
            elif final_finish_reason == "stop":
                if text_content:
                    evs.append({"type": "text.done", "content": text_content})
            else:
                # No clean finish ("length", disconnect, …): flush what accumulated
                if tool_calls_acc:
                    for idx, tc in sorted(tool_calls_acc.items()):
                        if idx not in emitted_start or tc["arguments"]:
                            evs.append({
                                "type": "tool_call.done",
                                "call_id": tc["call_id"],
                                "name": name_rev.get(tc["name"], tc["name"]),
                                "arguments": tc["arguments"],
                            })
                elif text_content:
                    evs.append({"type": "text.done", "content": text_content})
            return evs

        # Manual iteration so only the transport read is guarded: once
        # finish_reason arrives the model's work is complete and flushed
        # inline, so a failure while draining the trailing usage chunk must
        # not discard it — usage is best-effort metadata, tool calls and
        # text are the payload. Pre-finish failures propagate as before.
        chunk_iter = stream.__aiter__()
        substitution_checked = False
        served_model = None
        while True:
            try:
                chunk = await chunk_iter.__anext__()
            except StopAsyncIteration:
                break
            except Exception as exc:
                if not work_flushed:
                    raise
                logger.warning(
                    "[CHAT_CC] Stream failed after finish_reason=%s; usage lost: %s",
                    final_finish_reason, exc,
                )
                break

            if not substitution_checked:
                served_model = getattr(chunk, "model", None)
                if served_model:
                    substitution_checked = True
                self._warn_if_model_substituted(model_name, served_model)

            # On OpenRouter-served calls this is the generation id (gen-…), the handle
            # for asking OpenRouter which host served the call. Yielded at once so a
            # stream that dies before response.done still leaves it in the capture.
            if response_id is None and getattr(chunk, "id", None):
                response_id = chunk.id
                yield {"type": "response.started", "response_id": response_id}

            # Usage and the gateway's cache verdict ride the FINAL chunk —
            # read them before the empty-choices skip or they are lost.
            chunk_cache = cache_outcome(chunk)
            if chunk_cache is not None:
                cache = chunk_cache
            if getattr(chunk, "usage", None):
                usage_data = _normalized_usage(chunk.usage)
                reasoning.add_usage(chunk.usage)
                if not spend_recorded:
                    await self._record_run_spend(
                        response_id=response_id,
                        usage=usage_data,
                        requested_model=model_name,
                        served_model=served_model,
                    )
                    spend_recorded = True
            if not chunk.choices:
                continue

            choice = chunk.choices[0]
            delta = choice.delta
            reasoning.add_delta(delta)

            if delta.content:
                text_content += delta.content
                yield {"type": "text.delta", "content": delta.content}

            if delta.tool_calls:
                for tc_delta in delta.tool_calls:
                    idx = tc_delta.index
                    if idx not in tool_calls_acc:
                        tool_calls_acc[idx] = {"call_id": "", "name": "", "arguments": ""}

                    tc = tool_calls_acc[idx]
                    if tc_delta.id:
                        tc["call_id"] = tc_delta.id
                    if tc_delta.function:
                        if tc_delta.function.name:
                            tc["name"] = tc_delta.function.name
                        if tc_delta.function.arguments:
                            tc["arguments"] += tc_delta.function.arguments

                    # Emit start event once we have both call_id and name.
                    # Restore original name (undo sanitization) so the agent can route the call.
                    if idx not in emitted_start and tc["call_id"] and tc["name"]:
                        emitted_start.add(idx)
                        original_name = name_rev.get(tc["name"], tc["name"])
                        yield {
                            "type": "tool_call.start",
                            "call_id": tc["call_id"],
                            "item_id": tc["call_id"],
                            "name": original_name,
                        }

                    if tc_delta.function and tc_delta.function.arguments:
                        yield {
                            "type": "tool_call.delta",
                            "call_id": tc["call_id"],
                            "arguments_delta": tc_delta.function.arguments,
                        }

            # Flush AFTER this chunk's deltas: providers may attach content
            # and finish_reason to the same chunk.
            if choice.finish_reason and not work_flushed:
                final_finish_reason = choice.finish_reason
                for ev in _work_events():
                    yield ev
                work_flushed = True

        if not work_flushed:
            for ev in _work_events():
                yield ev
        # response.done is the accounting envelope — emitted last so it can
        # carry the trailing usage chunk (include_usage) when it arrives.
        _log_cache_outcome(model_name, cache)
        if not spend_recorded:
            await self._record_run_spend(
                response_id=response_id,
                usage=usage_data,
                requested_model=model_name,
                served_model=served_model,
            )
        yield {
            "type": "response.done",
            "response": None,
            "response_id": response_id,
            "usage": usage_data,
            "cache": cache,
            "stop_reason": final_finish_reason,
            "reasoning_signals": reasoning.as_dict(),
            "requested_route": model_name,
            "response_model": served_model,
            "cost_usd": await self._confirmed_route_cost(usage_data),
            **self._confirmed_route_metadata(),
        }

    # ------------------------------------------------------------------

    @route_each_model_call
    @_borrow_cached_clients
    async def stream_responses(
        self,
        input_items: List[Dict[str, Any]],
        model: Optional[str] = None,
        tools: Optional[List[Dict]] = None,
        reasoning_effort: Optional[str] = "medium",
        reasoning_summary: Optional[str] = "auto",
        api_key_override: Optional[str] = None,
        fallback_models_override: Optional[List[str]] = None,
        **kwargs
    ):
        """
        Stream responses using the Responses API with thinking + tool call support.

        For round 2+ calls (input contains function_call_output items) automatically
        switches to Chat Completions API which has universal provider support for
        multi-turn tool calls, including parallel tool calls via OpenRouter.
        """
        # Round 2+ detection: input contains tool results → use Chat Completions API.
        # Responses API stateless multi-turn (especially with parallel tool calls) is
        # not reliably supported by OpenRouter.  Chat Completions API is universal.
        temperature: TemperatureInput = kwargs.pop("temperature", None)

        has_tool_results = any(
            isinstance(item, dict) and item.get("type") == "function_call_output"
            for item in input_items
        )
        if has_tool_results:
            try:
                selected_model = model or self.default_model
                model_name = self._format_model_name(selected_model)
                cc_tools = self._normalize_tools_for_chat(tools)
                from llm.model_config import ModelCapability
                model_cfg, effective_temperature = await self._resolve_temperature_policy(
                    selected_model, temperature
                )
                effective_reasoning_effort = self._validate_runtime_reasoning_effort(
                    model=selected_model,
                    model_config=model_cfg,
                    reasoning_effort=reasoning_effort,
                )
                logger.info(
                    "[CHAT_CC] Switching to Chat Completions API for multi-turn tool round "
                    "model=%s items=%d temperature=%s reasoning_effort=%s",
                    model_name,
                    len(input_items),
                    effective_temperature,
                    effective_reasoning_effort,
                )
                async for event in self._stream_via_chat_completions(
                    input_items,
                    model_name,
                    cc_tools,
                    api_key_override,
                    fallback_models_override=fallback_models_override,
                    temperature=effective_temperature,
                    reasoning_effort=effective_reasoning_effort,
                    reasoning_mandatory=model_cfg.reasoning.mandatory,
                ):
                    yield event
            except (AgentModelParamsValidationError, ContextOverflowError):
                # Errors the runner has a specific recovery for must travel
                # up as exceptions, not down as error events (overflow hook).
                raise
            except Exception as e:
                logger.error("[CHAT_CC] Stream error: %s", e)
                yield {"type": "error", "error": str(e), "error_type": type(e).__name__}
            return


        try:
            selected_model = model or self.default_model
            model_name = self._format_model_name(selected_model)

            normalized_tools: Optional[List[Dict[str, Any]]] = None
            # MCP tools use dot-notation names (e.g. 'urbanprojects.getprojectbyid')
            # which violate the function-name rule [a-zA-Z0-9_-]+ enforced by the
            # Responses API (same requirement as Chat Completions). Sanitize for the
            # wire and restore the original on tool-call events so streaming_agent_runner
            # can still route by the real id. Mirrors _stream_via_chat_completions.
            name_rev: Dict[str, str] = {}
            if tools:
                normalized_tools = []
                for t in tools:
                    if not isinstance(t, dict):
                        continue
                    t_type = t.get("type")
                    if t_type == "function" and isinstance(t.get("function"), dict):
                        fn = t.get("function") or {}
                        name = fn.get("name")
                        params = fn.get("parameters")
                        if not name or not isinstance(name, str) or not isinstance(params, dict):
                            continue
                        sanitized = self._sanitize_fn_name(name)
                        if sanitized != name:
                            name_rev[sanitized] = name
                        normalized_tools.append(
                            {
                                "type": "function",
                                "name": sanitized,
                                "parameters": params,
                                "description": fn.get("description"),
                            }
                        )
                    elif t_type == "function":
                        name = t.get("name")
                        params = t.get("parameters")
                        if not name or not isinstance(name, str) or not isinstance(params, dict):
                            continue
                        sanitized = self._sanitize_fn_name(name)
                        if sanitized != name:
                            name_rev[sanitized] = name
                        normalized_tools.append({"type": "function", "name": sanitized, "parameters": params, "description": t.get("description")})
                    else:
                        normalized_tools.append(t)
            
            from llm.model_config import ModelCapability
            model_cfg, effective_temperature = await self._resolve_temperature_policy(
                selected_model, temperature
            )
            supports_reasoning = model_cfg.supports(ModelCapability.REASONING)
            effective_reasoning_effort = self._validate_runtime_reasoning_effort(
                model=selected_model,
                model_config=model_cfg,
                reasoning_effort=reasoning_effort,
            )

            request_params: Dict[str, Any] = {
                "model": model_name,
                "input": input_items,
                "stream": True,
            }
            if supports_reasoning:
                reasoning_params = {}
                if effective_reasoning_effort:
                    reasoning_params["effort"] = effective_reasoning_effort
                    if reasoning_summary:
                        reasoning_params["summary"] = reasoning_summary
                if reasoning_params:
                    request_params["reasoning"] = reasoning_params
            else:
                logger.debug(
                    "[RESPONSES] model=%s does not support reasoning — skipping reasoning param",
                    model_name,
                )
            
            if normalized_tools:
                request_params["tools"] = normalized_tools

            if effective_temperature is not None:
                request_params["temperature"] = effective_temperature

            effective_fallback_models = (
                fallback_models_override if fallback_models_override is not None else self._active_fallback_models()
            )
            if self._uses_bifrost() and effective_fallback_models:
                request_params['extra_body'] = {'fallbacks': effective_fallback_models}
            
            request_params.update(kwargs)
            
            client = self._get_or_create_client(api_key_override)
            if not client:
                raise ValueError("OpenAI API key or BIFROST_VK not provided")
            
            thinking_start = None
            thinking_content = ""
            tool_calls_by_item_id: Dict[str, Dict[str, str]] = {}
            item_id_to_call_id: Dict[str, str] = {}
            text_content = ""
            
            tool_count_raw = len(tools) if tools else 0
            tool_count_norm = len(normalized_tools) if normalized_tools else 0
            tool_names = [t.get("name", "?") for t in (normalized_tools or [])]
            logger.info(f"[RESPONSES] Starting stream for model={model_name} input_count={len(input_items)} tools_raw={tool_count_raw} tools_normalized={tool_count_norm} tool_names={tool_names}")
            try:
                stream = await client.responses.create(**request_params)
            except BadRequestError as exc:
                # A context-window 400 names no sampling param, so it would fall
                # through to the re-raise below as an untyped BadRequestError and
                # the overflow hook would never see it. Convert first.
                overflow = context_overflow_from_bad_request(exc, model=model_name)
                if overflow is not None:
                    raise overflow
                named = self._bad_request_named_sampling_params(exc)
                if not named:
                    raise

                # Reasoning named on a mandatory-reasoning model can't be
                # fixed by stripping it (that just guarantees a second 400)
                # — the catalog's own default_effort may be stale or the
                # request may have arrived here without going through the
                # agent-level resolver at all (e.g. a Bifrost fallback body
                # reused for a different, mandatory, model). Repair the
                # reasoning param with the catalog default and retry once
                # instead of stripping it.
                if "reasoning" in named and model_cfg.reasoning.mandatory:
                    default_effort = model_cfg.reasoning.default_effort or "medium"
                    request_params["reasoning"] = {"effort": default_effort}
                    remaining = named - {"reasoning"}
                    dropped: Dict[str, Any] = {}
                    if remaining:
                        dropped = self._strip_named_sampling_params(
                            request_params, remaining,
                            reasoning_mandatory=model_cfg.reasoning.mandatory,
                        )
                    logger.warning(
                        "[MODEL_PARAMS] model=%s reasoning named in 400, "
                        "retrying with catalog default_effort=%s dropped=%s — %s",
                        model_name, default_effort, dropped, exc,
                    )
                    stream = await client.responses.create(**request_params)
                    yield {
                        "type": "param_downgrade",
                        "dropped": dropped,
                        "reasoning_effort_repaired": default_effort,
                    }
                else:
                    dropped = self._strip_named_sampling_params(
                        request_params, named,
                        reasoning_mandatory=model_cfg.reasoning.mandatory,
                    )
                    if not dropped:
                        raise
                    logger.warning(
                        "[MODEL_PARAMS] model=%s dropped=%s retrying without them — %s",
                        model_name, dropped, exc,
                    )
                    stream = await client.responses.create(**request_params)
                    yield {"type": "param_downgrade", "dropped": dropped}
            current_response_id: Optional[str] = None
            
            async for event in stream:
                event_type = getattr(event, 'type', None)
                maybe_response = getattr(event, 'response', None)
                if maybe_response is not None and current_response_id is None:
                    rid = getattr(maybe_response, 'id', None)
                    if rid is None and isinstance(maybe_response, dict):
                        rid = maybe_response.get('id')
                    if rid and isinstance(rid, str):
                        current_response_id = rid
                        yield {"type": "response.started", "response_id": current_response_id}
                
                if event_type == 'response.reasoning_summary_text.delta':
                    if thinking_start is None:
                        thinking_start = time.time()
                    delta = getattr(event, 'delta', '')
                    thinking_content += delta
                    yield {"type": "thinking.delta", "content": delta}
                
                elif event_type == 'response.reasoning_summary_text.done':
                    thinking_time = time.time() - thinking_start if thinking_start else 0
                    logger.info(
                        "[THINKING.DONE.EMIT] site=stream_responses#reasoning_summary_text.done "
                        "model=%s elapsed=%.3fs chars=%d",
                        model_name, thinking_time, len(thinking_content),
                    )
                    yield {"type": "thinking.done", "content": thinking_content, "thinking_time": thinking_time}
                    thinking_content = ""
                    thinking_start = None
                
                elif event_type == 'response.output_item.added':
                    item = getattr(event, 'item', {})
                    if getattr(item, 'type', None) == 'function_call':
                        item_id = getattr(item, 'id', '')
                        call_id = getattr(item, 'call_id', '')
                        name = getattr(item, 'name', '')
                        if not item_id and isinstance(item, dict):
                            item_id = item.get('id', '')
                        if not call_id and isinstance(item, dict):
                            call_id = item.get('call_id', '')
                        if not name and isinstance(item, dict):
                            name = item.get('name', '')
                        # Undo wire-sanitization so downstream routing uses the real id.
                        name = name_rev.get(name, name)
                        if not item_id:
                            item_id = call_id
                        if not call_id:
                            call_id = item_id
                        tool_calls_by_item_id[item_id] = {"call_id": call_id, "name": name, "arguments": ""}
                        item_id_to_call_id[item_id] = call_id
                        yield {"type": "tool_call.start", "call_id": call_id, "item_id": item_id, "name": name}
                
                elif event_type == 'response.function_call_arguments.delta':
                    item_id = getattr(event, 'item_id', '')
                    delta = getattr(event, 'delta', '')
                    call_id = item_id_to_call_id.get(item_id, item_id)
                    if item_id in tool_calls_by_item_id:
                        tool_calls_by_item_id[item_id]["arguments"] += delta
                    yield {"type": "tool_call.delta", "call_id": call_id, "arguments_delta": delta}
                
                elif event_type == 'response.function_call_arguments.done':
                    item_id = getattr(event, 'item_id', '')
                    args = getattr(event, 'arguments', '')
                    call_id = item_id_to_call_id.get(item_id, item_id)
                    tc = tool_calls_by_item_id.get(item_id, {})
                    name = tc.get("name", "")
                    yield {"type": "tool_call.done", "call_id": call_id, "name": name, "arguments": args}
                
                elif event_type == 'response.output_text.delta':
                    delta = getattr(event, 'delta', '')
                    text_content += delta
                    yield {"type": "text.delta", "content": delta}
                
                elif event_type == 'response.output_text.done':
                    yield {"type": "text.done", "content": text_content}
                
                elif event_type in ('response.completed', 'response.incomplete', 'response.failed'):
                    # Extract usage data from response
                    response = getattr(event, 'response', None)
                    usage_data = None
                    if response:
                        usage = getattr(response, 'usage', None)
                        if usage is None and isinstance(response, dict):
                            usage = response.get('usage')
                        if usage:
                            usage_data = _normalized_usage(usage, responses_api=True)

                    rid = getattr(response, 'id', None)
                    if rid is None and isinstance(response, dict):
                        rid = response.get('id')
                    if rid and isinstance(rid, str):
                        current_response_id = rid

                    served_model = getattr(response, 'model', None)
                    if served_model is None and isinstance(response, dict):
                        served_model = response.get('model')
                    self._warn_if_model_substituted(model_name, served_model)

                    # Record before any terminal yield: a consumer may close on
                    # thinking.done and never reach response.done.
                    await self._record_run_spend(
                        response_id=current_response_id,
                        usage=usage_data,
                        requested_model=model_name,
                        served_model=served_model,
                    )

                    # Emit thinking.done for any pending thinking content not yet emitted
                    # (some API providers don't send reasoning_summary_text.done explicitly)
                    if thinking_content:
                        thinking_time = time.time() - thinking_start if thinking_start else 0
                        logger.info(
                            "[THINKING.DONE.EMIT] site=stream_responses#response.completed-fallback "
                            "model=%s elapsed=%.3fs chars=%d",
                            model_name, thinking_time, len(thinking_content),
                        )
                        yield {"type": "thinking.done", "content": thinking_content, "thinking_time": thinking_time, "usage": usage_data}
                        thinking_content = ""
                        thinking_start = None

                    # Mirror the Chat Completions path's finish_reason. The three
                    # terminal Responses events are DISTINCT: response.completed,
                    # response.incomplete (truncation — max_output_tokens arrives
                    # as its OWN event, never as a status on completed), and
                    # response.failed. Deriving stop_reason here is what lets a
                    # truncated turn reach the caller as "length" instead of a
                    # silent partial marked done. Defensive reads: unknown yields
                    # None — never worse than before.
                    stop_reason: Optional[str] = None
                    status = getattr(response, 'status', None)
                    if status is None and isinstance(response, dict):
                        status = response.get('status')
                    if event_type == 'response.failed' or status == 'failed':
                        stop_reason = 'error'
                    elif event_type == 'response.incomplete' or status == 'incomplete':
                        details = getattr(response, 'incomplete_details', None)
                        if details is None and isinstance(response, dict):
                            details = response.get('incomplete_details')
                        reason = getattr(details, 'reason', None)
                        if reason is None and isinstance(details, dict):
                            reason = details.get('reason')
                        # 'max_output_tokens' is the Responses-API spelling of "length".
                        stop_reason = 'length' if reason == 'max_output_tokens' else (reason or 'incomplete')
                    elif tool_calls_by_item_id:
                        stop_reason = 'tool_calls'
                    elif status == 'completed':
                        stop_reason = 'stop'
                    cache = cache_outcome(event)
                    _log_cache_outcome(model_name, cache)
                    yield {
                        "type": "response.done", "response": response,
                        "response_id": current_response_id, "usage": usage_data,
                        "stop_reason": stop_reason, "cache": cache,
                        "requested_route": model_name,
                        "response_model": served_model,
                        "cost_usd": await self._confirmed_route_cost(usage_data),
                        **self._confirmed_route_metadata(),
                    }
                
                elif event_type == 'error':
                    error = getattr(event, 'error', {})
                    yield {"type": "error", "error": str(error)}
                    
        except (AgentModelParamsValidationError, ContextOverflowError):
            # Errors the runner has a specific recovery for must travel
            # up as exceptions, not down as error events (overflow hook).
            raise
        except Exception as e:
            logger.error(f"[RESPONSES] Stream error: {e}")
            yield {"type": "error", "error": str(e), "error_type": type(e).__name__}
