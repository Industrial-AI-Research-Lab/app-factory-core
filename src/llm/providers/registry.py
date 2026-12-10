from llm.providers.bifrost import BifrostAdapter
from llm.providers.litellm import LiteLLMAdapter
from llm.providers.openai import OpenAIAdapter
from llm.providers.openrouter import OpenRouterAdapter

_ADAPTERS = {
    "bifrost": BifrostAdapter(),
    "openai": OpenAIAdapter(),
    "openrouter": OpenRouterAdapter(),
    "litellm": LiteLLMAdapter(),
}


def get_provider_adapter(provider_type: str):
    try:
        return _ADAPTERS[provider_type]
    except KeyError as exc:
        raise ValueError(f"Unsupported LLM provider type: {provider_type}") from exc
