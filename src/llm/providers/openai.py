from llm.providers.protocol import ProviderAdapter


class OpenAIAdapter(ProviderAdapter):
    provider_type = "openai"

    def native_model_id(self, model_id: str, profile) -> str:
        prefix = "openai/"
        if profile.base_url is None and model_id.startswith(prefix):
            return model_id.removeprefix(prefix)
        return model_id
