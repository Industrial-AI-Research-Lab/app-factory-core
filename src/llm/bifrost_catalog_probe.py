import logging

logger = logging.getLogger(__name__)


def _provider_from_model(model):
    model_id = (
        model.native_model_id
        if hasattr(model, "native_model_id")
        else model.get("native_model_id")
    )
    return (
        model_id.split("/", 1)[0]
        if isinstance(model_id, str) and "/" in model_id
        else None
    )


def _probe_status(exc):
    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    return status


def _provider_probe_is_unsupported(exc):
    return _probe_status(exc) in {400, 404, 405, 422}


async def provider_was_removed(profile, error, current_providers, probe):
    if _probe_status(error) not in {400, 404}:
        return False
    for provider in sorted(current_providers):
        try:
            models = await probe(profile, provider)
        except Exception as exc:
            logger.warning(
                "[LLM_CATALOG] provider=%s action=verify_filter status=error error_type=%s",
                provider,
                type(exc).__name__,
            )
            continue
        if (
            models
            and not getattr(models, "failed_providers", ())
            and all(_provider_from_model(model) == provider for model in models)
        ):
            return True
    return False
