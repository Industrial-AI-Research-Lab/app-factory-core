from typing import Any, Dict, Optional


def normalize_run_config(run_config: Optional[Any]) -> Dict[str, Any]:
    """Normalize run configuration objects to plain dictionaries."""
    if not run_config:
        return {}
    from llm.selected_model_routes import selected_route_document

    if isinstance(run_config, dict):
        return selected_route_document(run_config)
    if hasattr(run_config, "model_dump"):
        return selected_route_document(run_config.model_dump(by_alias=False))
    return selected_route_document(dict(run_config))
