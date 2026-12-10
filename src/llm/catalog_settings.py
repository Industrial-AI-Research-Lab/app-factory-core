import os


def openrouter_catalog_enabled() -> bool:
    return os.getenv("OPENROUTER_CATALOG_ENABLED", "true").strip().lower() not in {"0", "false", "no", "off"}
