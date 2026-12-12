from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

from repo2mcp_wrap.settings import get_settings
from repo2mcp_wrap.signed_io import download_to_file

logger = logging.getLogger(__name__)

MODEL_DEST = Path("/app/models/model.bin")


def _part_path(dest: Path) -> Path:
    return dest.with_name(dest.name + ".part")


async def model_bootstrap() -> None:
    settings = get_settings()
    if not settings.model_url:
        logger.info("[MODEL_BOOTSTRAP] skipped")
        return
    if MODEL_DEST.is_file():
        existing_bytes = MODEL_DEST.stat().st_size
        if existing_bytes > 0:
            logger.info(
                "[MODEL_BOOTSTRAP] skipped reason=already_present bytes=%d path=%s",
                existing_bytes,
                MODEL_DEST,
            )
            return
    part = _part_path(MODEL_DEST)
    try:
        MODEL_DEST.parent.mkdir(parents=True, exist_ok=True)
        downloaded = await download_to_file(
            settings.model_url,
            part,
            max_bytes=settings.max_model_bytes,
        )
        if downloaded.size_bytes == 0:
            try:
                part.unlink(missing_ok=True)
            except OSError:
                pass
            logger.error("[MODEL_BOOTSTRAP] reason=empty_model")
            sys.exit(1)
        os.replace(part, MODEL_DEST)
    except Exception as exc:
        try:
            part.unlink(missing_ok=True)
        except OSError:
            pass
        logger.error(
            "[MODEL_BOOTSTRAP] reason=download_failed detail=%s",
            exc,
        )
        sys.exit(1)
    logger.info(
        "[MODEL_BOOTSTRAP] ok bytes=%d sha256=%s path=%s",
        downloaded.size_bytes,
        downloaded.sha256,
        MODEL_DEST,
    )
