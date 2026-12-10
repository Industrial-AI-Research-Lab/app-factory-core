"""Upload limits and filename checks for user attachments and tenant artifacts."""

from __future__ import annotations

import logging
import os
import re
from io import BytesIO
from zipfile import is_zipfile
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)


DEFAULT_MAX_FILES = 10
DEFAULT_MAX_BYTES = 25 * 1024 * 1024
# Slack for multipart framing + text fields (content, metadata, project create fields).
MULTIPART_TEXT_OVERHEAD_BYTES = 1 * 1024 * 1024
GENERIC_UPLOAD_MIME = "application/octet-stream"
_MIME_TYPE_RE = re.compile(r"[a-z0-9][a-z0-9!#$&^_.+-]{0,126}/[a-z0-9][a-z0-9!#$&^_.+-]{0,126}")


class FileUploadError(Exception):
    """Rejected upload. ``status_code`` is 400 for the caller to map to HTTP."""

    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.status_code = status_code


def _reject(message: str) -> None:
    logger.warning("[ATTACH] validation reject — %s", message)
    raise FileUploadError(message)


@dataclass(frozen=True)
class FileUploadLimits:
    max_files: int
    max_bytes: int


def _positive_int(raw: str | None, default: int) -> int:
    if raw is None or not str(raw).strip():
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def load_limits(overrides: dict | None = None) -> FileUploadLimits:
    """Env defaults, optional tenant_settings keys of the same names."""

    src = overrides or {}
    max_files = src.get("file_upload_max_files")
    max_bytes = src.get("file_upload_max_bytes")
    if max_files is None:
        max_files = _positive_int(os.getenv("FILE_UPLOAD_MAX_FILES"), DEFAULT_MAX_FILES)
    if max_bytes is None:
        max_bytes = _positive_int(os.getenv("FILE_UPLOAD_MAX_BYTES"), DEFAULT_MAX_BYTES)
    return FileUploadLimits(int(max_files), int(max_bytes))


def multipart_body_budget_bytes(limits: FileUploadLimits | None = None) -> int:
    """Hard ceiling for one multipart upload: N files × per-file cap + text overhead."""
    rules = limits or load_limits()
    return rules.max_files * rules.max_bytes + MULTIPART_TEXT_OVERHEAD_BYTES


def sanitize_filename(name: str) -> str:
    raw = (name or "").strip()
    if not raw:
        _reject("empty filename")
    if len(raw) > 255:
        _reject("filename too long")
    if "\x00" in raw or any(ord(c) < 32 for c in raw):
        _reject("unsafe filename")
    normalized = raw.replace("\\", "/")
    if "/" in normalized or normalized in (".", ".."):
        _reject("unsafe filename")
    return raw


def normalize_content_type(content_type: str) -> str:
    """The sender's MIME without parameters. Any file type is accepted, but the value
    goes back out in download headers, so anything not shaped like ``type/subtype``
    is stored as generic binary."""
    ctype = (content_type or "").split(";")[0].strip().lower()
    return ctype if _MIME_TYPE_RE.fullmatch(ctype) else GENERIC_UPLOAD_MIME


def _validate_docx_template(data: bytes) -> None:
    # Full ZIP/XML parsing belongs to the resource-limited MCP worker.
    # The API only recognizes the container and preserves its binary bytes.
    if not is_zipfile(BytesIO(data)):
        _reject("invalid DOCX template package")


def validate_batch(
    files: list[dict],
    limits: FileUploadLimits | None = None,
) -> list[dict]:
    """Return copies with sanitized filename and content_type. Does not copy bytes."""

    rules = limits or load_limits()
    if not files:
        _reject("no files")
    if len(files) > rules.max_files:
        _reject(f"too many files (max {rules.max_files})")
    out: list[dict] = []
    for item in files:
        data = item.get("data") or b""
        if not isinstance(data, (bytes, bytearray)):
            _reject("invalid file body")
        size = len(data)
        if size <= 0:
            _reject("empty file")
        if size > rules.max_bytes:
            _reject(f"file too large (max {rules.max_bytes} bytes)")
        filename = sanitize_filename(str(item.get("filename") or ""))
        content_type = normalize_content_type(str(item.get("content_type") or ""))
        if filename.lower().endswith(".docx.j2"):
            _validate_docx_template(data)
            content_type = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        elif Path(filename).suffix.lower() == ".j2":
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                _reject("template must be UTF-8 text")
            if "\x00" in text:
                _reject("template contains NUL")
            content_type = "application/xml" if filename.lower().endswith(".xml.j2") else "text/plain"
        out.append({**item, "filename": filename, "content_type": content_type, "size_bytes": size})
    return out
