"""Worker-stderr classification and cleanup logging shared by the isolated transfer workers.

Stderr is untrusted: only allow-listed exception classes and error codes leave this module.
"""

import logging

logger = logging.getLogger(__name__)

_CLEANUP_ERRORS = frozenset({
    "OSError", "RuntimeError", "ValueError", "TimeoutError", "ConnectionError",
    "BrokenPipeError", "PermissionError", "ClientError", "EndpointConnectionError",
    "NoCredentialsError", "PartialCredentialsError", "ConnectTimeoutError", "ReadTimeoutError",
})
_KNOWN_DIAGNOSTICS = {name.encode("ascii"): name for name in _CLEANUP_ERRORS}
_KNOWN_CODES = frozenset({
    b"AccessDenied", b"InvalidAccessKeyId", b"SignatureDoesNotMatch", b"NoSuchBucket", b"NoSuchKey", b"403", b"404",
})


def diagnostic_kind(stderr: bytes) -> str:
    """`Class` or `Class:Code` from worker stderr, only if both are allow-listed; otherwise "unknown".

    Stderr is untrusted and may hold secrets, so nothing else is passed on.
    """
    name, _, code = stderr.strip().partition(b":")
    kind = _KNOWN_DIAGNOSTICS.get(name)
    if kind is None:
        return "unknown"
    return f"{kind}:{code.decode('ascii')}" if code in _KNOWN_CODES else kind


class WorkerFailed(RuntimeError):
    """A child failed; its stderr may contain private dependency data and is never returned."""


def _cleanup_kind(value):
    if value is None:
        return None
    return value if isinstance(value, str) and value in _CLEANUP_ERRORS else "unknown"


def log_cleanup(response):
    """Relay a worker's cleanup failures using only validated exception classes."""
    kind = _cleanup_kind(response.get("cleanup_error_type"))
    if kind is not None:
        logger.warning("[NETWORK_WORKER] stage=cleanup error_type=%s -- client close failed", kind)
    kind = _cleanup_kind(response.get("body_cleanup_error_type"))
    if kind is not None:
        logger.warning("[NETWORK_WORKER] stage=body_close error_type=%s -- response body close failed", kind)
