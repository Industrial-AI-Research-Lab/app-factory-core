"""Supervise a bounded SDK worker through one monotonic transfer deadline.

The deadline includes admission, interpreter/SDK startup, credentials, DNS,
HEAD, GET, streaming, and IPC. Killing the process group also stops external
SDK credential providers; a timed-out transfer leaves no background reader.
"""

import logging
from threading import BoundedSemaphore

from .isolated_process import run_isolated
from .s3_worker import CLEANUP_WARNING, SUCCESS, TIMED_OUT, TOO_LARGE

logger = logging.getLogger(__name__)
_TRANSFER_SLOTS = BoundedSemaphore(1)


class S3TransferFailed(Exception):
    """SDK failure with no raw service or credential details."""


class S3TransferTooLarge(S3TransferFailed):
    """Declared or streamed payload exceeds the size limit."""


def _transfer(bucket: str, key: str, deadline: float, limit: int, slots) -> bytes:
    output = run_isolated(
        "s3_worker.py", {"bucket": bucket, "key": key, "limit": limit}, deadline, limit + 1, slots=slots
    )
    status, payload = output[:1], output[1:]
    if status == TOO_LARGE:
        raise S3TransferTooLarge
    if status == TIMED_OUT:
        raise TimeoutError
    if status not in (SUCCESS, CLEANUP_WARNING):
        raise S3TransferFailed()
    if status == CLEANUP_WARNING:
        logger.warning("[S3_TRANSFER] reason=cleanup -- SDK resource close failed")
    return payload


def download_s3(bucket: str, key: str, deadline: float, limit: int, *, slots=None) -> bytes:
    try:
        return _transfer(bucket, key, deadline, limit, _TRANSFER_SLOTS if slots is None else slots)
    except TimeoutError:
        logger.warning("[S3_TRANSFER] reason=deadline -- SDK transfer stopped")
        raise
    except S3TransferFailed as exc:
        logger.warning("[S3_TRANSFER] error_type=%s -- transfer rejected", type(exc).__name__)
        raise
