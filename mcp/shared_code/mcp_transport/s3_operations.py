"""S3 write operations in a supervised SDK process, under one publication budget."""

import base64
import json
import logging
import time

from .isolated_diagnostics import log_cleanup
from .isolated_process import run_isolated

logger = logging.getLogger(__name__)


CLEANUP_TIMEOUT = 5


class S3WriteClient:
    def __init__(self, timeout=15, **client_options):
        self.timeout = timeout
        self.options = client_options
        self.deadline = None

    def _call(self, operation, arguments, deadline=None):
        if deadline is None:
            if self.deadline is None:
                self.deadline = time.monotonic() + self.timeout
            deadline = self.deadline
        data = dict(arguments)
        if "Body" in data:
            data["Body"] = base64.b64encode(data["Body"]).decode("ascii")
        try:
            raw = run_isolated(
                "s3_operations_worker.py",
                {"operation": operation, "arguments": data, "options": self.options},
                deadline,
                1000,
            )
            result = json.loads(raw)
            log_cleanup(result)
            if result.get("ok") is not True:
                raise RuntimeError("S3OperationFailed")
        except Exception as exc:
            logger.warning(
                "[S3_WRITE] stage=%s error_type=%s -- operation failed",
                operation,
                type(exc).__name__,
            )
            raise

    def put_object(self, **kwargs):
        self._call("put_object", kwargs)

    def delete_object(self, **kwargs):
        # Compensation runs after a timed-out write, so it cannot share the write budget.
        self._call("delete_object", kwargs, time.monotonic() + min(self.timeout, CLEANUP_TIMEOUT))

    def close(self):
        # Each child closes its own SDK client before returning.
        pass
