"""Bounded reading and writing of a worker's pipes: one wall-clock deadline for the whole exchange.

Used by `isolated_process.run_isolated`; each stream has its own byte limit, and an overflow fails the exchange.
"""

import logging
import os
import subprocess
import sys
import time
from threading import Condition, Thread

from .isolated_diagnostics import WorkerFailed

logger = logging.getLogger(__name__)
STDERR_LIMIT = 65_536
_PIPE_CHUNK = 65_536


def remaining(deadline):
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError
    return left


def exchange(process, payload, deadline, limit, *, before_reap=None, on_stderr=None):
    """Stream stdin and both output pipes concurrently, each bounded by its limit.

    Raw descriptors and daemon threads keep one slow pipe from blocking the others or the caller.
    """
    condition = Condition()
    output, stderr = bytearray(), bytearray()
    state = {"remaining": 3, "overflow": None, "error": False}

    def finish():
        with condition:
            state["remaining"] -= 1
            condition.notify()

    def read(stream, buffer, maximum, name):
        try:
            while True:
                chunk = os.read(stream.fileno(), min(_PIPE_CHUNK, maximum - len(buffer) + 1))
                if not chunk:
                    break
                with condition:
                    if len(buffer) + len(chunk) > maximum:
                        state["overflow"] = name
                        condition.notify()
                        break
                    buffer.extend(chunk)
                if name == "stderr" and on_stderr is not None:
                    on_stderr(chunk)
        except (OSError, ValueError):
            with condition:
                state["error"] = True
                condition.notify()
        finally:
            finish()

    def write():
        try:
            data = memoryview(payload)
            while data:
                sent = os.write(process.stdin.fileno(), data[:_PIPE_CHUNK])
                data = data[sent:]
        except BrokenPipeError:
            pass  # The worker may reject input and exit early.
        except (OSError, ValueError):
            with condition:
                state["error"] = True
                condition.notify()
        finally:
            try:
                process.stdin.close()
            except (OSError, ValueError):
                pass
            finally:
                finish()

    threads = (
        Thread(target=write, daemon=True),
        Thread(target=read, args=(process.stdout, output, limit, "stdout"), daemon=True),
        Thread(target=read, args=(process.stderr, stderr, STDERR_LIMIT, "stderr"), daemon=True),
    )
    for thread in threads:
        thread.start()
    with condition:
        while state["remaining"] and not state["overflow"] and not state["error"]:
            try:
                condition.wait(remaining(deadline))
            except TimeoutError:
                raise subprocess.TimeoutExpired(process.args, 0, stderr=bytes(stderr)) from None
        if state["overflow"]:
            logger.warning("[NETWORK_WORKER] stage=pipe stream=%s -- output limit exceeded", state["overflow"])
            raise WorkerFailed()
        if state["error"]:
            raise WorkerFailed()
    try:
        if sys.platform == "linux":
            # Keep the exited leader unreaped until its descendants are gone:
            # otherwise its process-group ID can be reused before cleanup.
            while os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
                remaining(deadline)
                time.sleep(0.005)
            if before_reap is not None:
                before_reap()
        process.wait(timeout=remaining(deadline))
    except (TimeoutError, subprocess.TimeoutExpired):
        raise subprocess.TimeoutExpired(process.args, 0, stderr=bytes(stderr)) from None
    return bytes(output), bytes(stderr)
