"""Hard wall-clock budget for a worker subprocess and its process group.

The admission slot is held until the child and its group have exited; a late exit is awaited in the background.
A descendant that leaves the group (setsid/setpgid) is out of reach.
"""

import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from threading import BoundedSemaphore, Thread

from .isolated_diagnostics import WorkerFailed, diagnostic_kind, log_cleanup  # noqa: F401 - log_cleanup is re-exported for callers
from .pipe_exchange import exchange

logger = logging.getLogger(__name__)
_SLOTS = BoundedSemaphore(8)
CLEANUP_SECONDS = 1.0
STDERR_LIMIT = 65_536
_PIPE_CHUNK = 65_536
_BOOTSTRAP = Path(__file__).with_name("worker_bootstrap.py")


def remaining(deadline):
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError
    return left


def _kill(process):
    # Signal the group only before the leader is reaped: afterwards its group id may be reused.
    # Until then the leader's PID stays valid, so descendants holding pipes die too.
    if process.returncode is not None:
        return
    try:
        if os.name == "posix" and getattr(process, "_new_session", True):
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
    except ProcessLookupError:
        pass


def _live_group_members(pgid):
    """PIDs of non-zombie members of process group `pgid` (Linux /proc only; elsewhere none are reported).

    killpg(pgid, 0) is not used: it also succeeds for zombies, which only init reaps and a container may lack.
    """
    members = []
    try:
        names = os.listdir("/proc")
    except OSError:
        return members
    for name in names:
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat", "rb") as stat:
                fields = stat.read().rsplit(b") ", 1)[-1].split()
        except OSError:
            continue  # exited while scanning
        if len(fields) > 2 and fields[2] == str(pgid).encode() and fields[0] not in (b"Z", b"X"):
            members.append(int(name))
    return members


def _await_group_exit(process, seconds):
    """Re-signal the group until no live member remains; raise TimeoutExpired after `seconds`.

    Signalling is safe only while the unreaped leader pins the group id.
    """
    pid = getattr(process, "pid", None)
    if os.name != "posix" or not isinstance(pid, int) or process.returncode is not None or not getattr(process, "_new_session", True):
        return
    end = time.monotonic() + seconds
    while _live_group_members(pid):
        if time.monotonic() >= end:
            raise subprocess.TimeoutExpired(process.args if hasattr(process, "args") else "worker", seconds)
        try:
            _kill(process)  # a member may have forked after the first signal
        except Exception as exc:  # noqa: BLE001 - keep waiting, then retain the slot
            logger.warning("[NETWORK_WORKER] stage=kill error_type=%s -- termination failed", type(exc).__name__)
        time.sleep(0.005)


def _close(process):
    for stream in (process.stdin, process.stdout, process.stderr):
        if stream is not None:
            try:
                stream.close()
            except Exception as exc:  # noqa: BLE001 - redact secrets
                logger.warning(
                    "[NETWORK_WORKER] stage=cleanup error_type=%s -- pipe close failed",
                    type(exc).__name__,
                )


def _reap(process, slots):
    try:
        while True:  # Only the reaper may wait without a bound.
            try:
                _await_group_exit(process, CLEANUP_SECONDS)
                break
            except subprocess.TimeoutExpired:
                continue
        exited = process.wait()
        if exited is None:
            raise RuntimeError("worker exit was not confirmed")
    except Exception as exc:  # noqa: BLE001 - fail closed when exit is unknown
        logger.warning("[NETWORK_WORKER] stage=reap error_type=%s -- retaining admission", type(exc).__name__)
        return
    _close(process)
    slots.release()


def _communicate_bounded(process, payload, deadline, limit):
    return exchange(
        process, payload, deadline, limit,
        before_reap=lambda: _await_group_exit(process, min(CLEANUP_SECONDS, remaining(deadline))),
        on_stderr=getattr(process, "_on_stderr", None),
    )


def run_isolated(
    worker: str, request: dict, deadline: float, limit: int, *, slots=None, new_session=True, on_stderr=None
) -> bytes:
    slots = _SLOTS if slots is None else slots
    if not slots.acquire(timeout=remaining(deadline)):
        logger.warning("[NETWORK_WORKER] stage=admission -- deadline exceeded")
        raise TimeoutError
    process = None
    deferred = False
    completed = False
    stderr = b""
    try:
        payload = json.dumps(
            {**request, "deadline": deadline}, ensure_ascii=False
        ).encode("utf-8")
        remaining(deadline)
        process = subprocess.Popen(
            [sys.executable, "-I", "-u", str(_BOOTSTRAP), str(Path(__file__).parent / worker)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=new_session,
        )
        process._new_session = new_session
        process._on_stderr = on_stderr
        output, stderr = _communicate_bounded(process, payload, deadline, limit)
        remaining(deadline)
        if worker == "s3_worker.py" and output[:1] == b"\x01":
            logger.warning("[S3_TRANSFER] error_type=worker_failure cause=%s -- transfer failed", diagnostic_kind(stderr))
        if stderr.strip() and not stderr.startswith((b"__stage__=", b"__log__=")):
            logger.warning(
                "[NETWORK_WORKER] stage=dependency error_type=%s -- child reported diagnostics", diagnostic_kind(stderr)
            )
        if process.returncode != 0:
            raise WorkerFailed()
        completed = True
        return output
    except (subprocess.TimeoutExpired, TimeoutError) as exc:
        logger.warning("[NETWORK_WORKER] stage=execution -- deadline exceeded")
        failure = TimeoutError()
        stderr = getattr(exc, "stderr", None) or stderr
        stages = re.findall(
            rb"(?:^|\n)__stage__=(download|normalize|upload)(?=\r?\n|$)", stderr
        )
        failure.stage = stages[-1].decode("ascii") if stages else None
        raise failure from None
    except Exception as exc:
        logger.warning(
            "[NETWORK_WORKER] stage=execution error_type=%s -- failed",
            type(exc).__name__,
        )
        raise
    finally:
        if process is not None:
            if not completed:
                try:
                    _kill(process)
                except Exception as exc:  # noqa: BLE001 - preserve the original error
                    logger.warning("[NETWORK_WORKER] stage=kill error_type=%s -- termination failed", type(exc).__name__)
                try:
                    cleanup_end = time.monotonic() + CLEANUP_SECONDS
                    _await_group_exit(process, CLEANUP_SECONDS)
                    exited = process.wait(timeout=max(0.0, cleanup_end - time.monotonic()))
                    if exited is None:
                        raise RuntimeError("worker exit was not confirmed")
                except Exception as exc:  # noqa: BLE001 - retain admission if exit is unknown
                    deferred = True
                    logger.warning(
                        "[NETWORK_WORKER] stage=cleanup error_type=%s -- exit unknown, retaining admission",
                        type(exc).__name__,
                    )
                    try:
                        Thread(target=_reap, args=(process, slots), daemon=True).start()
                    except Exception as start_exc:  # noqa: BLE001 - keep slot and original error
                        logger.warning(
                            "[NETWORK_WORKER] stage=reap error_type=%s -- could not start, retaining admission",
                            type(start_exc).__name__,
                        )
            if not deferred:
                _close(process)
        if not deferred:
            slots.release()
