"""Return free glibc heap pages to the OS after large tool results.

Python hands freed blocks back to glibc; glibc keeps mid-arena free pages in
the process until malloc_trim. Without an explicit trim, RSS stays high until
restart. Platforms without malloc_trim (macOS, musl) are a no-op.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Callable, Optional, Union

logger = logging.getLogger(__name__)

# Same size the spill path measures; trim only pays for results that actually
# fragment the heap. Below this, allocator env thresholds usually suffice.
LARGE_TOOL_RESULT_BYTES = 1 << 20

# None = not probed yet; False = unavailable; else ctypes function.
_malloc_trim: Union[None, bool, Callable[..., Any]] = None


def probe_malloc_trim() -> bool:
    """Resolve libc.malloc_trim once. Safe to call from any thread."""
    global _malloc_trim
    if _malloc_trim is False:
        return False
    if callable(_malloc_trim):
        return True
    try:
        import ctypes
        import ctypes.util

        lib_name = ctypes.util.find_library("c")
        libc = ctypes.CDLL(lib_name) if lib_name else ctypes.CDLL(None)
        trim = getattr(libc, "malloc_trim", None)
        if trim is None:
            _malloc_trim = False
            logger.info("[HEAP] malloc_trim unavailable on this platform — reclaim disabled")
            return False
        trim.argtypes = [ctypes.c_size_t]
        trim.restype = ctypes.c_int
        _malloc_trim = trim
        logger.info("[HEAP] malloc_trim available — reclaim after large tool results enabled")
        return True
    except Exception as exc:
        _malloc_trim = False
        logger.info("[HEAP] malloc_trim probe failed (%s) — reclaim disabled", exc)
        return False


def reclaim_glibc_heap() -> None:
    """Best-effort malloc_trim(0). Never raises."""
    try:
        if not probe_malloc_trim():
            return
        assert callable(_malloc_trim)
        _malloc_trim(0)
    except Exception as exc:
        logger.warning("[HEAP] malloc_trim failed: %s", exc)


def schedule_heap_reclaim_if_large(
    size_bytes: Optional[int],
    *,
    after: Optional[asyncio.Future] = None,
) -> None:
    """If size_bytes >= 1 MiB, run trim after spill locals are gone (or sync).

    Default: next event-loop turn via call_soon so handle can return first.
    When a deferred clean data-copy still holds the large payload, pass that
    task as after= so trim runs only once the copy drops its refs. Failures
    never propagate to the tool call.
    """
    if size_bytes is None or size_bytes < LARGE_TOOL_RESULT_BYTES:
        return
    if not probe_malloc_trim():
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        reclaim_glibc_heap()
        return

    def _run(_fut: Any = None) -> None:
        reclaim_glibc_heap()

    try:
        if after is not None:
            after.add_done_callback(_run)
        else:
            loop.call_soon(_run)
    except Exception as exc:
        logger.warning("[HEAP] failed to schedule malloc_trim: %s", exc)
