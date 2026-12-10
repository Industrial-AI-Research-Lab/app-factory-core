"""S3 clients shared by the whole process, one per event loop, endpoint and credentials.

A client is opened on first use inside the running event loop — an aiobotocore
client belongs to the loop that opened it — and the app closes it at shutdown.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import AsyncExitStack
from typing import Any, AsyncContextManager, Callable, Dict, Tuple

logger = logging.getLogger(__name__)

ClientKey = Tuple[Any, ...]
_Slot = Tuple[asyncio.AbstractEventLoop, ClientKey]

_clients: Dict[_Slot, Tuple[AsyncExitStack, Any]] = {}
_open_locks: Dict[_Slot, asyncio.Lock] = {}


async def shared_s3_client(key: ClientKey, open_client: Callable[[], AsyncContextManager[Any]]) -> Any:
    """The client for ``key`` on the running loop; ``open_client()`` opens it on first use."""
    slot = (asyncio.get_running_loop(), key)
    entry = _clients.get(slot)
    if entry is not None:
        return entry[1]
    async with _open_locks.setdefault(slot, asyncio.Lock()):
        entry = _clients.get(slot)
        if entry is not None:
            return entry[1]
        stack = AsyncExitStack()
        client = await stack.enter_async_context(open_client())
        _clients[slot] = (stack, client)
        return client


async def close_shared_s3_clients() -> None:
    """Close the clients opened on the running loop and forget those of loops already closed."""
    loop = asyncio.get_running_loop()
    for slot, (stack, _client) in list(_clients.items()):
        owner = slot[0]
        if owner is not loop and not owner.is_closed():
            continue
        del _clients[slot]
        _open_locks.pop(slot, None)
        if owner is loop:
            try:
                await stack.aclose()
            except Exception as exc:
                logger.warning("[ARCHIVE] closing a shared S3 client failed: %s", exc)
