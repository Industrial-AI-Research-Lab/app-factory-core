import asyncio
import logging
import os
import socket
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
from typing import AsyncIterator, Awaitable, Callable, Optional

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError, PyMongoError

from .api import OpenSandboxError

logger = logging.getLogger(__name__)

MOVE_CLAIMS_COLLECTION = "opensandbox_move_claims"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class MoveClaim:
    def __init__(
        self, key: str, confirmed_at: datetime, now: Callable[[], datetime], stale_after: timedelta
    ):
        self.key = key
        self.confirmed_at = confirmed_at
        self._now = now
        self._stale_after = stale_after

    def confirm(self) -> None:
        """Raises once the heartbeat has gone unconfirmed for half the stale window:
        past that, another process may be about to take the claim over."""
        unconfirmed = self._now() - self.confirmed_at
        if unconfirmed >= self._stale_after / 2:
            raise OpenSandboxError(
                f"the move claim on {self.key} was not renewed for "
                f"{unconfirmed.total_seconds():.0f}s; "
                "another backend process may take the move over"
            )


class MoveClaims:
    """At most one backend process at a time moves a project's sandbox. The claim is
    one document per project that the holder keeps beating, so one killed mid-move
    blocks the project only until the claim goes stale and the next open takes over."""

    def __init__(
        self,
        collection,
        *,
        holder: Optional[str] = None,
        now: Callable[[], datetime] = _utcnow,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        stale_after: timedelta = timedelta(seconds=60),
        beat_seconds: float = 10.0,
        poll_seconds: float = 2.0,
    ):
        self._collection = collection
        self.holder = holder or f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._now = now
        self._sleep = sleep
        self._stale_after = stale_after
        self._beat_seconds = beat_seconds
        self._poll_seconds = poll_seconds

    @asynccontextmanager
    async def held(self, key: str, *, wait_seconds: float) -> AsyncIterator[MoveClaim]:
        claim = await self._acquire(key, wait_seconds)
        beat = asyncio.create_task(self._beat(claim))
        try:
            yield claim
        finally:
            beat.cancel()
            with suppress(asyncio.CancelledError):
                await beat
            try:
                await self._collection.delete_one({"_id": key, "holder": self.holder})
            except PyMongoError as exc:
                logger.warning(
                    "[OPENSANDBOX] move claim %s not freed: %s — it is taken over once stale",
                    key,
                    exc,
                )

    async def _acquire(self, key: str, wait_seconds: float) -> MoveClaim:
        deadline = self._now() + timedelta(seconds=wait_seconds)
        while True:
            now = self._now()
            try:
                # A fresh claim fails the filter, and the upsert then collides on _id.
                held = await self._collection.find_one_and_update(
                    {"_id": key, "heartbeat_at": {"$lt": now - self._stale_after}},
                    {"$set": {"holder": self.holder, "heartbeat_at": now}},
                    upsert=True,
                    return_document=ReturnDocument.AFTER,
                )
            except DuplicateKeyError:
                held = None
            if held and held.get("holder") == self.holder:
                return MoveClaim(key, now, self._now, self._stale_after)
            if now >= deadline:
                raise OpenSandboxError(
                    f"another backend process is moving the sandbox of {key}; "
                    f"still moving after {wait_seconds:g}s"
                )
            await self._sleep(self._poll_seconds)

    async def _beat(self, claim: MoveClaim) -> None:
        while True:
            await self._sleep(self._beat_seconds)
            now = self._now()
            try:
                renewed = await self._collection.update_one(
                    {"_id": claim.key, "holder": self.holder}, {"$set": {"heartbeat_at": now}}
                )
            except PyMongoError as exc:
                logger.warning("[OPENSANDBOX] move claim %s not renewed: %s", claim.key, exc)
                continue
            if renewed.matched_count == 0:
                logger.warning(
                    "[OPENSANDBOX] move claim %s was taken over by another backend process",
                    claim.key,
                )
                return
            claim.confirmed_at = now
