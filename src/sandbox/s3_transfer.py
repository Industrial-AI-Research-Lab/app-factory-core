import asyncio
import logging
import posixpath
import shlex
from collections.abc import AsyncIterator
from contextlib import aclosing
from uuid import uuid4

from .opensandbox.session import expanded_by_execd

logger = logging.getLogger(__name__)

# Execd parses the whole multipart body before writing its file, so bound each request.
_UPLOAD_SEGMENT_BYTES = 8 * 1024 * 1024


class SandboxS3TransferError(RuntimeError):
    pass


class SandboxS3MissingError(SandboxS3TransferError):
    pass


class SandboxS3UnavailableError(SandboxS3TransferError):
    pass


class SandboxS3SessionUnavailableError(SandboxS3UnavailableError):
    pass


class SandboxS3TimeoutError(SandboxS3TransferError):
    pass


class SandboxS3SizeError(SandboxS3TransferError):
    def __init__(self, expected: int | None, actual: int):
        self.expected = expected
        self.actual = actual
        message = "S3 object is empty" if actual == 0 else "S3 object size did not match"
        super().__init__(message)


async def _sandbox_command(session, command: str, marker: str, timeout_seconds: float) -> None:
    try:
        result = await session.execute_command(command, timeout_seconds=timeout_seconds)
    except TimeoutError:
        raise
    except Exception as exc:
        raise SandboxS3UnavailableError("sandbox could not stage or publish the file") from exc
    if result.get("exit_code") != 0 or result.get("stdout", "").strip() != marker:
        raise SandboxS3UnavailableError("sandbox could not stage or publish the file")


async def _next_chunk(source: AsyncIterator[bytes]) -> bytes | None:
    try:
        return await anext(source, None)
    except TimeoutError:
        raise
    except Exception as exc:
        raise SandboxS3TransferError("could not read object from S3") from exc


async def _segments(
    first: bytes, source: AsyncIterator[bytes], expected_size: int | None
) -> AsyncIterator[bytes]:
    total = 0
    segment = bytearray()
    chunk = first
    while chunk is not None:
        total += len(chunk)
        if expected_size is not None and total > expected_size:
            raise SandboxS3SizeError(expected_size, total)
        start = 0
        while start < len(chunk):
            end = start + _UPLOAD_SEGMENT_BYTES - len(segment)
            segment.extend(memoryview(chunk)[start:end])
            if len(segment) == _UPLOAD_SEGMENT_BYTES:
                yield bytes(segment)
                segment.clear()
            start = end
        chunk = await _next_chunk(source)
    if total == 0 or (expected_size is not None and total != expected_size):
        raise SandboxS3SizeError(expected_size, total)
    if segment:
        yield bytes(segment)


async def _upload_segment(session, path: str, data: bytes) -> None:
    consumed = False

    async def chunks() -> AsyncIterator[bytes]:
        nonlocal consumed
        yield data
        consumed = True

    try:
        async with aclosing(chunks()) as source:
            await session.write_file_stream(path, source, size=len(data))
    except TimeoutError:
        raise
    except Exception as exc:
        raise SandboxS3UnavailableError("sandbox file upload failed") from exc
    if not consumed:
        raise SandboxS3UnavailableError("sandbox did not receive the whole upload segment")


async def write_s3_file(
    session,
    blob_store,
    object_key: str,
    path: str,
    *,
    expected_size: int | None,
    timeout_seconds: float,
) -> int:
    """Stream from the backend's S3 route, even when the sandbox cannot reach S3."""
    directory = posixpath.dirname(path) or "."
    name = f".AppFactory-s3-{uuid4().hex}"
    staged = posixpath.join(directory, name)
    upload_dir = directory
    while expanded_by_execd(upload_dir):
        upload_dir = posixpath.dirname(upload_dir) or "."
    part = posixpath.join(upload_dir, f"{name}.part")
    needs_cleanup = False
    written = 0
    q = shlex.quote

    try:
        async with asyncio.timeout(timeout_seconds):
            try:
                source = await blob_store.open_blob_stream(object_key)
            except TimeoutError:
                raise
            except Exception as exc:
                raise SandboxS3TransferError("could not open object from S3") from exc
            if source is None:
                raise SandboxS3MissingError("object not found in S3")

            async with aclosing(source):
                # Start the iterator before staging so its close also releases
                # the already open S3 GET when sandbox preparation fails.
                first = await _next_chunk(source)
                if first is None:
                    raise SandboxS3SizeError(expected_size, 0)

                needs_cleanup = True
                await _sandbox_command(
                    session,
                    f"mkdir -p -- {q(directory)} && (set -C; : > {q(staged)}) && "
                    "printf '%s\\n' AppFactory-s3-directory-ready",
                    "AppFactory-s3-directory-ready",
                    timeout_seconds,
                )

                async with aclosing(_segments(first, source, expected_size)) as segments:
                    async for segment in segments:
                        await _upload_segment(session, part, segment)
                        await _sandbox_command(
                            session,
                            f"[ -f {q(staged)} ] && cat -- {q(part)} >> {q(staged)} && "
                            f"rm -f -- {q(part)} && printf '%s\\n' AppFactory-s3-segment-appended",
                            "AppFactory-s3-segment-appended",
                            timeout_seconds,
                        )
                        written += len(segment)

            await _sandbox_command(
                session,
                f"bytes=$(wc -c < {q(staged)}) && [ \"$bytes\" -eq {written} ] && "
                f"chmod -- 0644 {q(staged)} && mv -fT -- {q(staged)} {q(path)} && "
                "printf '%s\\n' AppFactory-s3-published",
                "AppFactory-s3-published",
                timeout_seconds,
            )
            needs_cleanup = False
            return written
    except TimeoutError as exc:
        raise SandboxS3TimeoutError("sandbox file transfer timed out") from exc
    except SandboxS3TransferError:
        raise
    except Exception as exc:
        raise SandboxS3TransferError("could not finish S3 file transfer") from exc
    finally:
        if needs_cleanup:
            try:
                async with asyncio.timeout(3):
                    await _sandbox_command(
                        session,
                        f"rm -f -- {q(part)} {q(staged)} && printf '%s\\n' AppFactory-s3-cleaned",
                        "AppFactory-s3-cleaned",
                        3,
                    )
            except Exception as exc:
                logger.warning(
                    "[SANDBOX_S3] staging_path=%s error=%s — cleanup failed",
                    staged,
                    type(exc).__name__,
                )
