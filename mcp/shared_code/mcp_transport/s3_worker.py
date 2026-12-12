"""Standalone SDK worker: no adapter imports, application state, or temp files.

stdin carries the validated transfer parameters as JSON. stdout carries one
status byte followed by bounded payload bytes on success. Errors never include
SDK exception text, URLs, credentials, or response bodies; on failure stderr carries the
exception class and the service's error code (`ClientError:AccessDenied`) to tell causes apart.
"""

import json
import sys
import time

SUCCESS = b"\x00"
FAILED = b"\x01"
TOO_LARGE = b"\x02"
TIMED_OUT = b"\x03"
CLEANUP_WARNING = b"\x04"


class TransferTooLarge(Exception):
    pass


def create_client(timeout: float) -> object:
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        config=Config(
            connect_timeout=timeout,
            read_timeout=timeout,
            retries={"total_max_attempts": 1, "mode": "standard"},
            s3={"addressing_style": "path"},  # every S3 client of the services addresses buckets the same way
        ),
    )


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


def _close(resource: object | None) -> bool:
    if resource is None:
        return False
    try:
        resource.close()
        return False
    except Exception:
        return True


def _download(request: dict) -> tuple[bytes, bytes]:
    bucket, key = request["bucket"], request["key"]
    deadline, limit = request["deadline"], request["limit"]
    client = body = None
    cleanup_failed = False
    result = bytearray()
    try:
        client = create_client(_remaining(deadline))
        _remaining(deadline)
        head = client.head_object(Bucket=bucket, Key=key)
        _remaining(deadline)
        size = head.get("ContentLength")
        if size is not None:
            size = int(size)
            if size < 0:
                raise ValueError
            if size > limit:
                raise TransferTooLarge
        response = client.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        while True:
            _remaining(deadline)
            chunk = body.read(65536)
            _remaining(deadline)
            if not chunk:
                break
            if len(result) + len(chunk) > limit:
                raise TransferTooLarge
            result.extend(chunk)
    finally:
        cleanup_failed = _close(body)
        cleanup_failed = _close(client) or cleanup_failed
    return (CLEANUP_WARNING if cleanup_failed else SUCCESS), bytes(result)


def describe(exc: BaseException) -> str:
    """Class name, plus the service's short error code when the SDK exception has one. Never the message."""
    name = type(exc).__name__[:64]
    response = getattr(exc, "response", None)
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    if isinstance(code, str) and code.replace("_", "").replace(".", "").replace("-", "").isalnum():
        return f"{name}:{code[:40]}"
    return name


def main() -> None:
    try:
        request = json.loads(sys.stdin.buffer.read())
        status, payload = _download(request)
    except TransferTooLarge:
        status, payload = TOO_LARGE, b""
    except TimeoutError:
        status, payload = TIMED_OUT, b""
    except Exception as exc:
        status, payload = FAILED, b""
        sys.stderr.write(describe(exc))
        sys.stderr.flush()
    sys.stdout.buffer.write(status)
    sys.stdout.buffer.write(payload)
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
