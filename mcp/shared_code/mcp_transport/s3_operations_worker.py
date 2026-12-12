"""One allowlisted SDK operation; credentials arrive on private stdin, never in arguments or logs."""

import base64
import json
import re
import sys
import time


def main():
    request = json.loads(sys.stdin.buffer.read())
    client = None
    try:
        import boto3
        from botocore.config import Config

        operation = request["operation"]
        if operation not in ("put_object", "delete_object"):
            raise ValueError
        timeout = request["deadline"] - time.monotonic()
        if timeout <= 0:
            raise TimeoutError
        arguments = request["arguments"]
        if operation == "put_object":
            arguments["Body"] = base64.b64decode(arguments["Body"], validate=True)
        client = boto3.client(
            "s3",
            **request["options"],
            config=Config(
                connect_timeout=timeout,
                read_timeout=timeout,
                retries={"total_max_attempts": 1},
                s3={"addressing_style": "path"},
            ),
        )
        getattr(client, operation)(**arguments)
        result = {"ok": True}
    except Exception as exc:  # noqa: BLE001 - redact dependency failures
        result = {"ok": False}
        name = type(exc).__name__
        if re.fullmatch(r"[A-Za-z0-9_]{1,100}", name):
            sys.stderr.write(name)
    finally:
        if client is not None:
            try:
                client.close()
            except Exception as exc:  # noqa: BLE001 - preserve result
                result["cleanup_error_type"] = type(exc).__name__
    sys.stdout.write(json.dumps(result))


if __name__ == "__main__":
    main()
