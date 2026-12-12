"""Docker calls of the stand tests: names, labels, resource limits and files for the containers a test starts.

The client runs in a container with no host paths to bind-mount, so files go in with `docker cp`. Every container
started here carries the label `AppFactory.stand=<STAND_RUN_LABEL>`; cleanup removes by that label only, never by a wide filter.
"""

import io
import os
import random
import subprocess
import tarfile
from pathlib import PurePosixPath

LABEL = "AppFactory.stand"
RUN_LABEL = os.environ["STAND_RUN_LABEL"]
NET_PREFIX = os.environ["STAND_NET_PREFIX"]
SERVICE_MEMORY, SERVICE_CPUS, SERVICE_PIDS = "1g", "1", "256"


def limits(memory: str = SERVICE_MEMORY, cpus: str = SERVICE_CPUS, pids: str = SERVICE_PIDS) -> list[str]:
    """Resource limits, no capabilities or privilege gain, the cleanup label; swap equals memory (none)."""
    return [
        "--memory",
        memory,
        "--memory-swap",
        memory,
        "--cpus",
        cpus,
        "--pids-limit",
        pids,
        "--label",
        f"{LABEL}={RUN_LABEL}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
    ]


def random_address() -> str:
    return f"{NET_PREFIX}.{random.randrange(100, 250)}"


def docker(*args: str, check: bool = True, timeout: float = 60) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()[:300]}")
    return result.stdout + result.stderr


def address_in_use(stderr: str) -> bool:
    return "ddress already in use" in stderr


def tar_of(files: dict[str, bytes]) -> bytes:
    """A tar stream of `files` (absolute container path -> content) plus the directories above them, owned by root."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        directories = {parent for path in files for parent in PurePosixPath(path).parents if str(parent) != "/"}
        for directory in sorted(directories, key=lambda item: len(item.parts)):
            entry = tarfile.TarInfo(str(directory).lstrip("/"))
            entry.type, entry.mode = tarfile.DIRTYPE, 0o755
            archive.addfile(entry)
        for path, content in files.items():
            entry = tarfile.TarInfo(path.lstrip("/"))
            entry.size, entry.mode = len(content), 0o644  # readable by the non-root user the services run as
            archive.addfile(entry, io.BytesIO(content))
    return buffer.getvalue()


def copy_into(container: str, files: dict[str, bytes]) -> None:
    """Put `files` into a created, not yet started container; nothing is mounted from the test machine."""
    result = subprocess.run(
        ["docker", "cp", "-", f"{container}:/"], input=tar_of(files), capture_output=True, timeout=60
    )
    if result.returncode:
        raise RuntimeError(f"docker cp into {container} failed: {result.stderr.decode(errors='replace').strip()[:300]}")
