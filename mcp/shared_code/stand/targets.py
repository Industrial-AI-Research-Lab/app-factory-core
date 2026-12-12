"""Targets of the stand: where every dependency of the services under test lives.

Scenarios never hard-code an address; they ask for `targets.load().s3.endpoint`, from `targets.toml`.
Command line, standard library only:

    python targets.py show          # dependency and address
    python targets.py wait [secs]   # wait until every dependency answers (exit 1 if one does not)
"""

import socket
import ssl
import sys
import time
import tomllib
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

STAND_DIR = Path(__file__).resolve().parent
LABELS = {
    "s3": "S3",
    "jev": "Jev",
    "csv_https": "HTTPS CSV source",
}
HEALTH = {"s3": "/health", "jev": "/", "csv_https": "/health"}


class Target:
    """One dependency; `target.key` returns `key` from the targets file."""

    def __init__(self, name: str, data: dict):
        self.name, self._data = name, data

    def __getattr__(self, key: str):
        if key.startswith("_") or key not in self._data:
            raise AttributeError(f"[{self.name}] has no '{key}'")
        value = self._data[key]
        if key == "ca_bundle":
            return str(STAND_DIR / value) if value else None
        return value

    @property
    def label(self) -> str:
        return LABELS[self.name]

    @property
    def host_port(self) -> tuple[str, int]:
        """Host and port of the dependency (what a fault proxy must forward to)."""
        parts = urlsplit(self._data.get("endpoint") or self.base_url)
        return parts.hostname, parts.port or (443 if parts.scheme == "https" else 80)


class Targets(dict):
    def __getattr__(self, name: str) -> Target:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


def load() -> Targets:
    file = STAND_DIR / "targets.toml"
    with open(file, "rb") as handle:
        data = tomllib.load(handle)
    missing = sorted(set(LABELS) - set(data))
    if missing:
        raise ValueError(f"{file}: no section for {', '.join(missing)}")
    return Targets({name: Target(name, data[name]) for name in LABELS})


def ready(target: Target) -> bool:
    """Does the dependency answer its own protocol?"""
    host, port = target.host_port
    try:
        with socket.create_connection((host, port), timeout=2):
            pass
    except OSError:
        return False
    base = urlsplit(target._data.get("endpoint") or target.base_url)
    context = ssl.create_default_context(cafile=target.ca_bundle) if base.scheme == "https" else None
    try:
        url = f"{base.scheme}://{base.netloc}{HEALTH[target.name]}"
        return urllib.request.urlopen(url, timeout=3, context=context).status == 200
    except OSError:
        return False


def main(argv: list[str]) -> int:
    targets, command = load(), (argv[1] if len(argv) > 1 else "show")
    if command == "show":
        for target in targets.values():
            host, port = target.host_port
            print(f"[STAND] {target.label:<18} {host}:{port}")
        return 0
    if command == "wait":
        deadline = time.monotonic() + (float(argv[2]) if len(argv) > 2 else 180)
        pending = list(targets.values())
        while pending and time.monotonic() < deadline:
            for target in list(pending):
                if ready(target):
                    print(f"[STAND] {target.label} ready")
                    pending.remove(target)
            time.sleep(2)
        for target in pending:
            print(f"[STAND] {target.label} did not become ready: see `docker compose logs`", file=sys.stderr)
        return 1 if pending else 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
