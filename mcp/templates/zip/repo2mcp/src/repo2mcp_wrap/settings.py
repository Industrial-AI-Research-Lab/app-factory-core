from __future__ import annotations

import ipaddress
import math
import os
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx


def is_loopback(hostname: str) -> bool:
    if hostname.casefold() == "localhost":
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def scheme_allowed(
    scheme: str,
    hostname: str | None,
    *,
    allow_insecure_loopback: bool,
    allow_insecure_object_storage: bool = False,
) -> bool:
    if scheme == "https":
        return True
    return bool(
        scheme == "http"
        and hostname
        and (
            allow_insecure_object_storage
            or (allow_insecure_loopback and is_loopback(hostname))
        )
    )


def origin_key(scheme: str, hostname: str, port: int | None) -> str:
    """ASCII host form as on the httpx wire (`URL.raw_host`), so allowlist and request URL compare the same key."""
    host = (hostname or "").strip()
    if not host:
        raise ValueError("hostname is required")
    if host.startswith("[") and host.endswith("]"):
        host_lit = host
    elif ":" in host:
        host_lit = f"[{host}]"
    else:
        host_lit = host
    default_port = 443 if scheme == "https" else 80
    netloc = host_lit if port in {None, default_port} else f"{host_lit}:{port}"
    transport_host = (
        httpx.URL(f"{scheme}://{netloc}/").raw_host or b""
    ).decode("ascii").casefold()
    if not transport_host:
        raise ValueError("hostname is required")
    rendered_host = (
        f"[{transport_host}]" if ":" in transport_host else transport_host
    )
    port_suffix = "" if port in {None, default_port} else f":{port}"
    return f"{scheme}://{rendered_host}{port_suffix}"


def origin_key_from_url(url: httpx.URL) -> str:
    return origin_key(url.scheme, (url.raw_host or b"").decode("ascii"), url.port)


def _validate_object_storage_origins(
    values: tuple[str, ...],
    *,
    allow_insecure_loopback: bool,
    allow_insecure_object_storage: bool,
) -> frozenset[str]:
    origins: set[str] = set()
    for value in values:
        if (
            not value
            or any(character.isspace() or ord(character) < 32 for character in value)
            or "?" in value
            or "#" in value
        ):
            raise ValueError(
                "OBJECT_STORAGE_ALLOWED_ORIGINS contains an invalid origin"
            )
        try:
            split = urlsplit(value)
            parsed = httpx.URL(value)
            port = parsed.port
            hostname = (parsed.raw_host or b"").decode("ascii")
            origin = origin_key_from_url(parsed)
        except (httpx.InvalidURL, UnicodeError, ValueError) as exc:
            raise ValueError(
                "OBJECT_STORAGE_ALLOWED_ORIGINS contains an invalid origin"
            ) from exc
        if (
            not scheme_allowed(
                parsed.scheme,
                hostname,
                allow_insecure_loopback=allow_insecure_loopback,
                allow_insecure_object_storage=allow_insecure_object_storage,
            )
            or not hostname
            or hostname.endswith(".")
            or "*" in hostname
            or port == 0
            or split.username is not None
            or split.password is not None
            or parsed.path not in {"", "/"}
        ):
            raise ValueError(
                f"OBJECT_STORAGE_ALLOWED_ORIGINS rejects origin {origin}"
            )
        origins.add(origin)
    return frozenset(origins)


def _env_bool(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().casefold() == "true"


@dataclass(frozen=True)
class Settings:
    port: int
    request_timeout_seconds: float
    max_download_bytes: int
    max_model_bytes: int
    model_url: str
    allow_insecure_loopback: bool
    allow_insecure_object_storage: bool
    object_storage_allowed_origins: frozenset[str]

    def __post_init__(self) -> None:
        if not 1 <= self.port <= 65_535:
            raise ValueError("PORT must be between 1 and 65535")
        if (
            not math.isfinite(self.request_timeout_seconds)
            or self.request_timeout_seconds <= 0
        ):
            raise ValueError("REQUEST_TIMEOUT_SECONDS must be positive")
        if self.max_download_bytes <= 0:
            raise ValueError("MAX_DOWNLOAD_BYTES must be positive")
        if self.max_model_bytes <= 0:
            raise ValueError("MAX_MODEL_BYTES must be positive")
        object.__setattr__(
            self,
            "object_storage_allowed_origins",
            _validate_object_storage_origins(
                tuple(self.object_storage_allowed_origins),
                allow_insecure_loopback=self.allow_insecure_loopback,
                allow_insecure_object_storage=self.allow_insecure_object_storage,
            ),
        )

    @classmethod
    def from_env(cls) -> Settings:
        allow_loopback = _env_bool("ALLOW_INSECURE_LOOPBACK")
        allow_storage = _env_bool("ALLOW_INSECURE_OBJECT_STORAGE")
        raw_origins = tuple(
            origin.strip()
            for origin in os.getenv("OBJECT_STORAGE_ALLOWED_ORIGINS", "").split(",")
            if origin.strip()
        )
        return cls(
            port=int(os.getenv("PORT", "8080")),
            request_timeout_seconds=float(os.getenv("REQUEST_TIMEOUT_SECONDS", "120")),
            max_download_bytes=int(os.getenv("MAX_DOWNLOAD_BYTES", "52428800")),
            max_model_bytes=int(os.getenv("MAX_MODEL_BYTES", "524288000")),
            model_url=os.getenv("MODEL_URL", "").strip(),
            allow_insecure_loopback=allow_loopback,
            allow_insecure_object_storage=allow_storage,
            object_storage_allowed_origins=frozenset(raw_origins),
        )


_SETTINGS: Settings | None = None


def get_settings() -> Settings:
    global _SETTINGS
    if _SETTINGS is None:
        _SETTINGS = Settings.from_env()
    return _SETTINGS
