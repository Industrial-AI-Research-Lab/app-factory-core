import ipaddress
import re
import ssl
from pathlib import Path


_AUTHORITY = re.compile(
    r"([A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?|\[[0-9A-Fa-f:.]+\])(?::([0-9]{1,5}))?"
)


class RegistryError(Exception):
    """Compose messages without request URLs, response bodies, or credentials.
    Docker stderr may include the daemon address.
    """

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


def _valid_authority(authority) -> bool:
    match = _AUTHORITY.fullmatch(authority) if isinstance(authority, str) else None
    if not match or (match[2] is not None and not 0 < int(match[2]) < 65536):
        return False
    try:
        if match[1].startswith("["):
            ipaddress.IPv6Address(match[1][1:-1])
    except ValueError:
        return False
    return True


def _ca_context(authority: str, certs_dir: Path) -> ssl.SSLContext:
    context = ssl.create_default_context()
    try:
        directory = Path(certs_dir) / authority
        for cert in sorted(directory.iterdir()) if directory.is_dir() else ():
            if cert.name.endswith(".crt") and cert.is_file():
                context.load_verify_locations(cadata=cert.read_text())
    except (OSError, ssl.SSLError, UnicodeDecodeError):
        raise RegistryError("cannot load registry CA certificates") from None
    return context
