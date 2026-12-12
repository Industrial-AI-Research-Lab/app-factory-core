
from collections.abc import Mapping
import logging
import os

logger = logging.getLogger(__name__)

MCP_STATELESS_HTTP_ENV = "MCP_STATELESS_HTTP"

_TRUE_VALUES = frozenset({"1", "true", "yes"})
_FALSE_VALUES = frozenset({"", "0", "false", "no"})


def stateless_http_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """Return whether FastMCP should run streamable-HTTP in stateless mode.

    Reads ``MCP_STATELESS_HTTP`` (default ``False`` when unset or empty for
    backward compatibility). Any unrecognized value raises ``ValueError``.
    """
    source = os.environ if environ is None else environ
    raw = source.get(MCP_STATELESS_HTTP_ENV)
    if raw is None:
        enabled = False
    else:
        normalized = raw.strip().lower()
        if normalized in _TRUE_VALUES:
            enabled = True
        elif normalized in _FALSE_VALUES:
            enabled = False
        else:
            logger.warning(
                "[MCP_TRANSPORT] env=%s -- invalid boolean value",
                MCP_STATELESS_HTTP_ENV,
            )
            raise ValueError("MCP_STATELESS_HTTP must be a boolean")
    logger.info("[MCP_TRANSPORT] stateless_http=%s", enabled)
    return enabled
