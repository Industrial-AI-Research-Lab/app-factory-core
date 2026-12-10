import logging
from typing import Any, Callable, Dict, Optional, Tuple

logger = logging.getLogger(__name__)


class StateChange:
    """A stack that is up when the backend starts is not a change worth a line."""

    def __init__(self) -> None:
        self._seen: Tuple[str, Optional[str]] = ("up", None)

    def observe(self, status: str, error: Optional[str]) -> bool:
        changed = (status, error) != self._seen
        self._seen = (status, error)
        return changed


OnFailure = Callable[[Any, Exception], None]
OnRecovery = Callable[[Any], None]


def _log_failure(manager: Any, exc: Exception) -> None:
    logger.error(
        "[HEALTH] provider=%s — the health check raised",
        manager.sandbox_provider,
        exc_info=exc,
    )


def _log_recovery(manager: Any) -> None:
    logger.info(
        "[HEALTH] provider=%s — the health check works again", manager.sandbox_provider
    )


class HealthGuard:
    """Turns a health check that raises into a down answer, and reports the failure
    and the return to normal once each, instead of on every poll."""

    def __init__(
        self,
        on_failure: Optional[OnFailure] = None,
        on_recovery: Optional[OnRecovery] = None,
    ):
        self._on_failure = on_failure or _log_failure
        self._on_recovery = on_recovery or _log_recovery
        self._failures = StateChange()

    async def check(self, manager: Any) -> Dict[str, Any]:
        try:
            health = await manager.health()
        except Exception as exc:
            if self._failures.observe("down", type(exc).__name__):
                self._on_failure(manager, exc)
            provider = manager.sandbox_provider
            return {
                "enabled": bool(manager.enabled),
                "provider": provider,
                "status": "down",
                "cli_path": None,
                "version": None,
                "exit_code": None,
                "error": "Sandbox health check failed",
            }
        if self._failures.observe("up", None):
            self._on_recovery(manager)
        return health
