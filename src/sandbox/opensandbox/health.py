import asyncio
import contextlib
import contextvars
import dataclasses
import logging
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Iterator,
    List,
    Optional,
    Tuple,
    Union,
)

import httpx

from ..health_guard import StateChange
from .api import OpenSandboxAPI
from .daemon import SandboxDaemon

logger = logging.getLogger(__name__)

PROBE_SECONDS = 2.0

_SERVER = "OpenSandbox server"
_DOCKER = "Docker of the sandboxes"
_KEY_REJECTED = f"{_SERVER} rejected the API key"
_PROVIDER = "opensandbox"


@dataclasses.dataclass(frozen=True)
class _Failed:
    kind: str
    detail: str


@dataclasses.dataclass(frozen=True)
class Problem:
    reason: str
    detail: str


_probing: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "sandbox_probing", default=False
)


@contextlib.contextmanager
def quiet_probes() -> Iterator[None]:
    token = _probing.set(True)
    try:
        yield
    finally:
        _probing.reset(token)


class QuietProbes(logging.Filter):
    """httpx logs every request at INFO, so a probe repeated every few seconds would
    fill the log whatever the outcome; the requests of other callers stay logged."""

    def filter(self, record: logging.LogRecord) -> bool:
        return not _probing.get()


def install_probe_log_filter() -> QuietProbes:
    httpx_log = logging.getLogger("httpx")
    for installed in httpx_log.filters:
        if isinstance(installed, QuietProbes):
            return installed
    quiet = QuietProbes()
    httpx_log.addFilter(quiet)
    return quiet


def _describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}".rstrip(": ")


async def _ask(call: Awaitable[int], budget_seconds: float) -> Union[int, _Failed]:
    try:
        return await asyncio.wait_for(call, budget_seconds)
    except (asyncio.TimeoutError, httpx.TimeoutException):
        return _Failed("slow", f"no answer within {budget_seconds:g}s")
    except httpx.TransportError as exc:
        return _Failed("unreachable", _describe(exc))
    except Exception as exc:
        return _Failed("unexpected", _describe(exc))


_FAILURE_REASON = {
    "slow": "did not answer in time",
    "unreachable": "is not reachable",
    "unexpected": "check failed",
}


def _problem(who: str, target: str, answer: Union[int, _Failed]) -> Optional[Problem]:
    if isinstance(answer, _Failed):
        return Problem(
            f"{who} {_FAILURE_REASON[answer.kind]}", f"{target} {answer.detail}"
        )
    if answer // 100 != 2:
        return Problem(f"{who} answered {answer}", f"{target} answered {answer}")
    return None


async def diagnose(
    api: OpenSandboxAPI, daemon: SandboxDaemon, server_url: str, budget_seconds: float
) -> List[Problem]:
    """What keeps the backend from opening a sandbox. The reason names no key or
    address, as the answer is public; the detail carries what an operator needs."""
    with quiet_probes():
        server, key, docker = await asyncio.gather(
            _ask(
                api.status_of(f"{server_url}/health", timeout=budget_seconds),
                budget_seconds,
            ),
            _ask(
                api.status_of(
                    "/sandboxes", params={"pageSize": 1}, timeout=budget_seconds
                ),
                budget_seconds,
            ),
            _ask(daemon.ping(timeout=budget_seconds), budget_seconds),
        )
    problems = []
    # The sandbox list is the only call that needs the key, so once the server itself
    # fails it says nothing about the key.
    server_problem = _problem(_SERVER, f"GET {server_url}/health", server)
    list_target = f"GET {server_url}/v1/sandboxes"
    if server_problem:
        problems.append(server_problem)
    elif key in (401, 403):
        problems.append(Problem(_KEY_REJECTED, f"{list_target} answered {key}"))
    elif key_problem := _problem(_SERVER, list_target, key):
        problems.append(key_problem)
    if docker_problem := _problem(_DOCKER, f"GET {daemon.address}/_ping", docker):
        problems.append(docker_problem)
    return problems


OnChange = Callable[[str, Optional[str], Optional[str]], None]


class SandboxHealth:
    def __init__(
        self,
        api: OpenSandboxAPI,
        daemon: SandboxDaemon,
        server_url: str,
        *,
        budget_seconds: float = PROBE_SECONDS,
        on_change: Optional[OnChange] = None,
    ):
        self._api = api
        self._daemon = daemon
        self._server_url = server_url
        self._budget_seconds = budget_seconds
        self._on_change = on_change or _log_change
        self._state = StateChange()
        self._running: Optional["asyncio.Future[Tuple[str, Optional[str]]]"] = None

    async def report(self, enabled: bool) -> Dict[str, Any]:
        status, error = await self.check() if enabled else ("disabled", None)
        return {
            "enabled": enabled,
            "provider": _PROVIDER,
            "status": status,
            "cli_path": None,
            "version": None,
            "exit_code": None,
            "error": error,
        }

    async def check(self) -> Tuple[str, Optional[str]]:
        """Polls that overlap share one check, so every open tab neither probes the
        server again nor reports the same change twice. The check outlives a poll
        that is cancelled, as the polls still waiting on it need its answer."""
        if self._running is None or self._running.done():
            self._running = asyncio.ensure_future(self._run())
        return await asyncio.shield(self._running)

    async def _run(self) -> Tuple[str, Optional[str]]:
        problems = await diagnose(
            self._api, self._daemon, self._server_url, self._budget_seconds
        )
        status = "down" if problems else "up"
        error = "; ".join(p.reason for p in problems) or None
        if self._state.observe(status, error):
            detail = "; ".join(p.detail for p in problems) or None
            self._on_change(status, error, detail)
        return status, error


def _log_change(status: str, error: Optional[str], detail: Optional[str]) -> None:
    if status == "down":
        logger.warning(
            "[HEALTH] provider=%s status=down — %s (%s)", _PROVIDER, error, detail
        )
    else:
        logger.info(
            "[HEALTH] provider=%s status=up — server, API key and Docker answer again",
            _PROVIDER,
        )
