import json
import logging
import re
from collections import OrderedDict
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

from sandbox.signed_urls import scrub_signed_urls

from .api import OpenSandboxAPI, OpenSandboxError

_DOCKER_TIME = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d{1,3})?\d*Z")
_ABORT_HANDLER_PANIC = "net/http: abort Handler"
_PANIC_BLOCK_END = "\x1b[0m"

LOG_TAIL_LINES = 2000
LOG_CHAR_LIMIT = 20_000
KEPT_PROJECTS = 100

logger = logging.getLogger(__name__)


def readable_log(raw: str) -> str:
    kept = []
    in_panic = False
    lines = raw.split("\n")
    for index, line in enumerate(lines):
        time, content = _split_time(line)
        record = _agent_record(content)
        # execd logs this panic whenever its caller leaves a command stream before it
        # ends, which the command reader does on purpose: the stream stays open about a
        # second after the command finishes, and waiting would add that to every command.
        if record is None and "[Recovery]" in content and "panic recovered" in content:
            in_panic = _panic_cause(lines[index + 1 :]) == _ABORT_HANDLER_PANIC
            if in_panic:
                continue
        if in_panic and record is None:
            in_panic = content != _PANIC_BLOCK_END
            continue
        if not content.strip():
            continue
        text = _agent_text(record) if record else content
        kept.append(f"{time} {text}" if time else text)
    return scrub_signed_urls("".join(f"{line}\n" for line in kept))


def _panic_cause(after_header: List[str]) -> Optional[str]:
    # execd writes the panic to stderr and its own lines to stdout, and Docker can merge
    # one of those lines in between the header and the cause.
    for line in after_header:
        _, content = _split_time(line)
        if _agent_record(content) is None:
            return content
    return None


def _agent_text(record: Dict[str, Any]) -> str:
    level = record.get("level")
    if isinstance(level, str) and level not in ("", "info", "debug"):
        return f"{level.upper()} {record['msg']}"
    return record["msg"]


def _split_time(line: str) -> Tuple[Optional[str], str]:
    stamp, _, content = line.partition(" ")
    match = _DOCKER_TIME.fullmatch(stamp)
    if match is None:
        return None, line
    return f"{match.group(1)}{match.group(2) or ''}Z", content


def _agent_record(content: str) -> Optional[Dict[str, Any]]:
    if not content.startswith("{"):
        return None
    try:
        record = json.loads(content)
    except ValueError:
        return None
    if isinstance(record, dict) and isinstance(record.get("msg"), str):
        return record
    return None


class ProjectLog(NamedTuple):
    sandbox_id: str
    earlier: str
    own: str

    @property
    def text(self) -> str:
        return self.earlier + self.own


class SandboxLogs:
    def __init__(self, api: OpenSandboxAPI):
        self._api = api
        self._kept: "OrderedDict[str, ProjectLog]" = OrderedDict()

    def kept(self, project_id: Optional[str]) -> Optional[ProjectLog]:
        return self._kept.get(project_id)

    async def read(
        self, project_id: Optional[str], open_sandbox_id: Optional[str]
    ) -> Dict[str, Any]:
        if open_sandbox_id is None:
            kept = self._kept.get(project_id)
            if kept is None:
                return {
                    "stdout": "",
                    "stderr": "No sandbox log is kept for this project",
                    "exit_code": 0,
                }
            return {"stdout": kept.text, "stderr": "", "exit_code": 0}
        try:
            log = await self._project_log(project_id, open_sandbox_id)
        except OpenSandboxError as exc:
            return {
                "stdout": "",
                "stderr": f"Could not read the sandbox log: {exc}",
                "exit_code": 1,
            }
        return {"stdout": log.text, "stderr": "", "exit_code": 0}

    async def keep_before_close(self, project_id: str, sandbox_id: str) -> None:
        """Logs and swallows any failure: an unreadable log must not stop the save."""
        try:
            log = await self._project_log(project_id, sandbox_id)
        except Exception as exc:
            logger.warning(
                "[OPENSANDBOX] log not kept project_id=%s sandbox=%s reason=%s — the project page "
                "shows only the log kept before this sandbox",
                project_id,
                sandbox_id,
                exc,
            )
            return
        self._kept[project_id] = log
        self._kept.move_to_end(project_id)
        while len(self._kept) > KEPT_PROJECTS:
            self._kept.popitem(last=False)

    async def _project_log(self, project_id: Optional[str], sandbox_id: str) -> ProjectLog:
        live = await self._api.sandbox_log(sandbox_id, tail_lines=LOG_TAIL_LINES)
        kept = self._kept.get(project_id)
        if kept is None:
            earlier = ""
        elif kept.sandbox_id == sandbox_id:
            # A failed save leaves the sandbox running and the next open reattaches to
            # it; its own log still holds everything it showed, so only the logs of the
            # sandboxes before it carry over.
            earlier = kept.earlier
        else:
            earlier = kept.text
        own = readable_log(live or "")
        own = own[max(0, len(own) - LOG_CHAR_LIMIT) :]
        room = LOG_CHAR_LIMIT - len(own)
        return ProjectLog(sandbox_id, earlier[max(0, len(earlier) - room) :], own)
