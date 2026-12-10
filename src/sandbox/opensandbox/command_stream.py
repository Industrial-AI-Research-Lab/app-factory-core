import json
import logging
from typing import Any, AsyncIterator, Callable, Dict, List, Optional, Tuple

import httpx

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_SECONDS = 30.0
# execd sends a ping every 3 s while a command runs, so the read timeout built from
# this grace only catches a stalled stream, never a slow command.
_STREAM_GRACE_SECONDS = 30.0
_TIMED_OUT_EXIT_CODE = 124
_KILLED_EXIT_CODE = 137
# httpx raises these only before any of the request has been written.
_NOT_SENT_ERRORS = (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
# execd names the signal that killed a command only in Go's words for Linux
# signals ("signal: segmentation fault"), never by number.
_SIGNAL_NUMBERS = {
    "hangup": 1, "interrupt": 2, "quit": 3, "illegal instruction": 4,
    "trace/breakpoint trap": 5, "aborted": 6, "bus error": 7, "floating point exception": 8,
    "killed": 9, "user defined signal 1": 10, "segmentation fault": 11,
    "user defined signal 2": 12, "broken pipe": 13, "alarm clock": 14, "terminated": 15,
    "stack fault": 16, "child exited": 17, "continued": 18, "stopped (signal)": 19,
    "stopped": 20, "stopped (tty input)": 21, "stopped (tty output)": 22,
    "urgent I/O condition": 23, "CPU time limit exceeded": 24, "file size limit exceeded": 25,
    "virtual timer expired": 26, "profiling timer expired": 27, "window changed": 28,
    "I/O possible": 29, "power failure": 30, "bad system call": 31,
}


async def stream_command(
    http: httpx.AsyncClient,
    url: str,
    command: str,
    *,
    cwd: str,
    timeout_seconds: Optional[float],
    clock: Callable[[], float],
    sandbox_id: str,
    project_id: Optional[str],
) -> Dict[str, Any]:
    body: Dict[str, Any] = {"command": command, "cwd": cwd}
    read_timeout = None
    if timeout_seconds is not None and timeout_seconds > 0:
        body["timeout"] = int(timeout_seconds * 1000)
        read_timeout = timeout_seconds + _STREAM_GRACE_SECONDS
    stdout: List[str] = []
    stderr: List[str] = []
    command_id: Optional[str] = None
    never_sent = False
    sent_at = clock()
    try:
        async with http.stream(
            "POST",
            url,
            json=body,
            timeout=httpx.Timeout(REQUEST_TIMEOUT_SECONDS, read=read_timeout),
        ) as response:
            if response.status_code == 400:
                detail = error_detail(await response.aread())
                return {"stdout": "", "stderr": detail, "exit_code": 1}
            if response.status_code >= 300:
                answer = await response.aread()
                lost = f"sandbox agent answered {response.status_code}: {error_detail(answer)}"
                # The server and execd refuse only before a command runs, but the server
                # also answers 500 when it loses execd's answer to a command that started.
                if response.status_code < 500 or error_code(answer).endswith(
                    "BACKEND_CONNECTION_FAILED"
                ):
                    return refused(lost)
            else:
                async for event in stream_events(response):
                    kind = event.get("type")
                    if kind == "init":
                        command_id = str(event.get("text") or "")
                    elif kind == "stdout":
                        stdout.append(output_line(event.get("text")))
                    elif kind == "stderr":
                        stderr.append(output_line(event.get("text")))
                    elif kind == "execution_complete":
                        return completed(stdout, stderr)
                    elif kind == "error":
                        error = event.get("error") or {}
                        elapsed = clock() - sent_at
                        return failed(stdout, stderr, error, timeout_seconds, elapsed)
                lost = "command stream ended before the command finished"
    except httpx.HTTPError as exc:
        lost = f"connection to the sandbox agent failed: {exc}"
        never_sent = isinstance(exc, _NOT_SENT_ERRORS)
    if never_sent:
        outcome, result = "it was never sent", refused(lost, stdout, stderr)
    elif command_id is None:
        # execd starts a command before it answers at all, so a command whose id never
        # arrived may be running, with no id to stop it by.
        outcome = "it may be running and has no id to stop it"
        detail = f"{lost}; the command may have started and could not be stopped"
        result = {**_failure(detail, stdout, stderr), "outcome_unknown": True}
    else:
        # execd keeps running a command after its client goes away, so a retry
        # would run it a second time next to the first.
        failure = await _stop(http, url, command_id)
        if failure is None:
            outcome = "stopped it"
            detail = f"{lost}; the command was stopped and may have made partial changes"
            # An infra failure, since the platform killed it, but not "unavailable":
            # that would tell the agent the command never ran.
            result = {**_failure(detail, stdout, stderr), "error_type": "connection_error"}
        elif await _has_ended(http, url, command_id):
            outcome = "it had already ended"
            detail = f"{lost}; the command had already ended, but any later output was lost"
            result = {**_failure(detail, stdout, stderr), "error_type": "connection_error"}
        else:
            outcome = f"could not stop it ({failure}) or confirm it ended; it may still be running"
            detail = (
                f"{lost}; could not stop the command ({failure}) or confirm it ended, "
                "so it may still be running"
            )
            result = {**_failure(detail, stdout, stderr), "outcome_unknown": True}
    logger.warning(
        "[OPENSANDBOX] command result lost project_id=%s sandbox=%s command=%s reason=%s — %s",
        project_id,
        sandbox_id,
        command_id,
        lost,
        outcome,
    )
    return result


async def _stop(http: httpx.AsyncClient, url: str, command_id: str) -> Optional[str]:
    """None once execd has stopped the command, otherwise why it could not."""
    try:
        response = await http.delete(url, params={"id": command_id})
    except httpx.HTTPError as exc:
        return str(exc) or type(exc).__name__
    if response.status_code >= 300:
        return f"sandbox agent answered {response.status_code}: {error_detail(response.content)}"
    return None


async def _has_ended(http: httpx.AsyncClient, url: str, command_id: str) -> bool:
    # A failed stop alone cannot tell: execd refuses to stop a command that has ended,
    # but the server also fails a stop that never reached execd. The id check rejects
    # an answer from another sandbox that has taken over this one's old port.
    try:
        response = await http.get(f"{url}/status/{command_id}")
        status = response.json()
    except (httpx.HTTPError, ValueError):
        return False
    return (
        response.status_code == 200
        and isinstance(status, dict)
        and status.get("id") == command_id
        and status.get("running") is False
    )


async def stream_events(response: httpx.Response) -> AsyncIterator[Dict[str, Any]]:
    async for raw in _lines(response):
        line = raw.strip()
        if line.startswith("data:"):
            line = line[len("data:"):].strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except ValueError:
            logger.warning("[OPENSANDBOX] skipped unparseable stream line: %.200s", line)
            continue
        if isinstance(event, dict):
            yield event


async def _lines(response: httpx.Response) -> AsyncIterator[str]:
    # Not aiter_lines(): it also breaks at U+0085, which execd's JSON encoder leaves
    # raw inside output text, while a raw "\n" only ever comes between execd's events.
    pending: List[str] = []
    async for text in response.aiter_text():
        *ended, rest = text.split("\n")
        if ended:
            ended[0] = "".join(pending) + ended[0]
            pending = []
        for line in ended:
            yield line
        pending.append(rest)
    yield "".join(pending)


def output_line(text: Any) -> str:
    # execd sends each output line without its line break, and an empty line as a
    # bare "\n", so the break has to be put back to rebuild what the command printed.
    line = str(text or "")
    return line if line == "\n" else line + "\n"


def completed(stdout: List[str], stderr: List[str]) -> Dict[str, Any]:
    return {"stdout": "".join(stdout), "stderr": "".join(stderr), "exit_code": 0}


def failed(
    stdout: List[str],
    stderr: List[str],
    error: Dict[str, Any],
    timeout_seconds: Optional[float],
    elapsed_seconds: float,
) -> Dict[str, Any]:
    value = str(error.get("evalue") or "")
    try:
        exit_code = int(value)
    except ValueError:
        return refused(value or "sandbox agent could not start the command", stdout, stderr)
    err = "".join(stderr)
    # execd's own deadline kill reads exactly like an out-of-memory kill (-1,
    # "signal: killed"), but that deadline starts only once our request arrives, so
    # a death before the timeout has passed since we sent it was something else.
    if exit_code == -1 and timeout_seconds is not None and 0 < timeout_seconds <= elapsed_seconds:
        exit_code = _TIMED_OUT_EXIT_CODE
        err = _append_line(err, f"command timed out after {timeout_seconds:g}s and was stopped")
    elif exit_code == -1:
        exit_code, line = _signal_death(error.get("traceback"))
        err = _append_line(err, line)
    return {"stdout": "".join(stdout), "stderr": err, "exit_code": exit_code}


def refused(
    detail: str,
    stdout: Optional[List[str]] = None,
    stderr: Optional[List[str]] = None,
) -> Dict[str, Any]:
    return {**_failure(detail, stdout, stderr), "error_type": "unavailable"}


def error_detail(body: bytes) -> str:
    text = body.decode("utf-8", errors="replace").strip()
    try:
        parsed = json.loads(text)
    except ValueError:
        return text[:500]
    if isinstance(parsed, dict) and parsed.get("message"):
        return str(parsed["message"])
    return text[:500]


def error_code(body: bytes) -> str:
    try:
        parsed = json.loads(body)
    except ValueError:
        return ""
    return str(parsed.get("code") or "") if isinstance(parsed, dict) else ""


def _failure(
    detail: str, stdout: Optional[List[str]], stderr: Optional[List[str]]
) -> Dict[str, Any]:
    return {
        "stdout": "".join(stdout or []),
        "stderr": _append_line("".join(stderr or []), detail),
        "exit_code": 1,
    }


def _signal_death(traceback: Any) -> Tuple[int, str]:
    for line in "\n".join(map(str, traceback or [])).splitlines():
        if line.startswith("signal: "):
            number = _SIGNAL_NUMBERS.get(line[len("signal: "):].removesuffix(" (core dumped)"))
            return (128 + number if number else _KILLED_EXIT_CODE), line
    return _KILLED_EXIT_CODE, "command was killed by a signal"


def _append_line(text: str, line: str) -> str:
    if not text:
        return line
    return text.rstrip("\n") + "\n" + line
