"""Runs a scenario from `scenarios.py` against the stand and checks the answer is the promised one.

A failure must be a structured answer with one stable code, come back in bounded time, and carry no password or key
in the answer or the log; it is never reported as "ready". The failure matrices share these assertions.
"""

import contextlib
import json
import time
import urllib.request
from dataclasses import dataclass

import stand
import tables
from scenarios import Scenario

WRONG_SECRET = ("wrong-secret-xyz", "wrong-password-xyz")
SEMANTIC_TOOLS = ("map_project_graph",)


@dataclass
class Outcome:
    reply: stand.Reply
    seconds: float
    log: str


def jev_control(mode: str, delay: float = 0.0) -> None:
    request = urllib.request.Request(
        f"{stand.T.jev.base_url}/_control", method="POST", data=json.dumps({"mode": mode, "delay": delay}).encode()
    )
    urllib.request.urlopen(request, timeout=5).read()


@contextlib.contextmanager
def _jev_server_error():
    jev_control("http500")
    try:
        yield {}
    finally:
        jev_control("ok")


# How each fault of scenarios.FAULTS is made: a context manager that yields the environment overrides for the service.
APPLIERS = {
    ("jev", "http500"): _jev_server_error,
}


@contextlib.contextmanager
def applied(fault):
    """Break one dependency; yield the environment overrides that make the service meet the break."""
    if fault is None:
        yield {}
    else:
        with APPLIERS[(fault.dependency, fault.how)]() as overrides:
            yield overrides


def _arguments(scenario: Scenario) -> dict:
    arguments = dict(scenario.arguments)
    if "csv" in arguments:  # a Planning table, kept in S3 by the stand
        bucket, key = arguments.pop("csv").split("/", 1)
        stand.s3_client().put_object(Bucket=stand.BUCKETS[bucket], Key=key, Body=tables.GOOD)
        arguments["csv_url"] = stand.s3url(bucket, key)
    return arguments


def run(scenario: Scenario, log_dir) -> Outcome:
    service = "semantic" if scenario.tool in SEMANTIC_TOOLS else "planning"
    environment = stand.semantic_env if service == "semantic" else stand.planning_env
    arguments = _arguments(scenario)
    with applied(scenario.fault) as overrides:
        with stand.running(service, environment(**overrides), log_dir, name=scenario.id) as running:
            started = time.monotonic()
            reply = stand.call(running.url, scenario.tool, arguments, timeout=scenario.expect.max_seconds + 30)
            return Outcome(reply, time.monotonic() - started, running.log())


def assert_safe(reply, log, seconds=0.0, limit=90.0):
    assert seconds < limit, "the call must not wait forever on a dependency"
    everything = reply.text + (json.dumps(reply.structured) if reply.structured else "") + log
    assert [secret for secret in (*stand.SECRETS, *WRONG_SECRET) if secret in everything] == []
    assert "Traceback" not in reply.text


def assert_failed(reply, code, stage=None, retryable=None):
    """Semantic: a failure is an answer of the tool (status "error"), not a protocol error."""
    assert not reply.is_error, "a failure is an answer of the tool, not a protocol error"
    structured = reply.structured
    assert structured["status"] == "error" and structured["error"]["code"] == code
    assert structured["result"] is structured["graph_artifact"] is structured["planning_artifact"] is None
    if stage:
        assert structured["error"]["stage"] == stage
    if retryable is not None:
        assert structured["error"]["retryable"] is retryable


def refused(reply, code):
    """Planning: a refusal is a tool error carrying one stable code."""
    assert reply.is_error and reply.code == code, f"expected {code}, got {reply.code}: {reply.text[:200]}"
    assert "Traceback" not in reply.text


def no_leak(reply, log):
    assert [part for part in (*stand.SECRETS, *WRONG_SECRET) if part in reply.text + log] == []


def verify(scenario: Scenario, outcome: Outcome) -> None:
    expect = scenario.expect
    if scenario.tool in SEMANTIC_TOOLS:
        assert_failed(outcome.reply, expect.code, expect.stage, expect.retryable)
        assert_safe(outcome.reply, outcome.log, outcome.seconds, expect.max_seconds)
    else:
        refused(outcome.reply, expect.code)
        no_leak(outcome.reply, outcome.log)
        assert outcome.seconds < expect.max_seconds, "the call must not wait forever on a dependency"
    if expect.log:
        # The service logs through a console handler that wraps long lines, so compare with whitespace collapsed.
        assert expect.log in " ".join(outcome.log.split()), "the log must say what kind of failure it was"
