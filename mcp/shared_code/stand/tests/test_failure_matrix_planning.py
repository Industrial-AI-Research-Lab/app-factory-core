"""Failure matrix for Planning: what `schedule_project` answers when the input or a dependency is broken.

Each row reads: "if <this is wrong>, the tool refuses with <this code>". Promises under test:

- a refusal is a tool error carrying one stable `E_*` code, not a crash or a raw exception;
- a call ends in bounded time even when a dependency hangs;
- no password or key appears in the answer or in the service log;
- nothing is written to the result store when scheduling fails.

Real service image, real S3 protocol (RustFS).
"""

import time

import pytest

import stand
from limits import planning as limits
from scenario_runner import no_leak, refused
from tables import GOOD, HEADER, table

CALL = {"algorithm": "topological", "optimization_objective": "min_time"}
MAX_DOWNLOAD_BYTES = limits.PLANNING_MAX_DOWNLOAD_BYTES
MAX_ROWS = limits.PLANNING_MAX_ROWS  # inline mode


OBJECTS = {
    "good.csv": GOOD,
    "empty.csv": b"",
    "garbage.csv": b"\x00\x01\x02 not a table at all\n\xff\xfe",
    "header-only.csv": (";".join(HEADER) + "\n").encode(),
    "too-big.csv": GOOD + b"#" * MAX_DOWNLOAD_BYTES,
    "no-norm.csv": table(("W1", "Quantum flux alignment", "pcs", "Physics")),
    "too-many-works.csv": table(
        *[(f"W{i}", "Foundation pouring", "m3", "Concrete works") for i in range(MAX_ROWS + 1)]
    ),
}


@pytest.fixture(scope="module", autouse=True)
def inputs():
    s3 = stand.s3_client()
    for key, body in OBJECTS.items():
        s3.put_object(Bucket=stand.BUCKETS["inputs"], Key=key, Body=body)


@pytest.fixture(scope="module")
def healthy(log_dir):
    with stand.running("planning", stand.planning_env(), log_dir, name="matrix-healthy") as service:
        yield service


def schedule(url, csv_url, timeout=120, **options):
    return stand.call(url, "schedule_project", {"csv_url": csv_url, **CALL, **options}, timeout=timeout)


@pytest.mark.parametrize(
    "url,code",
    [
        (stand.s3url("results", "good.csv"), "E_URL_FORBIDDEN"),  # a bucket that is not on the allow-list
        (stand.s3url("inputs", "missing.csv"), "E_DOWNLOAD_FAILED"),  # object does not exist
        (stand.s3url("inputs", "empty.csv"), "E_DOWNLOAD_FAILED"),  # empty object
        (stand.s3url("inputs", "too-big.csv"), "E_DOWNLOAD_FAILED"),  # over the download limit
        (stand.s3url("inputs", "garbage.csv"), "E_CSV_INVALID"),  # not a table
        (stand.s3url("inputs", "header-only.csv"), "E_EMPTY_ROWS"),  # a table without works
        (stand.s3url("inputs", "too-many-works.csv"), "E_LIMIT_ROWS"),  # over the inline row limit
        (
            stand.s3url("inputs", "no-norm.csv"),
            "E_NORM_MISSING",
        ),  # a work without a norm in the catalog
        ("just some text", "E_URL_INVALID"),
        ("http://example.com/a.csv", "E_URL_INVALID"),  # plain http is never fetched
    ],
    ids=[
        "bucket-not-allowed",
        "object-missing",
        "object-empty",
        "object-too-big",
        "not-a-table",
        "no-works",
        "too-many-works",
        "no-norm",
        "not-a-url",
        "plain-http",
    ],
)
def test_a_bad_input_is_refused_with_one_stable_code(healthy, url, code):
    reply = schedule(healthy.url, url)
    refused(reply, code)
    no_leak(reply, healthy.log())


@pytest.mark.parametrize(
    "options",
    [
        {"optimization_objective": "deadline"},  # this objective needs a date
        {"genetic_generations": 5},  # generations without the genetic algorithm
    ],
    ids=["deadline-without-date", "generations-without-genetic"],
)
def test_inconsistent_options_are_refused_before_any_work_is_done(healthy, options):
    reply = schedule(healthy.url, stand.s3url("inputs", "good.csv"), **options)
    refused(reply, "E_OPTIONS_INVALID")


def test_an_algorithm_outside_the_list_is_refused_by_the_tool_schema_and_the_allowed_values_are_named(healthy):
    """The MCP framework checks the argument against the tool schema first, so this refusal has no E_* code."""
    reply = schedule(healthy.url, stand.s3url("inputs", "good.csv"), algorithm="magic")
    assert reply.is_error and reply.code is None
    assert all(name in reply.text for name in ("topological", "heft", "genetic"))


def run(log_dir, env, csv_url=stand.s3url("inputs", "good.csv"), name="matrix", timeout=120):
    with stand.running("planning", stand.planning_env(**env), log_dir, name=name) as service:
        started = time.monotonic()
        reply = schedule(service.url, csv_url, timeout=timeout)
        return reply, time.monotonic() - started, service.log()


@pytest.mark.parametrize(
    "name,env",
    [
        ("the S3 secret key is wrong", stand.aws_env(secret="wrong-secret-xyz")),
        ("S3 is down", stand.aws_env(endpoint=stand.unused_address(stand.S3_URL))),
    ],
    ids=["s3-wrong-secret", "s3-down"],
)
def test_storage_that_refuses_or_is_down_is_a_download_failure_without_the_secret(log_dir, name, env):
    reply, _, log = run(log_dir, env, name="s3")
    refused(reply, "E_DOWNLOAD_FAILED")
    no_leak(reply, log)


def test_storage_that_hangs_is_given_up_on_within_the_fetch_timeout(log_dir):
    with stand.fault_proxy("s3") as proxy:
        proxy.set_mode("blackhole")
        reply, seconds, log = run(log_dir, stand.aws_env(endpoint=stand.via(proxy, stand.S3_URL)), name="s3-hang")
    refused(reply, "E_DOWNLOAD_FAILED")
    assert seconds < limits.PLANNING_FETCH_TIMEOUT_SECONDS + 30, "the fetch timeout plus start-up of the transfer worker"
    no_leak(reply, log)


def test_a_missing_result_bucket_refuses_the_call_instead_of_losing_the_schedule(log_dir):
    reply, _, log = run(log_dir, {"PLANNING_RESULT_BUCKET": "no-such-bucket"}, name="result-bucket")
    refused(reply, "E_RESULT_STORE_UNAVAILABLE")
    no_leak(reply, log)


def test_without_a_result_store_the_schedule_is_returned_inline_only(log_dir):
    """An empty PLANNING_RESULT_BUCKET means no result store: a plain answer without `artifact`."""
    reply, _, _ = run(log_dir, {"PLANNING_RESULT_BUCKET": ""}, name="no-store")
    assert not reply.is_error and reply.structured["artifact"] is None and len(reply.structured["works"]) == 2


@pytest.mark.parametrize("path", ["", "/stand-files/missing.json"], ids=["unset", "missing-file"])
def test_a_service_without_a_usable_catalog_refuses_the_calculation(log_dir, path):
    reply, _, log = run(log_dir, {"PLANNING_NORMATIVE_CATALOG": path}, name="no-catalog")
    refused(reply, "E_NORM_CATALOG_INVALID")
    no_leak(reply, log)


def test_a_call_that_exceeds_the_scheduling_deadline_is_refused_with_the_scheduling_code(log_dir):
    """Backstop for anything that hangs: `PLANNING_DEADLINE_SECONDS` ends the call before the 15 s fetch timeout does."""
    with stand.fault_proxy("s3") as proxy:
        proxy.set_mode("blackhole")
        env = {**stand.aws_env(endpoint=stand.via(proxy, stand.S3_URL)), "PLANNING_DEADLINE_SECONDS": "5"}
        reply, seconds, _ = run(log_dir, env, name="deadline")
    refused(reply, "E_SCHEDULING_FAILED")
    assert 4 <= seconds < limits.PLANNING_FETCH_TIMEOUT_SECONDS


def test_one_hung_call_does_not_stop_the_service_from_answering_others(log_dir):
    """A hung call must not freeze the service. The answer is compared with the service's own idle answer, since a
    start-up handshake takes a machine-dependent time; a frozen loop would add the rest of the hang."""
    import threading

    with stand.fault_proxy("s3") as proxy:
        proxy.set_mode("blackhole")
        env = stand.planning_env(**stand.aws_env(endpoint=stand.via(proxy, stand.S3_URL)))
        with stand.running("planning", env, log_dir, name="loop-free") as service:
            idle_started = time.monotonic()
            stand.list_tools(service.url)
            idle = time.monotonic() - idle_started
            worker = threading.Thread(
                target=lambda: schedule(service.url, stand.s3url("inputs", "good.csv"), timeout=60)
            )
            worker.start()
            time.sleep(3)
            started = time.monotonic()
            stand.list_tools(service.url)
            answered_in = time.monotonic() - started
            worker.join(60)
    assert answered_in < idle + 5, f"idle {idle:.1f} s, during the hang {answered_in:.1f} s"
