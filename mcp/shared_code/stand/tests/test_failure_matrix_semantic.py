"""Failure matrix for Semantic: what the service answers when a dependency or the input is broken.

Every row reads: "if <dependency> is <broken like this>, the tool answers with <this code>". The promises under test:

- a failure is a structured answer (status "error" and an E_* code), never a crash or a raw exception;
- the answer comes back in bounded time even when the dependency hangs;
- no password, key or secret appears in the answer or in the service log;
- a failure is never reported as "ready": no table is handed on to Planning.

Real service image, real S3; Jev is the stand-in. Faults come from `faults.FaultProxy` and from the Jev
stand-in's control point.
"""

import time

import pytest

import limits
import stand
from conftest import project_graph
from scenario_runner import assert_failed, assert_safe, jev_control
from scenarios import failing_jev_graph, work

CALL_BUDGET_SECONDS = 90  # hangs end within ~35 s; a regression to "wait forever" is what this catches


def ask(log_dir, env, graph=None, name="matrix"):
    """Start Semantic with `env`, map one graph, return (reply, seconds, service log)."""
    with stand.running("semantic", stand.semantic_env(**env), log_dir, name=name) as service:
        started = time.monotonic()
        reply = stand.call(
            service.url, "map_project_graph", {"project": graph or project_graph()}, timeout=CALL_BUDGET_SECONDS + 30
        )
        return reply, time.monotonic() - started, service.log()


@pytest.mark.parametrize(
    "dependency,how,code,stage",
    [
        ("jev", "down", "E_GRAPH_MAPPING_FAILED", "mapping"),
        ("jev", "drops", "E_GRAPH_MAPPING_FAILED", "mapping"),
        ("jev", "hangs", "E_GRAPH_MAPPING_FAILED", "mapping"),
        ("s3", "down", "E_GRAPH_ARTIFACT_FAILED", "storage"),
        ("s3", "hangs", "E_GRAPH_ARTIFACT_FAILED", "storage"),
    ],
    ids=lambda value: str(value),
)
def test_a_dependency_that_is_down_hangs_or_drops_gives_a_retryable_structured_error(
    log_dir, dependency, how, code, stage
):
    """Jev or S3 unreachable: retryable error, the caller is not left waiting."""
    with stand.broken(dependency, how) as env:
        reply, seconds, log = ask(log_dir, env, graph=failing_jev_graph(), name=f"{dependency}-{how}")
    assert_failed(reply, code, stage, retryable=True)
    assert_safe(reply, log, seconds)
    # The service logs through a console handler that wraps long lines, so compare with whitespace collapsed.
    assert f"stage={stage} error_type=" in " ".join(log.split()), "the log must say what kind of failure it was"


@pytest.mark.parametrize(
    "name,env",
    [
        ("S3 secret key is wrong", stand.aws_env(secret="wrong-secret-xyz")),
        ("artifact bucket does not exist", {"SEMANTIC_ARTIFACT_BUCKET": "no-such-bucket"}),
    ],
    ids=["wrong-secret", "missing-bucket"],
)
def test_refused_storage_access_is_an_artifact_failure_and_nothing_is_handed_on(log_dir, name, env):
    reply, seconds, log = ask(log_dir, env, name="s3-access")
    assert_failed(reply, "E_GRAPH_ARTIFACT_FAILED", "storage", retryable=True)
    assert_safe(reply, log, seconds)


@pytest.fixture(scope="module")
def healthy(log_dir):
    with stand.running("semantic", stand.semantic_env(), log_dir, name="matrix-healthy") as service:
        yield service


@pytest.fixture
def jev_restored():
    yield
    jev_control("ok")


@pytest.mark.parametrize("mode", ["rate_limit", "not_json", "empty", "truncated", "malformed"])
def test_a_misbehaving_jev_fails_the_whole_mapping_instead_of_guessing(healthy, jev_restored, mode):
    """Server error, endless 429, not JSON, empty or cut-off body, confidence 7.5: no work is mapped on a bad answer."""
    jev_control(mode)
    reply = stand.call(healthy.url, "map_project_graph", {"project": failing_jev_graph()}, timeout=CALL_BUDGET_SECONDS)
    assert_failed(reply, "E_GRAPH_MAPPING_FAILED", "mapping", retryable=True)
    assert_safe(reply, healthy.log())


def test_fewer_jev_failures_than_the_limit_only_leave_their_works_for_review(healthy, jev_restored):
    """docs/mcp/usage.md: one failed choice leaves its work unmapped (`needs_review`); only a run of failures is Jev's failure."""
    graph = project_graph()
    assert len(graph["works"]) < limits.graph_mapping.CHOICE_FAILURE_LIMIT
    jev_control("not_json")
    reply = stand.call(healthy.url, "map_project_graph", {"project": graph}, timeout=CALL_BUDGET_SECONDS)
    body = reply.structured
    assert body["status"] == "needs_review" and body["planning_artifact"] is None and body["error"] is None
    assert {d["code"] for d in body["result"]["diagnostics"]} == {"E_GRAPH_UNMAPPED"}
    assert_safe(reply, healthy.log())


def test_an_unauthorised_jev_is_a_mapping_failure(log_dir):
    env = {"TYPESAFE_API_KEY": "not-the-key"}
    reply, seconds, log = ask(log_dir, env, graph=failing_jev_graph(), name="jev-access")
    assert_failed(reply, "E_GRAPH_MAPPING_FAILED", "mapping", retryable=True)
    assert_safe(reply, log, seconds)


def test_a_jev_slower_than_its_timeout_fails_in_bounded_time(log_dir, jev_restored):
    jev_control("slow", 8)
    graph = failing_jev_graph()
    reply, seconds, log = ask(log_dir, {"JEV_TIMEOUT_SECONDS": "2"}, graph=graph, name="jev-slow")
    assert_failed(reply, "E_GRAPH_MAPPING_FAILED", "mapping", retryable=True)
    assert seconds < 8 * len(graph["works"]), "each of the works waited at most the timeout, not the full delay"


@pytest.mark.parametrize(
    "graph,code",
    [
        (project_graph(schema_version="project-graph/v9"), "E_GRAPH_SCHEMA_INVALID"),
        (project_graph(works=[work("Foundation pouring", hierarchy_id="NOPE")]), "E_GRAPH_UNKNOWN_HIERARCHY"),
        (project_graph(works=[]), "E_GRAPH_EMPTY"),
    ],
    ids=["schema-version", "unknown-hierarchy", "no-works"],
)
def test_an_invalid_graph_is_refused_before_any_dependency_is_used(healthy, graph, code):
    """Input checks come first: the answer is the same even though every dependency is healthy."""
    reply = stand.call(healthy.url, "map_project_graph", {"project": graph})
    assert_failed(reply, code, "validation", retryable=False)


def test_a_work_with_no_counterpart_in_the_catalog_needs_review_and_no_table_is_published(healthy):
    """ "needs_review blocks the table": Planning never receives a table with an unmapped work."""
    reply = stand.call(
        healthy.url, "map_project_graph", {"project": project_graph(works=[work("Quantum flux alignment")])}
    )
    body = reply.structured
    assert body["status"] == "needs_review" and body["planning_artifact"] is None
    assert [d["code"] for d in body["result"]["diagnostics"]] == ["E_GRAPH_UNMAPPED"]


@pytest.mark.parametrize(
    "env",
    [
        {"SEMANTIC_NORMATIVE_CATALOG": ""},
        {"SEMANTIC_NORMATIVE_CATALOG": "/stand-files/missing.json"},
        {"TYPESAFE_API_KEY": ""},
        {"SEMANTIC_ARTIFACT_BUCKET": ""},
    ],
    ids=["no-catalog", "missing-catalog", "no-jev-key", "no-bucket"],
)
def test_an_empty_required_setting_closes_the_service_with_a_configuration_error(log_dir, env):
    """It starts, but every call is refused with a configuration error."""
    reply, seconds, log = ask(log_dir, env, name="config")
    assert_failed(reply, "E_GRAPH_CONFIG_INVALID", "configuration")
    assert_safe(reply, log, seconds)
