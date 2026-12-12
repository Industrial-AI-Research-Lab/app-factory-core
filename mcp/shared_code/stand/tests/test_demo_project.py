"""The 70-work demo project (mcp/shared_code/samples/oil-gas/oil-gas-demo-70-graph.json) through the services, at its real size.

Unlike the two-work graphs of the unit tests and test_chain.py, this is a realistic project (50 to 100 works, hierarchy
and dependencies), with its own catalog.

Two halves, because the stand cannot do more than that:

* Semantic maps all 70 works. Which catalog work each gets is not judged (the Jev stand-in compares words). Checked:
  every work is accounted for, every diagnostic names a real work, and a diagnostic blocks the table.
* Planning schedules the table the demo expects, with the mapping skipped, and the result is checked as a schedule.
"""

import hashlib
import json

import pytest

import demo_project
import stand

GRAPH = demo_project.graph()
WORK_IDS = [work["id"] for work in GRAPH["works"]]
DIAGNOSTIC_CODES = {"E_GRAPH_UNMAPPED", "E_GRAPH_AMBIGUOUS"}
TABLE_KEY = "demo-70/planning.csv"


@pytest.fixture(scope="module")
def catalog(tmp_path_factory):
    path = tmp_path_factory.mktemp("demo") / "catalog.json"
    path.write_text(json.dumps(demo_project.catalog("ru")), encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def mapped(catalog, log_dir):
    files = {"SEMANTIC_NORMATIVE_CATALOG": catalog}
    with stand.running("semantic", stand.semantic_env(), log_dir, name="demo-map", files=files) as service:
        reply = stand.call(service.url, "map_project_graph", {"project": GRAPH}, timeout=300)
    assert not reply.is_error, reply.text
    return reply.structured


def test_the_demo_has_a_realistic_size():
    assert 50 <= len(WORK_IDS) <= 100 and len(GRAPH["hierarchy"]) > 3
    assert (
        sum(len(work.get("edges", [])) for work in GRAPH["works"]) > len(WORK_IDS) // 2
    ), "the dependencies are the point of the example"


def test_semantic_accounts_for_every_work_and_every_diagnostic_names_a_real_one(mapped):
    assert mapped["status"] in ("ready", "needs_review") and mapped["error"] is None
    assert [entry["work_id"] for entry in mapped["result"]["mapped_works"]] == WORK_IDS
    for diagnostic in mapped["result"]["diagnostics"]:
        assert diagnostic["code"] in DIAGNOSTIC_CODES
        assert diagnostic["work_id"] in WORK_IDS, diagnostic


def test_a_table_is_handed_on_exactly_when_nothing_needs_review(mapped, s3):
    diagnostics = mapped["result"]["diagnostics"]
    assert mapped["graph_artifact"] is not None, "the mapped graph is stored either way, for the reviewer"
    if diagnostics:
        assert mapped["status"] == "needs_review" and mapped["planning_artifact"] is None
        return
    table = mapped["planning_artifact"]
    bucket, key = table["uri"][len("s3://") :].split("/", 1)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(body).hexdigest() == table["sha256"] and table["work_count"] == len(WORK_IDS)


@pytest.fixture(scope="module")
def schedule(catalog, log_dir):
    stand.s3_client().put_object(Bucket=stand.BUCKETS["artifacts"], Key=TABLE_KEY, Body=demo_project.expected_table())
    files = {"PLANNING_NORMATIVE_CATALOG": catalog}
    with stand.running("planning", stand.planning_env(), log_dir, name="demo-plan", files=files) as service:
        reply = stand.call(
            service.url,
            "schedule_project",
            {"csv_url": stand.s3url("artifacts", TABLE_KEY), "algorithm": "heft", "optimization_objective": "min_time"},
            timeout=600,
        )
    assert not reply.is_error, reply.text
    return reply.structured


def test_planning_schedules_all_the_works_and_all_the_dependencies(schedule):
    assert schedule["schema_version"] == "1.1"
    assert sorted(work["id"] for work in schedule["works"]) == sorted(WORK_IDS)
    expected_edges = sum(len(work.get("edges", [])) for work in GRAPH["works"])
    assert len(schedule["edges"]) == expected_edges


def test_no_finish_to_start_dependency_is_violated_and_the_project_lasts_months_not_decades(schedule):
    by_id = {work["id"]: work for work in schedule["works"]}
    broken = [
        (e["predecessor_id"], e["successor_id"])
        for e in schedule["edges"]
        if e["connection_type"] == "FS" and by_id[e["successor_id"]]["start"] < by_id[e["predecessor_id"]]["finish"]
    ]
    assert broken == []
    start, end = schedule["project_start_date"], schedule["project_end_date"]
    assert start < end and int(end[:4]) - int(start[:4]) <= 5, f"{start} -> {end}: the demo durations are not plausible"


def test_the_stored_schedule_matches_its_card(schedule, s3):
    card = schedule["artifact"]
    bucket, key = card["uri"][len("s3://") :].split("/", 1)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(body).hexdigest() == card["sha256"] and card["work_count"] == len(WORK_IDS)
