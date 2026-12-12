"""The person's loop around `needs_review`: an unmappable work stops the chain, and fixing the input lets it through.

The agent reports the problem and stops; the person corrects the data, and the same project is sent again.
The services keep nothing between the two calls, so the answer must name the work to correct and keep the rest of the
project, and the corrected project must reach a schedule.
"""

import pytest

import stand
from scenarios import CHAIN_STANDARD_NAMES, PLANNING, project_graph

UNKNOWN_NAME = (
    "Quantum flux alignment"  # no work of the stand's catalog shares a word with it, so the Jev stand-in answers "none"
)


@pytest.fixture(scope="module")
def semantic(log_dir):
    with stand.running("semantic", stand.semantic_env(), log_dir, name="loop-semantic") as service:
        yield service


@pytest.fixture(scope="module")
def planning(log_dir):
    with stand.running("planning", stand.planning_env(), log_dir, name="loop-planning") as service:
        yield service


def _graph_with_first_work_named(name: str) -> dict:
    graph = project_graph()
    graph["works"][0] = {**graph["works"][0], "name": name}
    return graph


def test_an_unmappable_work_is_named_and_the_chain_stops(semantic):
    reply = stand.call(semantic.url, "map_project_graph", {"project": _graph_with_first_work_named(UNKNOWN_NAME)})
    assert not reply.is_error, reply.text
    body = reply.structured
    assert body["status"] == "needs_review" and body["planning_artifact"] is None
    [diagnostic] = body["result"]["diagnostics"]
    assert diagnostic["code"] == "E_GRAPH_UNMAPPED" and diagnostic["work_id"] == "W1" and diagnostic["message"]
    mapped = {entry["work_id"]: entry.get("standard_name") for entry in body["result"]["mapped_works"]}
    assert mapped == {"W1": None, "W2": CHAIN_STANDARD_NAMES["W2"]}, "the work that was fine keeps its standard"


def test_the_corrected_project_goes_through_to_a_schedule(semantic, planning):
    fixed = stand.call(semantic.url, "map_project_graph", {"project": project_graph()})
    assert not fixed.is_error, fixed.text
    assert fixed.structured["status"] == "ready" and fixed.structured["result"]["diagnostics"] == []
    schedule = stand.call(
        planning.url,
        "schedule_project",
        {"csv_url": fixed.structured["planning_artifact"]["uri"], **PLANNING},
        timeout=240,
    )
    assert not schedule.is_error, schedule.text
    assert sorted(work["id"] for work in schedule.structured["works"]) == ["W1", "W2"]
