"""The whole delivery chain on the stand: project graph -> Semantic -> S3 table -> Planning -> S3 schedule.

Real service processes, MCP over streamable-http, S3 (RustFS). Jev is a stand-in shaped after
recorded answers. Proves the services are wired and hand data over as documented, not speed or estimate quality.
"""

import hashlib
import json

import pytest

import scenarios
import stand

CHAIN = scenarios.CHAIN  # the scenario from scenarios.py


@pytest.fixture(scope="module")
def semantic(log_dir):
    with stand.running("semantic", stand.semantic_env(), log_dir, name="healthy") as service:
        yield service


@pytest.fixture(scope="module")
def planning(log_dir):
    with stand.running("planning", stand.planning_env(), log_dir, name="healthy") as service:
        yield service


def test_services_announce_the_tools_of_their_smoke_script(semantic, planning):
    """The smoke script is what an operator runs after a deployment; it must expect what the running service offers."""
    for service, directory in ((semantic, "semantic-mapping"), (planning, "planning")):
        assert stand.list_tools(service.url) == sorted(stand.expected_tools(directory))


@pytest.fixture(scope="module")
def mapped(semantic):
    """Semantic's answer for the scenario's graph."""
    reply = stand.call(semantic.url, CHAIN.tool, {"project": CHAIN.arguments["project"]})
    assert not reply.is_error, reply.text
    return reply.structured


def test_semantic_maps_every_work_and_publishes_a_planning_table(mapped):
    assert mapped["status"] == "ready" and mapped["error"] is None and mapped["result"]["diagnostics"] == []
    names = {work["work_id"]: work["standard_name"] for work in mapped["result"]["mapped_works"]}
    assert names == scenarios.CHAIN_STANDARD_NAMES
    table = mapped["planning_artifact"]
    assert table["uri"].startswith(stand.s3url("artifacts", "semantic-mapping/")) and table["format"] == "csv"


def test_the_published_table_matches_the_card_semantic_returned(mapped, s3):
    table = mapped["planning_artifact"]
    bucket, key = table["uri"][len("s3://") :].split("/", 1)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(body).hexdigest() == table["sha256"] and len(body) == table["size_bytes"]
    assert body.decode().splitlines()[0] == "activity_id;activity_name;volume;measurement;structure;edges;granular_unit"


@pytest.fixture(scope="module")
def schedule(planning, mapped):
    reply = stand.call(
        planning.url,
        "schedule_project",
        {"csv_url": mapped["planning_artifact"]["uri"], **CHAIN.arguments["planning"]},
        timeout=240,
    )
    assert not reply.is_error, reply.text
    return reply.structured


def test_planning_schedules_both_works_in_dependency_order(schedule):
    assert schedule["schema_version"] == "1.1"
    works = {work["id"]: work for work in schedule["works"]}
    assert set(works) == {"W1", "W2"}
    assert schedule["edges"] == [{"predecessor_id": "W1", "successor_id": "W2", "connection_type": "FS", "lag": 0}]
    assert works["W2"]["start"] >= works["W1"]["finish"], "finish-to-start dependency must be honoured"
    assert schedule["warnings"] == []


def test_planning_stores_the_schedule_and_the_card_matches_the_stored_bytes(schedule, s3):
    card = schedule["artifact"]
    bucket, key = card["uri"][len("s3://") :].split("/", 1)
    assert bucket == stand.BUCKETS["results"] and key.startswith("planning-results/")
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(body).hexdigest() == card["sha256"] and len(body) == card["size_bytes"]
    stored = json.loads(body)
    assert stored["schema_version"] == "1.1" and "artifact" not in stored and len(stored["works"]) == card["work_count"]


def test_no_secret_reaches_a_reply_or_a_log(mapped, schedule, semantic, planning):
    everything = json.dumps(mapped) + json.dumps(schedule) + semantic.log() + planning.log()
    assert [secret for secret in stand.SECRETS if secret in everything] == []


def test_semantic_maps_every_work_in_chat_choice_mode(log_dir):
    with stand.running("semantic", stand.semantic_chat_env(), log_dir, name="healthy-chat") as service:
        reply = stand.call(service.url, CHAIN.tool, {"project": CHAIN.arguments["project"]})
        log_text = service.log()
    assert not reply.is_error, reply.text
    body = reply.structured
    assert body["status"] == "ready" and body["error"] is None and body["result"]["diagnostics"] == []
    names = {work["work_id"]: work["standard_name"] for work in body["result"]["mapped_works"]}
    assert names == scenarios.CHAIN_STANDARD_NAMES
    metadata = body["result"]["mapping_metadata"]
    assert metadata["selection_model"] == "stand-chat" and metadata["model_identifier_is_mutable"] is True
    assert [secret for secret in stand.SECRETS if secret in json.dumps(body) + log_text] == []
