"""Planning's two other tools: `schedule_project_file` (large projects, result in S3) and `generate_contractor`.

Real service process, real S3 protocol (RustFS). Promises under test:

* file mode returns a compact card whose size and hash match the stored object, and accepts what inline mode refuses
  (up to the file limit) while refusing one work more;
* every refusal is a tool error with one stable `E_*` code, and nothing is stored when the calculation fails;
* a generated contractor is accepted by `schedule_project` and its pool is respected;
* contractor generation reads the same inputs and fails the same way as scheduling.
"""

import hashlib
import json
import time

import pytest

import stand
from limits import planning as limits
from tables import GOOD, table

CALL = {"algorithm": "topological", "optimization_objective": "min_time"}
INLINE_MAX_ROWS, FILE_MAX_ROWS = limits.PLANNING_MAX_ROWS, limits.PLANNING_FILE_MAX_ROWS
FETCH_TIMEOUT = limits.PLANNING_FETCH_TIMEOUT_SECONDS


def many(n):
    return table(*[(f"W{i}", "Foundation pouring", "m3", "Concrete works") for i in range(n)])


OBJECTS = {
    "good.csv": GOOD,
    "no-norm.csv": table(("W1", "Quantum flux alignment", "pcs", "Physics")),
    "over-inline.csv": many(INLINE_MAX_ROWS + 1),
    "over-file.csv": many(FILE_MAX_ROWS + 1),
}


@pytest.fixture(scope="module", autouse=True)
def inputs():
    s3 = stand.s3_client()
    for key, body in OBJECTS.items():
        s3.put_object(Bucket=stand.BUCKETS["inputs"], Key=key, Body=body)


@pytest.fixture(scope="module")
def healthy(log_dir):
    with stand.running("planning", stand.planning_env(), log_dir, name="file-healthy") as service:
        yield service


def url(name):
    return stand.s3url("inputs", name)


def file_mode(service_url, name, timeout=280, **options):
    return stand.call(service_url, "schedule_project_file", {"csv_url": url(name), **CALL, **options}, timeout=timeout)


def refused(reply, code):
    assert reply.is_error and reply.code == code, f"expected {code}, got {reply.code}: {reply.text[:200]}"


def stored_objects(prefix="planning-results/"):
    listing = stand.s3_client().list_objects_v2(Bucket=stand.BUCKETS["results"], Prefix=prefix)
    return sorted(item["Key"] for item in listing.get("Contents", []))


def test_file_mode_returns_a_card_that_matches_the_stored_schedule(healthy, s3):
    reply = file_mode(healthy.url, "good.csv")
    assert not reply.is_error, reply.text
    body = reply.structured
    assert body["schema_version"] == "planning-file-result/v1" and set(body) == {
        "schema_version",
        "artifact",
        "summary",
    }
    card = body["artifact"]
    bucket, key = card["uri"][len("s3://") :].split("/", 1)
    stored = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    assert hashlib.sha256(stored).hexdigest() == card["sha256"] and len(stored) == card["size_bytes"]
    schedule = json.loads(stored)
    assert [work["id"] for work in schedule["works"]] == ["W1", "W2"] and "artifact" not in schedule
    summary = body["summary"]
    assert summary["work_count"] == card["work_count"] == 2
    assert summary["project_start_date"] == schedule["project_start_date"] and summary["algorithm"] == "topological"


def test_file_mode_accepts_what_inline_mode_refuses_and_refuses_one_past_its_own_limit(healthy):
    """One work over the inline limit is inside the file limit; one over the file limit is refused by both."""
    refused(stand.call(healthy.url, "schedule_project", {"csv_url": url("over-inline.csv"), **CALL}), "E_LIMIT_ROWS")
    reply = file_mode(healthy.url, "over-inline.csv")
    assert not reply.is_error, reply.text
    assert reply.structured["artifact"]["work_count"] == INLINE_MAX_ROWS + 1
    refused(file_mode(healthy.url, "over-file.csv"), "E_LIMIT_ROWS")


def test_a_failed_calculation_stores_nothing(healthy):
    before = stored_objects()
    refused(file_mode(healthy.url, "no-norm.csv"), "E_NORM_MISSING")
    assert stored_objects() == before


def contractor(service_url, name="good.csv", size=None, timeout=120):
    arguments = {"csv_url": url(name), **({"contractor_size": size} if size else {})}
    return stand.call(service_url, "generate_contractor", arguments, timeout=timeout)


def test_a_larger_size_gives_a_larger_pool_of_the_same_contractor(healthy):
    pools = {}
    for size in ("min", "mid", "max"):
        reply = contractor(healthy.url, size=size)
        assert not reply.is_error, reply.text
        pools[size] = reply.structured
    assert len({spec["id"] for spec in pools.values()}) == 1
    counts = [pools[size]["resources"][0]["count"] for size in ("min", "mid", "max")]
    assert counts == sorted(set(counts)), "min < mid < max"


def schedule_with(service_url, spec):
    return stand.call(
        service_url, "schedule_project", {"csv_url": url("good.csv"), **CALL, "contractors": [spec]}, timeout=200
    )


def test_a_generated_contractor_is_accepted_by_schedule_project_and_its_pool_is_respected(healthy):
    spec = contractor(healthy.url, size="mid").structured
    pool = {resource["name"]: resource["count"] for resource in spec["resources"]}
    reply = schedule_with(healthy.url, spec)
    assert not reply.is_error, reply.text
    assert [c["id"] for c in reply.structured["contractors"]] == [spec["id"]]
    for work in reply.structured["works"]:
        assert work["contractor_id"] == spec["id"]
        assert all(resource["count"] <= pool[resource["name"]] for resource in work["resources"])


def peak_usage(works, resource):
    """Peak count of `resource` held at one moment; a work holds it from its start up to, not including, its finish."""
    moments = sorted({work["start"] for work in works})
    return max(
        sum(
            item["count"]
            for work in works
            if work["start"] <= moment < work["finish"]
            for item in work["resources"]
            if item["name"] == resource
        )
        for moment in moments
    )


def test_the_smallest_generated_pool_is_never_exceeded_whatever_the_order_of_the_works(healthy):
    """The works have no dependency. A pool too small for both at once must still give a schedule, the works one after
    the other: a schedule may never exceed the pool at any moment."""
    spec = contractor(healthy.url, size="min").structured
    pool = {resource["name"]: resource["count"] for resource in spec["resources"]}
    reply = schedule_with(healthy.url, spec)
    assert not reply.is_error, reply.text
    works = reply.structured["works"]
    assert [peak_usage(works, name) <= count for name, count in pool.items()] == [True] * len(pool)


def test_a_pool_smaller_than_what_one_work_needs_is_refused_up_front(healthy):
    smallest = {"id": "tiny", "name": "Tiny", "resources": [{"name": "crew", "count": 1}]}
    refused(schedule_with(healthy.url, smallest), "E_NO_CONTRACTORS")


def test_contractor_generation_gives_up_on_a_hanging_object_store(log_dir):
    with stand.fault_proxy("s3") as proxy:
        proxy.set_mode("blackhole")
        env = stand.planning_env(**stand.aws_env(endpoint=stand.via(proxy, stand.S3_URL)))
        with stand.running("planning", env, log_dir, name="contractor-s3-hang") as service:
            started = time.monotonic()
            refused(contractor(service.url), "E_DOWNLOAD_FAILED")
    assert time.monotonic() - started < FETCH_TIMEOUT + 15
