"""The crew catalog at the seam the unit tests cannot reach: a file mounted into the service, named by an env variable.

The unit tests cover the selection rules, invalid catalogs and
scheduling in process; only a deployment shows that the variable, the mount and the process agree.
"""

import json

import stand
import tables

CATALOG = {
    "schema": "normative-catalog/v1",
    "catalog_id": "stand-norms",
    "version": "stand",
    # A fixed 7 days is a number the stand's default catalog does not have.
    "works": [
        {
            "work_id": "NO-NORM",
            "unit": "m3",
            "variants": [{"variant_id": "v1", "crew": {"welder": 2}, "duration": {"basis": "fixed", "days": 7}}],
        }
    ],
}


def test_durations_come_from_the_catalog_file_the_container_reads(log_dir, tmp_path):
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps(CATALOG), encoding="utf-8")
    # Both works are in the catalog's unit: a row in another unit than its norm is refused, not scaled.
    body = tables.table(("W1", "Work one", "m3", "Concrete works"), ("W2", "Work two", "m3", "Roofing works"))
    stand.s3_client().put_object(Bucket=stand.BUCKETS["inputs"], Key="catalog-good.csv", Body=body)
    with stand.running("planning", stand.planning_env(), log_dir, name="catalog", files={"PLANNING_NORMATIVE_CATALOG": path}) as service:
        reply = stand.call(
            service.url,
            "schedule_project",
            {
                "csv_url": stand.s3url("inputs", "catalog-good.csv"),
                "algorithm": "topological",
                "optimization_objective": "min_time",
            },
            timeout=240,
        )
    assert not reply.is_error, reply.text
    works = reply.structured["works"]
    assert [(w["duration_days"], [(r["name"], r["count"]) for r in w["resources"]]) for w in works] == [
        (7, [("welder", 2)])
    ] * 2
