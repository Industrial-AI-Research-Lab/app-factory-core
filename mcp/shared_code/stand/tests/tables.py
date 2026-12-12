
import csv
import io
import json

STRUCTURE = '[["O1", "Concrete works", 1, 1], ["S1", "Roofing works", 2, 1]]'
HEADER = ["activity_id", "activity_name", "volume", "measurement", "structure", "edges", "granular_unit"]
_WORKS = (
    ("Foundation pouring", "m3", "Concrete works"),
    ("Concrete columns", "m3", "Concrete works"),
    ("Trench excavation", "m3", "Earthworks"),
    ("Soil compaction", "m2", "Earthworks"),
    ("Roof framing", "m2", "Roofing works"),
    ("Roof insulation", "m2", "Roofing works"),
)
CODES = {name: f"N{index}" for index, (name, _, _) in enumerate(_WORKS, 1)}
# Distinct numbers per work, so a mixed-up norm is visible in the schedule.
CATALOG = {
    "schema": "normative-catalog/v1",
    "catalog_id": "stand-norms",
    "version": "stand",
    "works": [
        {
            "work_id": CODES[name], "name": name, "unit": unit, "category": category,
            "variants": [
                {"variant_id": "v1", "crew": {"crew": 2}, "duration": {"basis": "fixed", "days": 2 + index}}
            ],
        }
        for index, (name, unit, category) in enumerate(_WORKS)
    ],
}


def table(*works) -> bytes:
    """A planning table; each work is (id, name, unit, category). A name outside the catalog gets a code without a norm."""
    out = io.StringIO()
    writer = csv.writer(out, delimiter=";", lineterminator="\n")
    writer.writerow(HEADER)
    for work_id, name, unit, category in works:
        granular = {"code": CODES.get(name, "NO-NORM"), "name": name, "measurement": unit, "category": category}
        writer.writerow([work_id, name, 10.0, unit, STRUCTURE, "[]", json.dumps(granular)])
    return out.getvalue().encode()


GOOD = table(("W1", "Foundation pouring", "m3", "Concrete works"), ("W2", "Roof insulation", "m2", "Roofing works"))
