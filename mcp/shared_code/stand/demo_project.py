"""The 70-work demo project on the stand: its graph, its normative catalog and the Planning table it expects.

`oil-gas-demo-70-graph.json` is the graph an operator sends to the agent; the sibling `oil-gas-demo-70.json` gives, for
each of its works, the catalog work it stands for; `normative-catalog-demo-70.json` holds the invented norms.

The graph names are Russian and careless, the catalog names English. The Jev stand-in compares words, so for it the
catalog works are named exactly like the project works (`catalog("ru")`): the demo then proves the mechanics at its size,
not the quality of the mapping. The real Jev gets the committed catalog (`catalog("en")`).
"""

import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
SAMPLES = REPO / "mcp/shared_code/samples/oil-gas"


def _read(name: str) -> dict:
    return json.loads((SAMPLES / name).read_text(encoding="utf-8"))


def graph() -> dict:
    return _read("oil-gas-demo-70-graph.json")


def codes() -> dict[str, str]:
    """Work id -> code of the catalog work it stands for."""
    works = _read("oil-gas-demo-70.json")["works"]
    if [work["activity_id"] for work in works] != [work["id"] for work in graph()["works"]]:
        raise ValueError("the demo graph and the demo reference list different works")
    return {work["activity_id"]: work["granular_unit"]["code"] for work in works}


def catalog(language: str) -> dict:
    """The demo norms; "ru" names every catalog work like the project work that stands for it."""
    document = _read("normative-catalog-demo-70.json")
    if language == "ru":
        expected = codes()
        name_by_code = {expected[work["id"]]: work["name"] for work in graph()["works"]}
        for work in document["works"]:
            work["name"] = name_by_code[work["work_id"]]
    return document


def expected_table() -> bytes:
    """The Planning table the demo gives when every work is mapped to its own catalog work (the mapping skipped)."""
    sys.path.insert(0, str(REPO / "mcp/semantic-mapping/server/src"))
    from semantic_mapping_adapter.graph_csv import build_planning_csv
    from semantic_mapping_adapter.graph_validation import parse_project_graph, validate_project_graph
    from semantic_mapping_adapter.reference_catalog import ReferenceWork

    request = parse_project_graph(graph())
    node_by_id, _ = validate_project_graph(request)
    by_code = {work["work_id"]: ReferenceWork.model_validate(work) for work in catalog("ru")["works"]}
    expected = codes()
    return build_planning_csv(request, {key: by_code[code] for key, code in expected.items()}, node_by_id).encode("utf-8")
