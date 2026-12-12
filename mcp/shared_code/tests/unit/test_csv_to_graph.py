"""Works-table rows become a project graph without inventing a hierarchy."""

import runpy
from pathlib import Path

import pytest

SAMPLE = Path(__file__).resolve().parents[2] / "samples" / "oil-gas" / "csv_to_graph.py"
rows_to_graph = runpy.run_path(str(SAMPLE))["rows_to_graph"]
ROW = {"activity_id": "W1", "activity_name": "x", "volume": 1.0, "measurement": "m", "edges": [["W0", "FS", 0]]}


def test_the_structure_becomes_the_hierarchy_and_the_edges_are_kept():
    graph = rows_to_graph([{**ROW, "structure": [["A", "Field", 1, 1], ["B", "Pump", 2, 3]]}])
    assert graph["hierarchy"] == [
        {"id": "A", "name": "Field", "level": 1},
        {"id": "B", "name": "Pump", "level": 2, "parent_id": "A", "priority": 3},
    ]
    assert graph["works"] == [
        {"id": "W1", "name": "x", "volume": 1.0, "measurement": "m", "hierarchy_id": "B", "edges": [["W0", "FS", 0]]}
    ]


def test_a_row_without_structure_is_refused_not_given_an_invented_node():
    with pytest.raises(ValueError, match="structure"):
        rows_to_graph([{**ROW, "structure": []}])


def test_a_node_described_differently_in_two_rows_is_refused():
    rows = [{**ROW, "structure": [["A", name, 1, 1]]} for name in ("one", "two")]
    with pytest.raises(ValueError, match="differently"):
        rows_to_graph(rows)
