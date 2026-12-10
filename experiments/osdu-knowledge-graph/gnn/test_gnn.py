import json
import tempfile
import unittest
from pathlib import Path

from .graph import Subgraph, TARGET, canonical, digest
from .model import DEFAULT_CATALOG, load_model, result
from .train import train
from .verify import verify


class GnnTest(unittest.TestCase):
    def test_both_references_and_explicit_edge_ablation(self):
        entries = verify(DEFAULT_CATALOG.parent)
        self.assertEqual([(r["node_count"], r["edge_count"]) for r in entries], [(4, 3)] * 2)
        self.assertEqual(len({r["subgraph_sha256"] for r in entries}), 1)

    def test_subgraph_is_independent_of_row_order(self):
        rows = [
            {"id": TARGET, "label": "Wellbore", "edge": ""},
            {"id": "well", "label": "Well", "edge": "BELONGS_TO_WELL"},
            {"id": "log", "label": "WellLog", "edge": "BELONGS_TO_WELLBORE"},
        ]
        self.assertEqual(Subgraph.from_rows(TARGET, rows), Subgraph.from_rows(TARGET, rows[::-1]))

    def test_subgraph_limits_and_missing_center(self):
        center = {"id": TARGET, "label": "Wellbore", "edge": ""}
        logs = [{"id": str(i), "label": "WellLog", "edge": "BELONGS_TO_WELLBORE"}
                for i in range(65)]
        self.assertEqual(len(Subgraph.from_rows(TARGET, [center, *logs[:-1]]).edges), 64)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            Subgraph.from_rows(TARGET, [center, *logs])
        with self.assertRaisesRegex(ValueError, "not found"):
            Subgraph.from_rows(TARGET, [])
        with self.assertRaisesRegex(ValueError, "exactly one"):
            Subgraph.from_rows(TARGET, [center, center])

    def test_control_graph_drift_is_an_error(self):
        entry, sha, weights = load_model(DEFAULT_CATALOG, "volve-gnn-568")
        references = json.loads(DEFAULT_CATALOG.with_name("references.json").read_bytes())
        graph = Subgraph(TARGET, ((TARGET, "Wellbore"),), ())
        with self.assertRaisesRegex(ValueError, "Control subgraph SHA-256 mismatch"):
            result(graph, entry, sha, weights, references)

    def test_third_model_is_loaded_from_catalog_and_wrong_checksum_is_rejected(self):
        graph = Subgraph(TARGET, ((TARGET, "Wellbore"),), ())
        data = canonical(train([graph], seed=570))
        entry = {"id": "third", "version": "2", "path": "third.json", "sha256": digest(data)}
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            catalog = directory / "catalog.json"
            weights_path = directory / entry["path"]
            weights_path.write_bytes(data)
            catalog.write_bytes(canonical({"models": [entry]}))
            selected, checksum, weights = load_model(catalog, "third")
            output = result(graph, selected, checksum, weights, {"references": []})
            self.assertEqual((output["model_id"], output["model_version"]), ("third", "2"))
            self.assertEqual(output["weights_sha256"], digest(data))
            self.assertIsNone(output["reference_passed"])
            with self.assertRaisesRegex(ValueError, "Unknown model_id"):
                load_model(catalog, "missing")
            weights_path.write_bytes(data + b" ")
            with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
                load_model(catalog, "third")
