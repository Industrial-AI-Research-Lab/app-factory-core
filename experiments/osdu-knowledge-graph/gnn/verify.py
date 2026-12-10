import argparse
import json
from dataclasses import replace
from pathlib import Path

from .graph import TARGET, Subgraph
from .model import DEFAULT_CATALOG, embed, load_model, result

REMOVED_EDGE = (
    "BELONGS_TO_WELLBORE",
    "urn:osdu-demo:WellLog:b4869cc7f168ad403a4d8938abbeeb349b78c31987ff5b9c3bd4a1595e1991eb",
    TARGET,
)


def verify(directory):
    frozen = json.loads((directory / "control-subgraph.json").read_bytes())
    graph = Subgraph.from_dict(frozen)
    if REMOVED_EDGE not in graph.edges:
        raise ValueError("Expected edge is absent from the control subgraph")
    changed = replace(graph, edges=tuple(edge for edge in graph.edges if edge != REMOVED_EDGE))
    references = json.loads((directory / "references.json").read_bytes())
    report = []
    for reference in references["references"]:
        entry, checksum, weights = load_model(directory / "catalog.json", reference["model_id"])
        output = result(graph, entry, checksum, weights, references)
        after = embed(changed, weights)
        difference = max(abs(a - b) for a, b in zip(output["vector"], after, strict=True))
        if not output["reference_passed"] or not difference > output["tolerance"]:
            raise ValueError(f"Verification failed for {entry['id']}")
        report.append({
            **output, "removed_edge": REMOVED_EDGE, "edge_ablation_max_abs_delta": difference,
        })
    if len(report) != 2 or len({item["weights_sha256"] for item in report}) != 2:
        raise ValueError("Expected two distinct checked models")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", nargs="?", type=Path, default=DEFAULT_CATALOG.parent)
    print(json.dumps(verify(parser.parse_args().directory), indent=2))
