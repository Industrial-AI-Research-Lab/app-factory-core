import json
import math
from pathlib import Path

from .graph import digest, message_inputs

ARCHITECTURE = "volve-relational-sum-v1"
DIMENSION = 3
CHANNELS = ("self", "well", "log")
DEFAULT_CATALOG = Path(__file__).resolve().parent / "models" / "catalog.json"


def _vector(value):
    return (isinstance(value, list) and len(value) == DIMENSION
            and all(type(x) in (int, float) and math.isfinite(x) for x in value))


def load_model(catalog_path, model_id):
    catalog = json.loads(catalog_path.read_bytes())
    matches = [entry for entry in catalog["models"] if entry["id"] == model_id]
    if not matches:
        raise ValueError(f"Unknown model_id: {model_id}")
    if len(matches) != 1:
        raise ValueError(f"Duplicate model_id: {model_id}")
    entry = matches[0]
    path = (catalog_path.parent / entry["path"]).resolve()
    if not path.is_relative_to(catalog_path.parent.resolve()):
        raise ValueError(f"Weights must reside in the catalog directory: {model_id}")
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise ValueError(f"Cannot read weights for {model_id}") from exc
    actual = digest(data)
    if actual != entry["sha256"]:
        raise ValueError(f"Weights SHA-256 mismatch for {model_id}: got {actual}")
    weights = json.loads(data)
    if (not isinstance(weights, dict)
            or weights.get("architecture") != ARCHITECTURE
            or not _vector(weights.get("bias"))
            or any(not isinstance(weights.get(channel), list)
                   or len(weights[channel]) != DIMENSION
                   or not all(_vector(row) for row in weights[channel])
                   for channel in CHANNELS)):
        raise ValueError(f"Incompatible weights for {model_id}")
    return entry, actual, weights


def forward(messages, weights):
    return [
        math.tanh(math.fsum(
            [weights["bias"][output]]
            + [weights[channel][output][i] * x
               for channel in CHANNELS for i, x in enumerate(messages[channel])]
        ))
        for output in range(DIMENSION)
    ]


def embed(graph, weights):
    return forward(message_inputs(graph), weights)


def result(graph, entry, actual_sha256, weights, references):
    vector = embed(graph, weights)
    reference = next((ref for ref in references["references"]
                      if (ref["model_id"], ref["model_version"], ref["wellbore_id"])
                      == (entry["id"], entry["version"], graph.target)), None)
    deviation = tolerance = None
    if reference is not None:
        if reference["weights_sha256"] != actual_sha256:
            raise ValueError("Reference weights SHA-256 mismatch")
        if reference["subgraph_sha256"] != graph.sha256:
            raise ValueError("Control subgraph SHA-256 mismatch")
        deviation = max(abs(a - b) for a, b in zip(vector, reference["vector"], strict=True))
        tolerance = reference["tolerance"]
    return {
        "wellbore_id": graph.target, "model_id": entry["id"],
        "model_version": entry["version"], "weights_sha256": actual_sha256,
        "node_count": len(graph.nodes), "edge_count": len(graph.edges),
        "subgraph_sha256": graph.sha256,
        "volve_commit": reference["volve_commit"] if reference else None,
        "vector": vector, "max_abs_deviation": deviation, "tolerance": tolerance,
        "reference_passed": deviation <= tolerance if tolerance is not None else None,
    }
