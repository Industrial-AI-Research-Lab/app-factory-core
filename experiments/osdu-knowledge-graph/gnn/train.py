import argparse
import json
import random
from pathlib import Path

from .graph import TARGET, Subgraph, canonical, digest, message_inputs
from .model import ARCHITECTURE, CHANNELS, DEFAULT_CATALOG, DIMENSION, forward

SEEDS = (568, 569)
EPOCHS = 240
LEARNING_RATE = 0.035


def examples(source):
    labels = {node["key"]: node["label"] for node in source["nodes"]}
    rows = {node: [{"id": node, "label": label, "edge": ""}]
            for node, label in labels.items() if label == "Wellbore"}
    for edge in source["relationships"]:
        relation = edge["type"]
        start, end = edge["start_key"], edge["end_key"]
        if relation == "BELONGS_TO_WELL":
            target, neighbor = start, end
        elif relation == "BELONGS_TO_WELLBORE":
            target, neighbor = end, start
        else:
            raise ValueError(f"Unsupported graph relation: {relation}")
        rows[target].append({"id": neighbor, "label": labels[neighbor], "edge": relation})
    return {node: Subgraph.from_rows(node, rows[node]) for node in sorted(rows)}


def train(graphs, seed):
    rng = random.Random(seed)
    weights = {channel: [[rng.uniform(-0.1, 0.1) for _ in range(DIMENSION)]
                         for _ in range(DIMENSION)] for channel in CHANNELS}
    weights.update(architecture=ARCHITECTURE, bias=[0.0] * DIMENSION)
    batch = []
    for graph in graphs:
        inputs = message_inputs(graph)
        wells = sum(edge[0] == "BELONGS_TO_WELL" for edge in graph.edges)
        logs = sum(edge[0] == "BELONGS_TO_WELLBORE" for edge in graph.edges)
        goals = (0.5 * bool(wells), 0.7 * logs / (logs + 1), 0.5 * bool(wells and logs))
        batch.append((inputs, goals))
    for _ in range(EPOCHS):
        rng.shuffle(batch)
        for inputs, goals in batch:
            for i, (estimate, goal) in enumerate(zip(forward(inputs, weights), goals)):
                step = LEARNING_RATE * (estimate - goal) * (1 - estimate**2)
                weights["bias"][i] -= step
                for channel in CHANNELS:
                    for j, value in enumerate(inputs[channel]):
                        weights[channel][i][j] -= step * value
    return {
        "architecture": ARCHITECTURE,
        "bias": [round(value, 12) for value in weights["bias"]],
        **{channel: [[round(value, 12) for value in row] for row in weights[channel]]
           for channel in CHANNELS},
    }


def prepare(source_path):
    source = json.loads(source_path.read_bytes())
    lock = json.loads((DEFAULT_CATALOG.parents[2] / "DATA_VERSION.json").read_bytes())
    provenance = source["provenance"]
    if (provenance["commit"] != lock["commit"]
            or not provenance.get("snapshot")
            or source["report"]["nodes"] != lock["expected_files"]
            or source["report"]["fatalIssues"]):
        raise ValueError("Expected the complete pinned Volve snapshot from graph_loader build")
    graphs = examples(source)
    control = graphs.pop(TARGET)
    inputs = [graph.as_dict() for graph in graphs.values()]
    dataset = {
        "volve_commit": lock["commit"], "training_examples": len(graphs),
        "snapshot_inventory_sha256": digest(canonical(provenance["snapshot"])),
        "training_input_sha256": digest(canonical(inputs)), "examples": inputs,
    }
    return dataset, control.as_dict()


def export(dataset, control, output, seeds=SEEDS):
    inputs = dataset["examples"]
    if len(inputs) != dataset["training_examples"] or (
        digest(canonical(inputs)) != dataset["training_input_sha256"]
    ):
        raise ValueError("Training dataset checksum or example count mismatch")
    graphs = [Subgraph.from_dict(item) for item in inputs]
    if not graphs or any(graph.target == TARGET for graph in graphs):
        raise ValueError("Training requires examples excluding the control wellbore")
    output.mkdir(parents=True, exist_ok=True)
    (output / "training-data.json").write_bytes(canonical(dataset))
    (output / "control-subgraph.json").write_bytes(canonical(control))
    catalog = {"models": []}
    for seed in seeds:
        model_id = f"volve-gnn-{seed}"
        filename = f"{model_id}.json"
        data = canonical(train(graphs, seed))
        (output / filename).write_bytes(data)
        catalog["models"].append(
            {"id": model_id, "version": "1.0.0", "path": filename, "sha256": digest(data)}
        )
    (output / "catalog.json").write_bytes(canonical(catalog))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--graph", type=Path)
    source.add_argument("--frozen", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seeds", type=int, nargs="+", default=SEEDS)
    args = parser.parse_args()
    if len(set(args.seeds)) != len(args.seeds):
        parser.error("--seeds must contain distinct values")
    if args.graph is not None:
        dataset, control = prepare(args.graph)
    else:
        dataset = json.loads((args.frozen / "training-data.json").read_bytes())
        control = json.loads((args.frozen / "control-subgraph.json").read_bytes())
    export(dataset, control, args.output, args.seeds)
