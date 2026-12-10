import argparse
import json
from decimal import Decimal, localcontext
from pathlib import Path

TOLERANCE = 1e-10


def reference_vector(control, weights):
    target = control["target"]
    wells = sum(kind == "BELONGS_TO_WELL" and start == target
                for kind, start, _ in control["edges"])
    logs = sum(kind == "BELONGS_TO_WELLBORE" and end == target
               for kind, _, end in control["edges"])
    with localcontext() as context:
        context.prec = 50
        vector = []
        for i, bias in enumerate(weights["bias"]):
            z = (bias + weights["self"][i][1] + wells * weights["well"][i][0]
                 + logs * weights["log"][i][2])
            exp = (2 * z).exp()
            vector.append(float((exp - 1) / (exp + 1)))
        return vector


def freeze(directory):
    import hashlib

    def sha(data):
        return hashlib.sha256(data).hexdigest()

    control_bytes = (directory / "control-subgraph.json").read_bytes()
    control = json.loads(control_bytes)
    dataset = json.loads((directory / "training-data.json").read_bytes())
    catalog = json.loads((directory / "catalog.json").read_bytes())
    references = []
    for entry in catalog["models"]:
        data = (directory / entry["path"]).read_bytes()
        if sha(data) != entry["sha256"]:
            raise ValueError(f"Checksum mismatch: {entry['id']}")
        references.append({
            "model_id": entry["id"], "model_version": entry["version"],
            "wellbore_id": control["target"], "weights_sha256": sha(data),
            "subgraph_sha256": sha(control_bytes), "volve_commit": dataset["volve_commit"],
            "vector": reference_vector(control, json.loads(data, parse_float=Decimal)),
            "tolerance": TOLERANCE,
        })
    report = json.dumps({"references": references}, sort_keys=True, indent=2) + "\n"
    (directory / "references.json").write_bytes(report.encode("ascii"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    freeze(parser.parse_args().directory)
