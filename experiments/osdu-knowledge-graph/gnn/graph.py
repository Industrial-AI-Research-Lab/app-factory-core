import hashlib
import json
from dataclasses import dataclass

TARGET = "osdu:master-data--Wellbore:NPD-2105"
LABELS = ("Well", "Wellbore", "WellLog")
RELATIONS = {
    "BELONGS_TO_WELL": ("Wellbore", "Well", "well"),
    "BELONGS_TO_WELLBORE": ("WellLog", "Wellbore", "log"),
}
MAX_EDGES = 64
QUERY = """
MATCH (b:Wellbore {osduId: $wellbore_id})
RETURN b.osduId AS id, 'Wellbore' AS label, '' AS edge
LIMIT 2
UNION ALL
MATCH (b:Wellbore {osduId: $wellbore_id})-[:BELONGS_TO_WELL]->(w:Well)
RETURN w.osduId AS id, 'Well' AS label, 'BELONGS_TO_WELL' AS edge
LIMIT 65
UNION ALL
MATCH (l:WellLog)-[:BELONGS_TO_WELLBORE]->(b:Wellbore {osduId: $wellbore_id})
RETURN l.osduId AS id, 'WellLog' AS label, 'BELONGS_TO_WELLBORE' AS edge
LIMIT 65
"""


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                       allow_nan=False) + "\n").encode("ascii")


def digest(data):
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Subgraph:
    target: str
    nodes: tuple
    edges: tuple

    def as_dict(self):
        return {"target": self.target, "nodes": self.nodes, "edges": self.edges}

    @property
    def sha256(self):
        return digest(canonical(self.as_dict()))

    @classmethod
    def from_dict(cls, data):
        return cls(data["target"], tuple(map(tuple, data["nodes"])),
                   tuple(map(tuple, data["edges"])))

    @classmethod
    def from_rows(cls, target, rows):
        centers = [row for row in rows if row["edge"] == ""]
        if not centers:
            raise ValueError(f"Wellbore not found: {target}")
        if centers != [{"id": target, "label": "Wellbore", "edge": ""}]:
            raise ValueError("Expected exactly one target wellbore")
        if len(rows) - 1 > MAX_EDGES:
            raise ValueError(f"Subgraph exceeds {MAX_EDGES} edges")
        nodes = {target: "Wellbore"}
        edges = set()
        for row in rows:
            relation, node, label = row["edge"], row["id"], row["label"]
            if relation == "":
                continue
            if not isinstance(node, str) or not node or relation not in RELATIONS:
                raise ValueError("Invalid neighbor in FalkorDB result")
            start, end, _ = RELATIONS[relation]
            if start == "Wellbore" and label == end:
                edge = (relation, target, node)
            elif end == "Wellbore" and label == start:
                edge = (relation, node, target)
            else:
                raise ValueError("Neighbor label does not match relation")
            if edge in edges or nodes.get(node, label) != label:
                raise ValueError("Duplicate edge or conflicting label")
            nodes[node] = label
            edges.add(edge)
        return cls(target, tuple(sorted(nodes.items())), tuple(sorted(edges)))


def message_inputs(graph):
    labels = dict(graph.nodes)
    features = {node: tuple(int(label == kind) for kind in LABELS)
                for node, label in labels.items()}
    messages = {"self": features[graph.target], "well": [0, 0, 0], "log": [0, 0, 0]}
    for relation, start, end in graph.edges:
        neighbor = end if start == graph.target else start
        channel = RELATIONS[relation][2]
        for i, feature in enumerate(features[neighbor]):
            messages[channel][i] += feature
    return messages
