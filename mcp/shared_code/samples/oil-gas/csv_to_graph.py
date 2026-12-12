"""Turns works-table rows (from `works_csv_normalize_inline`) into a `project-graph/v1` for `map_project_graph`.

No service does this step, so a client does it. Nothing is invented: the hierarchy comes from each row's `structure`
cell, the dependencies from its `edges` cell. A row without `structure` is refused, not given a made-up node.
"""

GRAPH_SCHEMA = "project-graph/v1"


def rows_to_graph(rows: list[dict]) -> dict:
    nodes: dict[str, dict] = {}
    works = []
    for row in rows:
        chain = row.get("structure") or []
        if not chain:
            raise ValueError(f"work {row['activity_id']}: empty 'structure', cannot place it in the hierarchy")
        parent = None
        for code, name, level, priority in chain:
            node = {"id": code, "name": name, "level": level}
            if parent is not None:
                node["parent_id"] = parent
            if priority != 1:
                node["priority"] = priority
            if nodes.setdefault(code, node) != node:
                raise ValueError(f"hierarchy node {code} is described differently in two rows")
            parent = code
        works.append(
            {
                "id": row["activity_id"],
                "name": row["activity_name"],
                "volume": row["volume"],
                "measurement": row["measurement"],
                "hierarchy_id": parent,
                "edges": [list(edge) for edge in row.get("edges") or []],
            }
        )
    return {"schema_version": GRAPH_SCHEMA, "hierarchy": list(nodes.values()), "works": works}
