"""The services' own limits and timeouts, read from their source so no stand test repeats a number.

A copy of `PLANNING_MAX_ROWS = 200` in a test goes stale when the limit changes, and the test then passes or fails for the
wrong reason. The constants are read as literals, without importing the service (it may need another Python or a library
that is not installed here).
"""

import ast
from pathlib import Path
from types import SimpleNamespace

MCP = Path(__file__).resolve().parents[3]


def constants(relative_path: str) -> SimpleNamespace:
    """The module-level `NAME = <literal>` assignments of a source file, as attributes."""
    found = {}
    for node in ast.parse((MCP / relative_path).read_text(encoding="utf-8")).body:
        if isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        elif isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        else:
            continue
        try:
            literal = ast.literal_eval(value)
        except ValueError:
            continue
        found.update({target.id: literal for target in targets if isinstance(target, ast.Name)})
    return SimpleNamespace(**found)


planning = constants("planning/server/src/planning_adapter/config.py")
semantic = constants("semantic-mapping/server/src/semantic_mapping_mcp/server.py")
graph_mapping = constants("semantic-mapping/server/src/semantic_mapping_adapter/graph_mapping.py")
