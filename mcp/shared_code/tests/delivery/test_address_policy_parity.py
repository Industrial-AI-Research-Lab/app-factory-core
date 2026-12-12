"""The address policy is one rule in two services: works-csv and planning must keep the same `public_address` body and
the same address table in their tests. Compared as syntax trees, so formatting and docstrings may differ."""

import ast
from pathlib import Path

import pytest

MCP_ROOT = Path(__file__).resolve().parents[3]
POLICY = {
    "works-csv": MCP_ROOT / "works-csv/server/src/works_csv_adapter/download.py",
    "planning": MCP_ROOT / "planning/server/src/planning_adapter/https_worker.py",
}
TABLE = {
    "works-csv": MCP_ROOT / "works-csv/tests/test_download_https.py",
    "planning": MCP_ROOT / "planning/tests/test_https_worker_security.py",
}


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def _function_without_docstring(path: Path, name: str) -> str:
    node = next(n for n in _tree(path).body if isinstance(n, ast.FunctionDef) and n.name == name)
    if node.body and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant):
        node.body = node.body[1:]
    return ast.dump(node)


def _address_table(path: Path) -> list:
    node = next(
        n for n in _tree(path).body
        if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "ADDRESS_TABLE" for t in n.targets)
    )
    return ast.literal_eval(node.value)


def test_public_address_is_the_same_rule_in_both_services():
    works = _function_without_docstring(POLICY["works-csv"], "public_address")
    planning = _function_without_docstring(POLICY["planning"], "public_address")
    assert works == planning


@pytest.mark.parametrize("service", sorted(TABLE))
def test_each_service_tests_the_full_shared_table(service):
    assert len(_address_table(TABLE[service])) >= 20


def test_the_address_tables_are_identical():
    assert _address_table(TABLE["works-csv"]) == _address_table(TABLE["planning"])
