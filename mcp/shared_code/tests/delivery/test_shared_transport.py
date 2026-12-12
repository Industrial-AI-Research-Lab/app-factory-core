"""Services ship the common transport package and cannot retain independent supervisor copies."""

import ast
from pathlib import Path

import pytest
import yaml

MCP = Path(__file__).resolve().parents[3]
SERVICES = {
    "planning": ("planning_adapter", "https_transfer.py"),
    "semantic-mapping": ("semantic_mapping_adapter", "graph_execution.py"),
    "works-csv": ("works_csv_adapter", "pipeline_execution.py"),
}
COMMON = {"isolated_process.py", "isolated_diagnostics.py", "pipe_exchange.py", "s3_worker.py",
          "s3_operations.py", "s3_operations_worker.py"}


@pytest.mark.parametrize("service", SERVICES)
def test_service_uses_the_common_supervisor_and_build_context(service):
    package, entry = SERVICES[service]
    source = MCP / service / "server" / "src" / package
    assert COMMON.isdisjoint(path.name for path in source.iterdir()), "independent transport copies remain"
    imports = ast.walk(ast.parse((source / entry).read_text()))
    assert any(isinstance(node, ast.ImportFrom) and node.module == "mcp_transport.isolated_process"
               and any(alias.name == "run_isolated" for alias in node.names) for node in imports)
    dockerfile = (MCP / service / "server" / "Dockerfile").read_text()
    assert "COPY shared_code/mcp_transport ./shared_code/mcp_transport" in dockerfile
    compose = yaml.safe_load((MCP / service / "compose.yaml").read_text())
    build = next(iter(compose["services"].values()))["build"]
    assert (MCP / service / build["context"]).resolve() == MCP
    assert build["dockerfile"] == f"{service}/server/Dockerfile"
