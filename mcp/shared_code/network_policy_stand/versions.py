"""Pinned local test stack; not a production Kubernetes distribution."""

KIND_BASE_NODE = (
    "kindest/node:v1.33.1@sha256:"
    "050072256b9a903bd914c0b2866828150cb229cea0efe5892e2b644d5dd3b34f"
)
KIND_NODE = "AppFactory-tests/network-policy-node:local"
CALICO_VERSION = "v3.30.3"
CALICO_IMAGES = [
    f"docker.io/calico/{component}:{CALICO_VERSION}"
    for component in ("cni", "node", "kube-controllers")
]
PROBE_IMAGE = "python:3.11.14-slim"
MCP_NAMESPACE = "netpol-mcp"
BACKEND_NAMESPACE = "netpol-backend"
DEPENDENCY_NAMESPACE = "netpol-dependencies"
OUTSIDER_NAMESPACE = "netpol-outsider"
APPS = ("oil-gas-planning", "oil-gas-semantic", "oil-gas-works-csv")
PORTS = (80, 443, 5432, 8080, 8081)
PLACEHOLDERS = {
    "192.0.2.30/32": "s3",
    "192.0.2.40/32": "csv",
    "192.0.2.50/32": "choice",
}
# This oracle is independent of the policy being tested: never derive expected
# permissions from egress rules, or a mistakenly broad rule would pass its own test.
ALLOWED = {
    "oil-gas-planning": {("s3", 443), ("csv", 443)},
    "oil-gas-semantic": {("s3", 443), ("choice", 443)},
    "oil-gas-works-csv": {("s3", 443), ("csv", 443)},
}
