#!/usr/bin/env bash
# An explicit context works with both legacy Docker and BuildKit and never traverses the rest of the checkout.
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
tar -C "$REPO" -cf - \
  --exclude='*/.env' --exclude='*/.env.*' --exclude='*/reports' \
  --exclude='*/__pycache__' --exclude='*/.pytest_cache' --exclude='*.pyc' \
  --exclude='*.pem' --exclude='*.key' \
  mcp/shared_code/mcp_transport mcp/shared_code/stand mcp/shared_code/conftest.py mcp/shared_code/pytest.ini mcp/shared_code/test_support mcp/shared_code/samples/oil-gas \
  mcp/planning/server/src mcp/planning/scripts mcp/semantic-mapping/server/src mcp/semantic-mapping/scripts \
  mcp/works-csv/server/src mcp/works-csv/scripts docs/contracts/mcp examples/configurations/oil-gas \
  | docker build -f mcp/shared_code/stand/Dockerfile -t "${STAND_RUNNER_IMAGE:-AppFactory-tests/stand:local}" "$@" -
