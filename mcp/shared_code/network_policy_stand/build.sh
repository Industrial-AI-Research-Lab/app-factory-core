#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tar -C "$HERE" -cf - node.Dockerfile node-entrypoint.sh \
  | docker build -f node.Dockerfile -t AppFactory-tests/network-policy-node:local -
tar -C "$HERE" -cf - Dockerfile __init__.py versions.py run.py cluster.py topology.py policy.py \
  checks.py probe.py report.py \
  | docker build -t "${NETPOL_RUNNER_IMAGE:-AppFactory-tests/network-policy:local}" "$@" -
