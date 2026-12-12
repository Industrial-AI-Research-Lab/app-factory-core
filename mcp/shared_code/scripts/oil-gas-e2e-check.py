#!/usr/bin/env python3
"""End-to-end check of the oil & gas MCP pair (Semantic + Planning); needs live MCP endpoints.

    python mcp/shared_code/scripts/oil-gas-e2e-check.py [--planning-url URL] [--semantic-url URL] [--demo-json FILE] [--out-dir DIR]

Setup: docs/mcp/development.md, section "Проверить работающую цепочку". The checks live in the `oil_gas_e2e` package next to this file.
Settings come from the environment only: OIL_GAS_PLANNING_URL, OIL_GAS_SEMANTIC_URL, OIL_GAS_DEMO_JSON, OIL_GAS_OUT_DIR.
Exit codes: 0 all green; 1 a check failed (report on stdout); 2 the mcp SDK is not installed.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from oil_gas_e2e.runner import main  # noqa: E402

if __name__ == "__main__":
    main()
