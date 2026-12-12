"""Helpers for the stand tests: how to start a real service and talk to it over MCP.

Each service runs from its image inside the stand's internal network (no route out), with the production entry point
(`python -m <package> --transport streamable-http`) and a hand-written environment, so the tests exercise the same
configuration loading, transport and error paths as a deployment. Only the dependencies are stand-ins.

Split by responsibility: stand_env.py (environment, fixtures, fault proxies) and stand_run.py (MCP calls and service
lifecycle). This module re-exports both so existing `import stand` users keep working.
"""

from stand_env import *  # noqa: F401,F403
from stand_run import *  # noqa: F401,F403
