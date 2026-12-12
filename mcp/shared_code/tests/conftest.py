"""The common supervisor is exercised once; service suites verify their own integration with it."""

import pytest

from mcp_transport import isolated_process


@pytest.fixture
def supervisor():
    return isolated_process
