"""Each service image carries one version, written in three places that must agree: `VERSION`, the Dockerfile and compose."""

import re
from pathlib import Path

import pytest

MCP = Path(__file__).resolve().parents[3]
VERSIONED = sorted(path.parent.name for path in MCP.glob("*/VERSION"))


@pytest.mark.parametrize("service", VERSIONED)
def test_the_version_file_the_dockerfile_and_the_compose_tag_name_one_version(service):
    root = MCP / service
    version = (root / "VERSION").read_text(encoding="utf-8").strip()

    assert re.fullmatch(r"\d+\.\d+\.\d+", version), version
    assert version in (root / "server" / "Dockerfile").read_text(encoding="utf-8")
    assert version in (root / "compose.yaml").read_text(encoding="utf-8")
