"""Delivery artifacts live at their repository path; the test image mirrors that layout."""

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture(scope="session")
def repo_root():
    return ROOT


@pytest.fixture(scope="session")
def contract_tools():
    """Tools each Kubernetes deployment must list before it is ready."""
    return {
        "planning-deployment.yaml": {"schedule_project", "generate_contractor", "schedule_project_file"},
        "semantic-deployment.yaml": {"map_project_graph"},
        "works-csv-deployment.yaml": {
            "works_csv_normalize_inline",
            "works_csv_write_normalized",
            "works_csv_download_normalize_upload",
        },
    }
