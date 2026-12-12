
import os
import sys
from pathlib import Path

import pytest

sys.path[:0] = [str(Path(__file__).parents[1]), str(Path(__file__).parent)]

from scenarios import project_graph

__all__ = ("project_graph",)


def pytest_configure(config):
    config.addinivalue_line("markers", "stand: needs the stand dependencies (mcp/shared_code/stand/stand.sh)")
    config.addinivalue_line("markers", "offline: needs neither the stand nor Docker")


def pytest_collection_modifyitems(config, items):
    stand_tests = Path(__file__).resolve().parent
    for item in items:
        if Path(item.path).resolve().is_relative_to(stand_tests) and "offline" not in item.keywords:
            item.add_marker(pytest.mark.stand)


@pytest.fixture(scope="session", autouse=True)
def stand_is_up(request):
    """Fail loudly, with the fix, instead of reporting dozens of confusing connection errors."""
    # Look at the marker: `item.keywords` also holds directory names, and one of them is "stand".
    if not any(item.get_closest_marker("stand") for item in request.session.items):
        return  # only offline tests were selected
    import stand

    down = [name for name, up in stand.stand_status().items() if not up]
    if down:
        pytest.exit(f"stand dependencies not reachable: {', '.join(down)}. Run mcp/shared_code/stand/stand.sh", returncode=3)
    s3 = stand.s3_client()
    for bucket in stand.BUCKETS.values():
        try:
            s3.create_bucket(Bucket=bucket)
        except s3.exceptions.BucketAlreadyOwnedByYou:
            pass


@pytest.fixture(scope="session")
def log_dir(tmp_path_factory) -> Path:
    results = os.environ.get("STAND_RESULTS_DIR")
    if not results:
        return tmp_path_factory.mktemp("service-logs")
    path = Path(results) / "service-logs"
    path.mkdir(parents=True, exist_ok=True)
    return path


@pytest.fixture
def s3():
    import stand

    return stand.s3_client()
