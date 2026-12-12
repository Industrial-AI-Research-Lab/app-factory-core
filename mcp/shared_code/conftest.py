
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

pytest_plugins = ("test_support.pytest_fixtures", "test_support.s3", "test_support.workers")
