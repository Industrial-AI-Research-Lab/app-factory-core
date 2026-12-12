"""Bootstrap only the shared package before running a trusted worker with isolated Python.

Neither cwd nor PYTHONPATH is added. The service worker adds its own application path when needed.
"""

from pathlib import Path
import runpy
import sys


def main():
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    runpy.run_path(sys.argv[1], run_name="__main__")


if __name__ == "__main__":
    main()
