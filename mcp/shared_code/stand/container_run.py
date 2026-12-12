"""Entry point of the stand's test client, inside its container (see stand.sh).

Runs the dependency wait and the tests (or a `--script`), each bounded and logged under $STAND_RESULTS_DIR.
Exit code: pytest's (0 passed, 1 failed); 3 when preparation or the runner broke, so an error is never a pass.
"""

import os
import signal
import subprocess
import sys
from pathlib import Path

OUT = Path(os.environ.get("STAND_RESULTS_DIR", "/out"))
STAND = Path(__file__).resolve().parent
ERROR = 3


def run_bounded(name: str, command: list[str], timeout: float) -> int:
    """Run command in its own process group, killing the whole group on timeout. Output goes to `<name>.log`."""
    with (OUT / f"{name}.log").open("wb") as output:
        process = subprocess.Popen(
            command, stdout=output, stderr=subprocess.STDOUT, cwd=STAND, start_new_session=True
        )
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(10)
            code = -signal.SIGKILL
    print(f"[STAND] phase={name} exit={code}", flush=True)
    return code


def main(argv: list[str]) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    if run_bounded("dependencies", [sys.executable, "targets.py", "wait", "180"], 240):
        print("[STAND] a dependency did not become ready (dependencies.log)", file=sys.stderr, flush=True)
        return ERROR
    selected = argv or os.environ.get("STAND_SELECT", "").split() or ["tests"]
    if selected[0] == "--script":
        command = [sys.executable, *selected[1:]]
    else:
        command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-rs", f"--junitxml={OUT / 'junit.xml'}", *selected]
    code = run_bounded("tests", command, float(os.environ.get("STAND_SUITE_SECONDS", "1800")))
    return code if code in (0, 1) else ERROR


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
