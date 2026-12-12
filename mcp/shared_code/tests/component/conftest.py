
import textwrap
import time
from types import SimpleNamespace

import pytest


@pytest.fixture
def worker(supervisor, tmp_path, monkeypatch, wait_seconds):
    script, processes = tmp_path / "controlled_worker.py", []
    original_popen = supervisor.subprocess.Popen
    monkeypatch.setattr(supervisor, "__file__", str(tmp_path / "supervisor.py"))

    def spawn(*args, **kwargs):
        process = original_popen(*args, **kwargs)
        processes.append(process)
        return process

    def run(source, request, *, limit, seconds=wait_seconds, admission=None):
        script.write_text(textwrap.dedent(source), encoding="utf-8")
        return supervisor.run_isolated(
            script.name, request, time.monotonic() + seconds, limit, slots=admission
        )

    monkeypatch.setattr(supervisor.subprocess, "Popen", spawn)
    try:
        yield SimpleNamespace(run=run, processes=processes, directory=tmp_path)
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=wait_seconds)
