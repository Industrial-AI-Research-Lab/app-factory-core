"""Supervisor IPC with real child processes: private input, output and stderr limits, and failure diagnostics."""

import json

import pytest


def test_worker_receives_private_input_and_returns_output(worker):
    payload = {"value": "completed"}
    source = """
        import json, sys
        request = json.load(sys.stdin)
        sys.stdout.write(json.dumps(request["payload"]))
    """

    output = worker.run(
        source, {"payload": payload}, limit=len(json.dumps(payload).encode())
    )

    assert json.loads(output) == payload
    (process,) = worker.processes
    assert process.poll() == 0


def test_failure_does_not_disclose_dependency_details(worker, supervisor, caplog):
    private_detail = "https://private.invalid/?token=synthetic-secret"
    source = """
        import json, sys
        sys.stderr.write(json.load(sys.stdin)["private_detail"])
        sys.exit(1)
    """

    with pytest.raises(supervisor.WorkerFailed) as failure:
        worker.run(source, {"private_detail": private_detail}, limit=0)

    assert private_detail not in str(failure.value) + caplog.text
    (process,) = worker.processes
    assert process.poll() is not None


@pytest.mark.parametrize("exit_code", [0, 1])
def test_identifier_shaped_stderr_is_not_logged(worker, supervisor, caplog, exit_code):
    secret = "SYNTHETICCANARY123"
    source = f"""
        import sys
        sys.stderr.write({secret!r})
        sys.exit({exit_code})
    """
    with caplog.at_level("WARNING"):
        if exit_code:
            with pytest.raises(supervisor.WorkerFailed):
                worker.run(source, {}, limit=0)
        else:
            assert worker.run(source, {}, limit=0) == b""
    assert secret not in caplog.text
    assert "error_type=unknown" in caplog.text


def test_cleanup_diagnostic_rejects_an_identifier_shaped_secret(supervisor, caplog):
    with caplog.at_level("WARNING"):
        supervisor.log_cleanup({"cleanup_error_type": "SYNTHETICCANARY123"})
    assert "SYNTHETICCANARY123" not in caplog.text
    assert "error_type=unknown" in caplog.text


def test_oversized_output_is_rejected(worker, supervisor):
    payload = "larger than the allowed output"
    source = "import json, sys; sys.stdout.write(json.load(sys.stdin)['payload'])"

    with pytest.raises(supervisor.WorkerFailed):
        worker.run(source, {"payload": payload}, limit=len(payload.encode()) - 1)


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
def test_infinite_output_is_stopped_before_the_deadline(worker, supervisor, stream):
    """Exceeding a pipe budget must stop a still-running child, not wait for EOF."""
    source = f"""
        import os, sys
        fd = sys.{stream}.fileno()
        while True:
            os.write(fd, b'x' * 1024)
    """
    with pytest.raises(supervisor.WorkerFailed):
        worker.run(source, {}, limit=2048)
    (process,) = worker.processes
    assert process.poll() is not None


def test_large_input_and_both_output_pipes_progress_together(worker):
    """A worker writing before reading must not deadlock against a full stdin pipe."""
    source = """
        import json, os, sys
        os.write(sys.stdout.fileno(), b'o' * 32768)
        os.write(sys.stderr.fileno(), b'e' * 32768)
        request = json.load(sys.stdin)
        os.write(sys.stdout.fileno(), str(len(request['payload'])).encode())
    """
    output = worker.run(source, {"payload": "i" * 131072}, limit=65536)
    assert output == b"o" * 32768 + b"131072"


def test_timeout_keeps_the_last_worker_stage(worker, wait_seconds):
    source = """
        import json, os, sys
        from threading import Event
        json.load(sys.stdin)
        os.write(sys.stderr.fileno(), b'__stage__=download\\n__stage__=upload\\n')
        Event().wait()
    """
    with pytest.raises(TimeoutError) as failure:
        worker.run(source, {}, limit=1024, seconds=min(2, wait_seconds))
    assert failure.value.stage == "upload"


def test_worker_cannot_import_an_unrelated_adjacent_module(worker):
    (worker.directory / "host_only_module.py").write_text(
        "VALUE = 'private'\n", encoding="utf-8"
    )
    source = "from importlib.util import find_spec; print(find_spec('host_only_module') is None)"
    expected = b"True\n"

    assert worker.run(source, {}, limit=len(expected)) == expected
