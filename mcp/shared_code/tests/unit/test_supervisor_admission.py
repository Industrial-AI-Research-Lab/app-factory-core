"""Admission decisions while process exit is still pending; the OS is not exercised here."""

import io
import subprocess
import time
from threading import BoundedSemaphore, Event
from types import SimpleNamespace

import pytest


def test_timeout_holds_capacity_until_exit_is_confirmed(
    supervisor, monkeypatch, wait_seconds
):
    exited, admission = Event(), BoundedSemaphore(1)

    class PendingProcess:
        returncode = None

        def __init__(self, *args, **kwargs):
            self.stdin, self.stdout, self.stderr = (
                io.BytesIO(),
                io.BytesIO(),
                io.BytesIO(),
            )

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            if timeout is not None:
                raise subprocess.TimeoutExpired("worker", timeout)
            assert exited.wait(wait_seconds)
            self.returncode = 0
            return self.returncode

    monkeypatch.setattr(supervisor.subprocess, "Popen", PendingProcess)
    def timeout_exchange(*args):
        raise subprocess.TimeoutExpired("worker", 1, stderr=b"__stage__=upload\n")

    monkeypatch.setattr(supervisor, "_communicate_bounded", timeout_exchange)
    monkeypatch.setattr(supervisor, "_kill", lambda process: None)
    try:
        with pytest.raises(TimeoutError) as failure:
            supervisor.run_isolated(
                "worker.py", {}, time.monotonic() + wait_seconds, 0, slots=admission
            )
        assert failure.value.stage == "upload"
        assert not admission.acquire(blocking=False)
    finally:
        exited.set()
    assert admission.acquire(
        timeout=wait_seconds
    ), "confirmed exit must return capacity"


def test_admission_receives_only_the_unspent_budget(
    supervisor, monkeypatch, wait_seconds
):
    requested = []

    def refuse(timeout):
        requested.append(timeout)
        return False

    monkeypatch.setattr(
        supervisor, "time", SimpleNamespace(monotonic=lambda: wait_seconds)
    )

    with pytest.raises(TimeoutError):
        supervisor.run_isolated(
            "unused.py", {}, wait_seconds * 2, 0, slots=SimpleNamespace(acquire=refuse)
        )

    assert requested == [wait_seconds]


def test_kill_failure_preserves_timeout_and_retains_slot_until_exit(supervisor, monkeypatch, caplog, wait_seconds):
    exited, admission = Event(), BoundedSemaphore(1)

    class PendingProcess:
        returncode = None
        pid = 123

        def __init__(self, *args, **kwargs):
            self.stdin, self.stdout, self.stderr = io.BytesIO(), io.BytesIO(), io.BytesIO()

        def poll(self):
            return self.returncode

        def wait(self, timeout=None):
            if timeout is not None:
                raise subprocess.TimeoutExpired("worker", timeout)
            assert exited.wait(wait_seconds)
            self.returncode = 0
            return 0

    def fail_kill(*args):
        raise PermissionError("synthetic-kill-secret")

    def timeout_exchange(*args):
        raise subprocess.TimeoutExpired("worker", 1, stderr=b"__stage__=upload\n")

    monkeypatch.setattr(supervisor.subprocess, "Popen", PendingProcess)
    monkeypatch.setattr(supervisor, "_communicate_bounded", timeout_exchange)
    monkeypatch.setattr(supervisor.os, "killpg", fail_kill)
    try:
        with pytest.raises(TimeoutError) as failure:
            supervisor.run_isolated("worker.py", {}, time.monotonic() + wait_seconds, 0, slots=admission)
        assert failure.value.stage == "upload"
        assert "synthetic-kill-secret" not in caplog.text
        assert "PermissionError" in caplog.text
        assert not admission.acquire(blocking=False)
    finally:
        exited.set()
    assert admission.acquire(timeout=wait_seconds)


@pytest.mark.parametrize("unknown_exit", ["exception", "none"])
def test_reaper_wait_failure_keeps_admission_and_hides_exception(supervisor, caplog, unknown_exit):
    admission = BoundedSemaphore(1)
    admission.acquire()

    class UnknownProcess:
        def wait(self):
            if unknown_exit == "exception":
                raise OSError("synthetic-reaper-secret")
            return None

    supervisor._reap(UnknownProcess(), admission)
    assert not admission.acquire(blocking=False)
    assert "synthetic-reaper-secret" not in caplog.text
    assert ("OSError" if unknown_exit == "exception" else "RuntimeError") in caplog.text


def test_cleanup_wait_failure_preserves_original_error_and_retains_slot(supervisor, monkeypatch, caplog, wait_seconds):
    exited, admission = Event(), BoundedSemaphore(1)

    class PendingProcess:
        returncode = None

        def __init__(self, *args, **kwargs):
            self.stdin, self.stdout, self.stderr = io.BytesIO(), io.BytesIO(), io.BytesIO()

        def wait(self, timeout=None):
            if timeout is not None:
                raise OSError("synthetic-wait-secret")
            assert exited.wait(wait_seconds)
            self.returncode = 0
            return 0

    def failed_exchange(*args):
        raise supervisor.WorkerFailed("original failure")

    monkeypatch.setattr(supervisor.subprocess, "Popen", PendingProcess)
    monkeypatch.setattr(supervisor, "_communicate_bounded", failed_exchange)
    monkeypatch.setattr(supervisor, "_kill", lambda process: None)
    try:
        with pytest.raises(supervisor.WorkerFailed, match="original failure"):
            supervisor.run_isolated("worker.py", {}, time.monotonic() + wait_seconds, 0, slots=admission)
        assert not admission.acquire(blocking=False)
        assert "synthetic-wait-secret" not in caplog.text
    finally:
        exited.set()
    assert admission.acquire(timeout=wait_seconds)


def test_failed_reaper_start_preserves_timeout_and_keeps_admission(supervisor, monkeypatch, caplog, wait_seconds):
    admission = BoundedSemaphore(1)

    class PendingProcess:
        returncode = None

        def __init__(self, *args, **kwargs):
            self.stdin, self.stdout, self.stderr = io.BytesIO(), io.BytesIO(), io.BytesIO()

        def poll(self):
            return None

        def wait(self, timeout=None):
            raise subprocess.TimeoutExpired("worker", timeout)

    class NoThread:
        def __init__(self, *args, **kwargs):
            pass

        def start(self):
            raise RuntimeError("synthetic-thread-secret")

    def timeout_exchange(*args):
        raise subprocess.TimeoutExpired("worker", 1)

    monkeypatch.setattr(supervisor.subprocess, "Popen", PendingProcess)
    monkeypatch.setattr(supervisor, "_communicate_bounded", timeout_exchange)
    monkeypatch.setattr(supervisor, "_kill", lambda process: None)
    monkeypatch.setattr(supervisor, "Thread", NoThread)
    with pytest.raises(TimeoutError):
        supervisor.run_isolated("worker.py", {}, time.monotonic() + wait_seconds, 0, slots=admission)
    assert not admission.acquire(blocking=False)
    assert "synthetic-thread-secret" not in caplog.text
    assert "could not start" in caplog.text


def test_already_exited_process_group_is_not_signalled(supervisor, monkeypatch):
    calls = []
    process = SimpleNamespace(pid=123, returncode=0)
    monkeypatch.setattr(supervisor.os, "killpg", lambda *args: calls.append(args))
    supervisor._kill(process)
    assert calls == []


def test_unreaped_leader_is_not_polled_before_group_signal(supervisor, monkeypatch):
    calls = []

    def must_not_reap():
        pytest.fail("poll could reap the leader before the group signal")

    process = SimpleNamespace(pid=123, returncode=None, poll=must_not_reap)
    monkeypatch.setattr(supervisor.os, "killpg", lambda *args: calls.append(args))
    supervisor._kill(process)
    assert calls == [(123, supervisor.signal.SIGKILL)]
