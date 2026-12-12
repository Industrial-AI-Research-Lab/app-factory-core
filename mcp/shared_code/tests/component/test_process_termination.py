"""Supervisor termination with real child processes: the deadline kills the group, and the admission slot is held until
the processes are gone."""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from threading import BoundedSemaphore, Event, Thread

import pytest


@pytest.mark.skipif(sys.platform != "linux", reason="checks Linux process-group and /proc semantics")
def test_timeout_kills_descendant_after_leader_exits_before_returning_slot(
    worker, supervisor, monkeypatch, tmp_path, process_deadline_seconds, wait_seconds
):
    """The exited leader remains unreaped while its child keeps stdout open."""
    pid_file = tmp_path / "descendant.pid"
    source = """
        import json, subprocess, sys
        from pathlib import Path
        request = json.load(sys.stdin)
        child = subprocess.Popen(
            [sys.executable, '-c', 'from threading import Event; Event().wait()'],
            stdin=subprocess.DEVNULL,
        )
        Path(request['pid_file']).write_text(str(child.pid))
    """
    admission = BoundedSemaphore(1)
    killing, continue_kill, finished = Event(), Event(), Event()
    real_kill = supervisor._kill
    outcomes = []

    def controlled_kill(process):
        killing.set()
        if not continue_kill.wait(wait_seconds):
            raise RuntimeError("test did not release cleanup")
        real_kill(process)

    def call():
        try:
            worker.run(source, {"pid_file": str(pid_file)}, limit=1024,
                       seconds=max(2, process_deadline_seconds), admission=admission)
        except Exception as exc:
            outcomes.append(exc)
        finally:
            finished.set()

    monkeypatch.setattr(supervisor, "_kill", controlled_kill)
    thread = Thread(target=call, daemon=True)
    thread.start()
    try:
        assert killing.wait(wait_seconds), "worker did not reach timeout cleanup"
        assert pid_file.exists(), "leader did not start its descendant"
        assert not admission.acquire(blocking=False), "slot released before cleanup"
    finally:
        continue_kill.set()
        thread.join(timeout=wait_seconds)
    assert finished.wait(wait_seconds), "supervisor did not finish cleanup"
    assert len(outcomes) == 1 and isinstance(outcomes[0], TimeoutError)
    assert admission.acquire(timeout=wait_seconds)

    # An orphan can remain a zombie until the container's init reaps it; it must
    # not be running or holding a pipe after its group receives SIGKILL.
    pid = int(pid_file.read_text())
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        try:
            status = Path(f"/proc/{pid}/stat").read_text()
        except FileNotFoundError:
            break
        if status.rsplit(") ", 1)[-1].split()[0] == "Z":
            break
        Event().wait(0.01)
    else:
        pytest.fail(f"descendant {pid} is still running")


def _state(pid):
    """Linux process state letter, or None once the pid is gone; `Z` is an exited, unreaped process."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[-1].split()[0]
    except FileNotFoundError:
        return None


def _is_running(pid):
    """Alive for the purposes of capacity: a zombie holds no memory, CPU, socket or pipe."""
    return _state(pid) not in (None, "Z", "X")


@pytest.mark.skipif(sys.platform != "linux", reason="checks process groups and /proc")
def test_successful_leader_closing_pipes_does_not_leave_a_running_descendant(worker, tmp_path):
    pid_file = tmp_path / "detached-pipes.pid"
    source = """
        import json, subprocess, sys
        from pathlib import Path
        request = json.load(sys.stdin)
        child = subprocess.Popen(
            [sys.executable, '-c', 'import time; time.sleep(60)'],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        Path(request['pid_file']).write_text(str(child.pid))
        print('{}')
    """
    admission = BoundedSemaphore(1)
    assert worker.run(source, {"pid_file": str(pid_file)}, limit=100, admission=admission).strip() == b"{}"
    assert admission.acquire(blocking=False)
    assert not _is_running(int(pid_file.read_text())), "descendant must exit before the slot is returned"


DESCENDANT_WORKER = """
    import json, subprocess, sys
    from pathlib import Path
    request = json.load(sys.stdin)
    pids = []
    for _ in range(request['count']):
        child = subprocess.Popen(
            [sys.executable, '-c', 'import time; b = bytearray(request_size); b[::4096] = b"x" * len(b[::4096]); time.sleep(60)'
             .replace('request_size', str(request['megabytes'] * 1024 * 1024))],
            stdin=subprocess.DEVNULL,
        )
        pids.append(child.pid)
    Path(request['pid_file']).write_text(' '.join(map(str, pids)))
"""


@pytest.mark.skipif(sys.platform != "linux", reason="checks Linux process-group and /proc semantics")
def test_slot_is_held_while_a_descendant_is_still_running(
    worker, supervisor, monkeypatch, tmp_path, wait_seconds
):
    """Capacity counts live processes: the slot returns only after the whole group is gone."""
    pid_file = tmp_path / "descendants.pid"
    admission = BoundedSemaphore(1)
    group_signal_allowed, real_kill = Event(), supervisor._kill

    def gated_kill(process):  # withholds the group signal until the test allows it
        if group_signal_allowed.is_set():
            real_kill(process)

    monkeypatch.setattr(supervisor, "_kill", gated_kill)
    monkeypatch.setattr(supervisor, "CLEANUP_SECONDS", 0.3)
    try:
        with pytest.raises(TimeoutError):
            worker.run(DESCENDANT_WORKER, {"pid_file": str(pid_file), "count": 1, "megabytes": 1}, limit=1024,
                       seconds=2, admission=admission)
        (descendant,) = map(int, pid_file.read_text().split())
        assert _is_running(descendant)
        assert not admission.acquire(blocking=False), "slot returned while a descendant was still running"
        group_signal_allowed.set()
        assert admission.acquire(timeout=wait_seconds), "slot was never returned after the group was signalled"
        # No polling here: the slot may only have been returned after the descendant had exited.
        assert not _is_running(descendant), "slot returned before the descendant exited"
    finally:
        group_signal_allowed.set()
        for pid in map(int, pid_file.read_text().split()) if pid_file.exists() else ():
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


@pytest.mark.skipif(sys.platform != "linux", reason="checks Linux process-group and /proc semantics")
def test_no_descendant_is_running_once_the_timeout_is_raised(worker, tmp_path, process_deadline_seconds):
    pid_file = tmp_path / "descendants.pid"
    admission = BoundedSemaphore(1)
    with pytest.raises(TimeoutError):
        worker.run(DESCENDANT_WORKER, {"pid_file": str(pid_file), "count": 6, "megabytes": 32}, limit=1024,
                   seconds=max(2, process_deadline_seconds), admission=admission)
    pids = list(map(int, pid_file.read_text().split()))
    assert len(pids) == 6
    assert admission.acquire(blocking=False)
    assert [pid for pid in pids if _is_running(pid)] == []


@pytest.mark.skipif(sys.platform != "linux", reason="checks Linux process-group and /proc semantics")
def test_group_members_ignore_zombies_that_still_belong_to_the_group(supervisor, wait_seconds):
    """killpg(group, 0) also succeeds for a group of zombies, so it cannot tell whether the group has exited."""
    leader = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    try:
        deadline = time.monotonic() + wait_seconds
        while _state(leader.pid) != "Z":  # exited, deliberately not waited for
            assert time.monotonic() < deadline, "leader did not exit"
            time.sleep(0.01)
        os.killpg(leader.pid, 0)  # the group still "exists"
        assert supervisor._live_group_members(leader.pid) == []
    finally:
        leader.wait(timeout=wait_seconds)
    sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
    try:
        assert supervisor._live_group_members(sleeper.pid) == [sleeper.pid]
    finally:
        sleeper.kill()
        sleeper.wait(timeout=wait_seconds)


def test_deadline_terminates_actual_work_and_returns_capacity(
    worker, process_deadline_seconds, wait_seconds
):
    ready, admission = worker.directory / "ready", BoundedSemaphore(1)
    source = """
        import json, sys
        from pathlib import Path
        from threading import Event
        Path(json.load(sys.stdin)["ready"]).write_text("ready")
        Event().wait()
    """

    with pytest.raises(TimeoutError):
        worker.run(
            source,
            {"ready": str(ready)},
            limit=0,
            seconds=process_deadline_seconds,
            admission=admission,
        )

    assert ready.exists(), "worker did not start within the configured process deadline"
    (process,) = worker.processes
    assert process.wait(timeout=wait_seconds) is not None
    assert admission.acquire(
        timeout=wait_seconds
    ), "terminated work must return capacity"
