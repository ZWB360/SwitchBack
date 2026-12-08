"""Real Windows process-tree tests; only explicitly spawned processes are stopped."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import psutil
import pytest
from filelock import FileLock, Timeout

from ridequeues import service

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows kernel job integration")

GRANDCHILD = """
import os,sys,time,json,psutil
from pathlib import Path
from filelock import FileLock
with FileLock(sys.argv[2]):
 Path(sys.argv[1]).write_text(json.dumps({'pid':os.getpid(),'created':psutil.Process().create_time()}))
 time.sleep(120)
"""

PARENT = """
import os,sys,time,json,subprocess
from pathlib import Path
subprocess.Popen([sys.executable,'-c',sys.argv[1],sys.argv[2],sys.argv[3]])
while not Path(sys.argv[2]).exists(): time.sleep(0.02)
if sys.argv[4]=='exit': os._exit(7)
time.sleep(120)
"""


def _wait_json(path: Path) -> dict[str, Any]:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            value = json.loads(path.read_text())
            if isinstance(value, dict):
                return value
        except (OSError, ValueError):
            pass
        time.sleep(0.02)
    raise AssertionError(f"Child readiness marker missing: {path}")


def _assert_gone(identity: dict[str, Any]) -> None:
    try:
        process = psutil.Process(identity["pid"])
        if process.create_time() != identity["created"]:
            return  # PID was reused; the original process has exited.
        process.wait(timeout=10)
    except psutil.NoSuchProcess:
        pass


@pytest.mark.parametrize("mode", ["running", "exit"])
def test_job_stops_grandchild_after_normal_shutdown_or_worker_exit(
    tmp_path: Path, mode: str
) -> None:
    marker, lock = tmp_path / "grandchild.json", tmp_path / "warehouse.lock"
    # This process is deliberately outside the tested job and must stay alive.
    unrelated = subprocess.Popen(
        [
            str(Path(sys.base_prefix) / "python.exe"),
            "-I",
            "-S",
            "-c",
            "import time;time.sleep(120)",
        ],
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    child = service._spawn_child(
        [sys.executable, "-c", PARENT, GRANDCHILD, str(marker), str(lock), mode]
    )
    assert isinstance(child, service._WindowsJobProcess)
    try:
        identity = _wait_json(marker)
        with pytest.raises(Timeout), FileLock(lock, timeout=0):
            pass
        if mode == "exit":
            assert child.wait(timeout=15) == 7
            assert psutil.pid_exists(
                identity["pid"]
            )  # Demonstrate the formerly orphaned descendant.
        service._stop_child(child)
        child.wait(timeout=10)
        _assert_gone(identity)
        with FileLock(lock, timeout=2):
            pass
        assert unrelated.poll() is None
    finally:
        child.job.close()
        child.wait(timeout=10)
        unrelated.terminate()
        unrelated.wait(timeout=10)


def test_supervisor_crash_closes_job_and_releases_grandchild_lock(tmp_path: Path) -> None:
    marker, lock = tmp_path / "grandchild.json", tmp_path / "warehouse.lock"
    supervisor_code = """
import os,sys,time
from pathlib import Path
from ridequeues.service import _spawn_child
child=_spawn_child([sys.executable,'-c',sys.argv[1],sys.argv[2],sys.argv[3]])
while not Path(sys.argv[2]).exists(): time.sleep(0.02)
os._exit(17)
"""
    supervisor = subprocess.Popen(
        [sys.executable, "-c", supervisor_code, GRANDCHILD, str(marker), str(lock)],
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    try:
        identity = _wait_json(marker)
        assert supervisor.wait(timeout=15) == 17
        _assert_gone(identity)
        with FileLock(lock, timeout=2):
            pass
    finally:
        if supervisor.poll() is None:
            supervisor.kill()
            supervisor.wait(timeout=10)


def test_failed_job_assignment_never_starts_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = tmp_path / "application-started"
    identity: dict[str, Any] = {}

    def reject(self: service._WindowsJob, pid: int) -> None:
        identity.update(pid=pid, created=psutil.Process(pid).create_time())
        raise OSError("injected job assignment failure")

    monkeypatch.setattr(service._WindowsJob, "assign", reject)
    with pytest.raises(OSError, match="injected"):
        service._spawn_child(
            [
                sys.executable,
                "-c",
                "import sys;from pathlib import Path;Path(sys.argv[1]).touch()",
                str(marker),
            ]
        )
    assert not marker.exists()
    _assert_gone(identity)


def test_supervisor_crash_before_assignment_closes_bootstrap_gate(tmp_path: Path) -> None:
    bootstrap_marker, application_marker = (
        tmp_path / "bootstrap.json",
        tmp_path / "application-started",
    )
    supervisor_code = """
import os,sys,json,psutil
from pathlib import Path
from ridequeues import service
def crash(self,pid):
 Path(sys.argv[1]).write_text(json.dumps({'pid':pid,'created':psutil.Process(pid).create_time()}))
 os._exit(19)
service._WindowsJob.assign=crash
service._spawn_child([sys.executable,'-c','import sys;from pathlib import Path;Path(sys.argv[1]).touch()',sys.argv[2]])
"""
    supervisor = subprocess.Popen(
        [sys.executable, "-c", supervisor_code, str(bootstrap_marker), str(application_marker)],
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    try:
        identity = _wait_json(bootstrap_marker)
        assert supervisor.wait(timeout=15) == 19
        _assert_gone(identity)
        assert not application_marker.exists()
    finally:
        if supervisor.poll() is None:
            supervisor.kill()
            supervisor.wait(timeout=10)
