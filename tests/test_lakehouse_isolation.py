"""The gated child in a capped Windows job object (spec Section 2).

Live lakehouse work runs in a child process that the parent first holds at a
gate, lowers and caps, and only then releases. These tests check each promise on
real processes: the cap holds for a grandchild started through the venv's
launcher, every descendant (``java.exe`` included) is in the job at the three low
priorities, the exit code comes back, and neither a dead parent nor a failed
start leaves a process behind.

Each test stops only processes it started itself, through their job.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

import psutil
import pytest
from support import import_or_skip

from ridequeues.lakehouse import isolation
from ridequeues.lakehouse.isolation import IsolatedChild, Limits

# Windows-only tests that need no Spark still carry the marker, so the
# spark-windows CI job (`pytest -m spark`) runs them.
pytestmark = pytest.mark.spark

windows_only = pytest.mark.skipif(os.name != "nt", reason="Windows job objects")

MB = 2**20
SMALL = Limits(memory_bytes=300 * MB)

# Runs the rest of its arguments as a command and exits with its exit code.
RUN = "import subprocess, sys; sys.exit(subprocess.call(sys.argv[1:]))"

ALLOCATE = """
import sys
try:
    block = bytearray(700 * 2**20)
except MemoryError:
    sys.exit(3)
"""

PING = """
import json, os, subprocess, sys
from pathlib import Path
ping = subprocess.Popen(["cmd", "/c", "ping -n 3 127.0.0.1 >NUL"])
Path(sys.argv[1]).write_text(json.dumps({"interpreter": os.getpid(), "cmd": ping.pid}))
sys.exit(ping.wait())
"""

SLEEPER = """
import sys, time
from pathlib import Path
Path(sys.argv[1]).write_text("{}")
time.sleep(120)
"""

PARENT = """
import json, os, sys, time
from pathlib import Path
import psutil
from ridequeues.lakehouse.isolation import IsolatedChild, Limits
ready, marker, sleeper = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
child = IsolatedChild.start([sys.executable, "-c", sleeper, str(ready)], Limits(300 * 2**20))
deadline = time.monotonic() + 60
while not ready.exists() and time.monotonic() < deadline:
    time.sleep(0.02)
members = [[pid, psutil.Process(pid).create_time()] for pid in child.pids()]
marker.write_text(json.dumps({"parent": os.getpid(), "members": members}))
time.sleep(120)
"""

JVM = """
import json, os, sys, time
from pathlib import Path
from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark, jvm_pid
settings = Settings(_env_file=None, data_dir=Path(sys.argv[1]), spark_driver_memory="512m")
spark = get_spark(settings)
Path(sys.argv[2]).write_text(json.dumps({"jvm": jvm_pid(spark), "driver": os.getpid()}))
time.sleep(300)
"""


def _read_json(
    path: Path, timeout: float = 30, child: IsolatedChild | None = None
) -> dict[str, Any]:
    """Wait for a child's marker file and return its JSON object.

    With ``child``, stop waiting as soon as it has exited without writing one.
    """
    deadline = time.monotonic() + timeout
    while True:
        exited = None
        if child is not None:
            with suppress(subprocess.TimeoutExpired):
                exited = child.wait(timeout=0)
        with suppress(OSError, ValueError):
            value = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(value, dict):
                return value
        if exited is not None or time.monotonic() > deadline:
            raise AssertionError(f"No marker at {path}; child exit code {exited}")
        time.sleep(0.02)


def _ends_by(pid: int, created: float, deadline: float) -> bool:
    """Whether the process ``pid`` started at ``created`` has ended by ``deadline``."""
    try:
        process = psutil.Process(pid)
        if process.create_time() != created:
            return True  # the id was reused: the original process has ended
        process.wait(timeout=max(0.0, deadline - time.monotonic()))
    except psutil.NoSuchProcess:
        return True
    except psutil.TimeoutExpired:
        return False
    return True


def _priorities(child: IsolatedChild, pid: int) -> tuple[bool, int, int, int] | None:
    """(in the job, CPU class, I/O priority, memory priority), or None once it has ended."""
    try:
        process = psutil.Process(pid)
        return (
            child.contains(pid),
            int(process.nice()),
            int(process.ionice()),
            isolation.memory_priority(pid),
        )
    except (psutil.NoSuchProcess, OSError):
        if psutil.pid_exists(pid):
            raise
        return None  # a short-lived process ended between the listing and the check


def _low() -> tuple[bool, int, int, int]:
    """What every member must report: in the job, idle CPU, very low I/O, memory priority 1."""
    return (True, int(psutil.IDLE_PRIORITY_CLASS), int(psutil.IOPRIO_VERYLOW), 1)


@windows_only
def test_lowered_runs_this_process_at_a_childs_priorities_then_restores_them() -> None:
    """For work a parent does itself, such as a live check's pin and selection."""
    process = psutil.Process()

    def priorities() -> tuple[int, int, int]:
        return int(process.nice()), int(process.ionice()), isolation.memory_priority(process.pid)

    before = priorities()
    with pytest.raises(RuntimeError, match="inside"), isolation.lowered(SMALL):
        during = priorities()
        raise RuntimeError("inside")  # restored even when the work fails

    assert during == _low()[1:]
    assert priorities() == before


@windows_only
def test_a_grandchild_cannot_allocate_past_the_cap() -> None:
    cap = 400 * MB
    # Gate -> venv launcher -> interpreter -> venv launcher -> interpreter that
    # allocates: the way Spark's JVM and Python workers start.
    command = [sys.executable, "-c", RUN, sys.executable, "-c", ALLOCATE]
    with IsolatedChild.start(command, Limits(memory_bytes=cap)) as child:
        assert child.wait(timeout=60) == 3  # the grandchild's MemoryError
        assert child.peak_job_memory() >= cap


@windows_only
def test_every_descendant_is_in_the_job_with_low_priorities(tmp_path: Path) -> None:
    marker = tmp_path / "started.json"
    with IsolatedChild.start([sys.executable, "-c", PING, str(marker)], SMALL) as child:
        started = _read_json(marker, child=child)
        deadline = time.monotonic() + 10
        names: dict[int, str] = {}
        while "ping.exe" not in names.values() and time.monotonic() < deadline:
            for pid in child.pids():
                with suppress(psutil.NoSuchProcess):
                    names.setdefault(pid, psutil.Process(pid).name().lower())
            time.sleep(0.01)
        assert "ping.exe" in names.values()
        # The real interpreter behind the venv launcher is in the job: the gate
        # closed the race in which it would start before the assignment.
        assert {child.pid, started["interpreter"], started["cmd"]} <= set(names)
        checked = {pid: _priorities(child, pid) for pid in [*child.pids(), started["interpreter"]]}
        assert checked[started["interpreter"]] == _low()
        assert not {pid: found for pid, found in checked.items() if found not in (None, _low())}
        assert child.wait(timeout=30) == 0


@windows_only
def test_exit_code_is_returned() -> None:
    with IsolatedChild.start([sys.executable, "-c", "import sys; sys.exit(7)"], SMALL) as child:
        assert child.wait(timeout=30) == 7


@windows_only
def test_terminate_ends_every_process_before_returning(tmp_path: Path) -> None:
    ready = tmp_path / "ready.json"
    with IsolatedChild.start([sys.executable, "-c", SLEEPER, str(ready)], SMALL) as child:
        _read_json(ready, child=child)
        members = [(pid, psutil.Process(pid).create_time()) for pid in child.pids()]
        assert len(members) >= 3  # the gate, the venv launcher and the interpreter
        child.terminate(exit_code=9)
        # terminate() ended every member and waited for each to exit, but psutil's
        # wait also polls until Windows stops listing each id, which a slow machine
        # can still do just after; with no time left that is a timeout. Allow the
        # 10 seconds terminate() itself waits (SLEEPER sleeps 120 s).
        deadline = time.monotonic() + 10
        assert not [pid for pid, created in members if not _ends_by(pid, created, deadline)]
        assert child.wait(timeout=10) == 9


@windows_only
def test_parent_death_ends_the_tree(tmp_path: Path) -> None:
    ready, marker = tmp_path / "ready", tmp_path / "members.json"
    parent = subprocess.Popen(
        [sys.executable, "-c", PARENT, str(ready), str(marker), SLEEPER],
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    started: dict[str, Any] = {}
    try:
        started = _read_json(marker, timeout=60)
        # The gate, the venv launcher and the interpreter that sleeps, at least.
        assert len(started["members"]) >= 3
        # A hard kill: no Python cleanup runs, only the kernel closes the job handle.
        psutil.Process(started["parent"]).kill()
        deadline = time.monotonic() + 10
        survivors = [
            pid for pid, created in started["members"] if not _ends_by(pid, created, deadline)
        ]
        assert not survivors
    finally:
        if "parent" in started:
            with suppress(psutil.NoSuchProcess):
                psutil.Process(started["parent"]).kill()
        if parent.poll() is None:
            parent.kill()
        parent.wait(timeout=10)


@windows_only
def test_start_failure_leaves_no_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    marker = tmp_path / "command-ran"
    gate: dict[str, Any] = {}

    def refuse(self: object, pid: int) -> None:
        gate.update(pid=pid, created=psutil.Process(pid).create_time())
        raise OSError("injected job assignment failure")

    monkeypatch.setattr(isolation._WindowsJob, "assign", refuse)
    command = [sys.executable, "-c", "import sys; open(sys.argv[1], 'w').close()", str(marker)]
    with pytest.raises(OSError, match="injected"):
        IsolatedChild.start(command, SMALL)
    # start() killed the gate and waited for it, but psutil's wait also polls until
    # Windows stops listing the gate's id, which a slow machine can still do just
    # after; with no time left that is a timeout. So allow the 10 seconds start()
    # itself waits: the gate must still have ended, leaving no process behind.
    assert _ends_by(gate["pid"], gate["created"], time.monotonic() + 10)
    assert not marker.exists()


@windows_only
def test_java_inherits_the_job(tmp_path: Path) -> None:
    import_or_skip("pyspark", "spark")
    from ridequeues.config import Settings
    from ridequeues.lakehouse import jars

    # Jobs never download, so do what `ridequeues lakehouse setup` does first.
    jars.ensure_jars(Settings(_env_file=None).spark_jars_dir, windows=True)
    marker, work = tmp_path / "jvm.json", tmp_path / "work"
    work.mkdir()
    command = [sys.executable, "-c", JVM, str(tmp_path / "data"), str(marker)]
    # The tree peaked at about 1,050 MB on 2026-10-22 (a 512 MB heap; the driver ~690 MB).
    with IsolatedChild.start(command, Limits(memory_bytes=1536 * MB), cwd=work) as child:
        started = _read_json(marker, timeout=180, child=child)
        jvm = psutil.Process(started["jvm"])
        created = jvm.create_time()
        members = child.pids()
        assert jvm.pid in members
        assert jvm.name().lower() == "java.exe"
        assert _priorities(child, jvm.pid) == _low()
        assert _priorities(child, started["driver"]) == _low()
        checked = {pid: _priorities(child, pid) for pid in members}
        assert not {pid: found for pid, found in checked.items() if found not in (None, _low())}
    # Leaving the block ended the tree and returned only once every process had
    # exited, so the JVM is gone and nothing still holds its working folder.
    # psutil's wait also polls until Windows stops listing the terminated JVM's
    # id, which a slow machine can still do just after; allow the 10 seconds
    # close() itself waits (JVM sleeps 300 s).
    assert _ends_by(jvm.pid, created, time.monotonic() + 10)
    shutil.rmtree(work)


@pytest.mark.skipif(os.name == "nt", reason="the Linux and macOS fallback")
def test_posix_fallback() -> None:
    # The child exits with its own nice value: the parent's plus 10 (at most 19).
    command = [sys.executable, "-c", "import os, sys; sys.exit(os.nice(0))"]
    with IsolatedChild.start(command, SMALL) as child:
        assert child.wait(timeout=30) == min(os.nice(0) + 10, 19)
        assert child.peak_job_memory() == 0
