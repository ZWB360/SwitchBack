"""Run lakehouse work in a child process that cannot crowd out the live service.

The live service (the collector, the dashboard and the dbt builds) shares this PC
with the lakehouse. A Spark run is a tree of processes that start each other: the
Python driver, the Java virtual machine (JVM) and Python workers. This module
starts such a tree so that, on Windows:

- **Its memory is capped.** The tree lives in a *job object*, a kernel object that
  groups processes and applies limits to the whole group.
  ``JOB_OBJECT_LIMIT_JOB_MEMORY`` caps the memory the tree may *commit* (memory
  Windows has promised to back with RAM or the page file). Past the cap an
  allocation fails inside the tree, as a Python ``MemoryError`` or a fatal JVM
  error, instead of pushing the service's pages out to the page file.
- **It loses every contest.** CPU priority class idle, I/O priority very low and
  memory priority 1 (very low), each strictly below the service's below normal,
  low and 2 (measured on 2026-10-23). When RAM runs short, Windows trims the pages
  of lower memory priority first.
- **It cannot outlive its parent.** ``JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`` ends
  every process in the job when the last handle to the job closes, which the
  kernel does when the parent exits, however it exits.

Processes inherit job membership and priorities only when they are created. The
venv's ``python.exe`` is a launcher that starts the real interpreter about 12 ms
after it starts itself, so assigning the launcher to a job any later than that
misses the interpreter, the JVM and the workers (probed: 5 of 5 escaped at 20 ms).
Hence the *gate*: the parent starts the base interpreter with ``-I -S`` (ignore
``PYTHON*`` variables, skip the ``site`` module, so nothing else runs first) on a
few lines that block reading one byte from stdin. While the gate waits, the parent
lowers its priorities and assigns it to the job, then writes the byte; the gate
starts the real command, which is born into the job with the low priorities, as
is everything it starts. This is the supervisor's ``_WindowsJobProcess``
(``service.py``), copied rather than shared so the live service's code stays
untouched (spec Section 2).

On Linux and macOS the child only gets a higher ``nice`` value (a lower CPU
priority): there is no job object there, so no cap.

https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects
"""

from __future__ import annotations

import ctypes
import functools
import os
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self

import psutil

CpuPriority = Literal["idle", "below_normal"]
IoPriority = Literal["very_low"]

# Windows priority classes, as SetPriorityClass (and psutil's nice) take them.
_CPU_CLASSES: dict[str, int] = {
    "idle": 0x0040,  # IDLE_PRIORITY_CLASS
    "below_normal": 0x4000,  # BELOW_NORMAL_PRIORITY_CLASS
}
# psutil's Windows I/O priorities: 0 very low, 1 low, 2 normal, 3 high.
_IO_PRIORITIES: dict[str, int] = {"very_low": 0}

# The service's supervisor uses the same gate (service._WindowsJobProcess).
_GATE = (
    "import sys; "
    "token=sys.stdin.buffer.read(1); "
    'sys.exit(125) if token != b"R" else None; '
    "import subprocess; "
    "sys.exit(subprocess.call(sys.argv[1:]))"
)

_JOB_OBJECT_LIMIT_JOB_MEMORY = 0x0200
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
_JOB_OBJECT_BASIC_PROCESS_ID_LIST = 3  # JOBOBJECTINFOCLASS values
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
_PROCESS_TERMINATE = 0x0001  # process access rights
_PROCESS_SET_QUOTA = 0x0100
_PROCESS_SET_INFORMATION = 0x0200
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_SYNCHRONIZE = 0x00100000
_PROCESS_MEMORY_PRIORITY = 0  # PROCESS_INFORMATION_CLASS ProcessMemoryPriority
_ERROR_MORE_DATA = 234

# WinDLL, WinError and get_last_error exist only on Windows; reaching them through
# an untyped name keeps type checks on Linux independent of Windows-only stubs.
_ctypes: Any = ctypes


@dataclass(frozen=True)
class Limits:
    """What an isolated child may use: a cap on its tree's memory, and its priorities.

    ``memory_bytes`` caps the memory the whole tree commits. ``cpu`` is the CPU
    priority class: idle, or below normal if the pilot shows idle starves Spark
    (spec decision E2). ``io`` is the I/O priority and ``memory_priority`` the
    memory priority, from 1 (very low) to 5 (normal). The defaults are each
    strictly below the live service's (below normal, low and 2).
    """

    memory_bytes: int
    cpu: CpuPriority = "idle"
    io: IoPriority = "very_low"
    memory_priority: int = 1

    def __post_init__(self) -> None:
        if self.memory_bytes <= 0:
            raise ValueError(f"memory_bytes must be positive, not {self.memory_bytes}")
        if self.cpu not in _CPU_CLASSES:
            raise ValueError(f"cpu must be one of {sorted(_CPU_CLASSES)}, not {self.cpu!r}")
        if self.io not in _IO_PRIORITIES:
            raise ValueError(f"io must be one of {sorted(_IO_PRIORITIES)}, not {self.io!r}")
        if not 1 <= self.memory_priority <= 5:
            raise ValueError(f"memory_priority must be 1 to 5, not {self.memory_priority}")


class IsolatedChild:
    """A command running as an isolated child: capped, at low priority, tied to us.

    Start one with :meth:`start`. Leaving its ``with`` block, or :meth:`close`,
    ends whatever still runs in it.
    """

    def __init__(self, process: subprocess.Popen[bytes], job: _WindowsJob | None) -> None:
        self._process = process
        self._job = job
        self._peak = 0  # the job's peak, kept when the job closes; always 0 off Windows

    @classmethod
    def start(
        cls,
        command: Sequence[str],
        limits: Limits,
        *,
        cwd: str | Path | None = None,
        env: Mapping[str, str] | None = None,
        stdout: int | None = None,
    ) -> IsolatedChild:
        """Start ``command`` behind the gate in a new job, then release it.

        ``stdout`` is the standard output of the child's whole tree, as
        ``subprocess.Popen`` takes it (a file descriptor, or ``subprocess.DEVNULL``);
        None shares this process's. A failure before the release ends the gate and
        closes the job: no process is left behind and ``command`` never runs.
        """
        arguments = list(command)
        if not arguments:
            raise ValueError("An isolated child needs a command")
        if os.name != "nt":
            process = subprocess.Popen(
                arguments, cwd=cwd, env=env, stdout=stdout, preexec_fn=_nice_child
            )
            return cls(process, None)
        return cls(*_start_gated(arguments, limits, cwd=cwd, env=env, stdout=stdout))

    @property
    def pid(self) -> int:
        """The gate's process id (on Linux and macOS, the command's)."""
        return self._process.pid

    def wait(self, timeout: float | None = None) -> int:
        """Wait for the command to end and return its exit code.

        Raises ``subprocess.TimeoutExpired`` if it still runs after ``timeout`` seconds.
        """
        return self._process.wait(timeout)

    def terminate(self, exit_code: int = 1) -> None:
        """End every process of the child at once (``TerminateJobObject``).

        Each ends with ``exit_code``, and this returns once each has exited (at
        most about 10 seconds), so none still holds a file. On Linux and macOS
        only the command itself is killed; PySpark's JVM ends when its driver's
        pipe closes.
        """
        if self._job is not None:
            self._job.end(exit_code, timeout=10)
        elif self._process.poll() is None:
            self._process.kill()
            self._process.wait(timeout=10)

    def peak_job_memory(self) -> int:
        """The most memory the child's processes have committed together, in bytes.

        This is the job's ``PeakJobMemoryUsed``, the quantity the cap limits. It
        ends at or above the cap when the cap refused an allocation. 0 on Linux
        and macOS, which have no job.
        """
        return self._job.peak_memory() if self._job is not None else self._peak

    def pids(self) -> list[int]:
        """The child's processes now: on Windows, every member of its job."""
        if self._job is not None:
            return self._job.pids()
        if os.name == "nt" or self._process.poll() is not None:
            return []  # closed, or ended
        try:
            root = psutil.Process(self._process.pid)
            return [root.pid, *(process.pid for process in root.children(recursive=True))]
        except psutil.NoSuchProcess:
            return []

    def contains(self, pid: int) -> bool:
        """Whether process ``pid`` belongs to the child (on Windows, ``IsProcessInJob``).

        Raises ``OSError`` on Windows when that process cannot be opened, for
        example because it has ended.
        """
        if self._job is not None:
            return self._job.contains(pid)
        return pid in self.pids()

    def close(self) -> None:
        """End whatever still runs in the child and release its job; safe to repeat.

        Like :meth:`terminate`, this returns once the processes it ended have
        exited (at most about 10 seconds), so none still holds a file or its
        working folder.
        """
        job, self._job = self._job, None
        if job is not None:
            try:
                job.end(1, timeout=10)
                self._peak = job.peak_memory()
            finally:
                job.close()  # KILL_ON_JOB_CLOSE would end anything still in the job
        if self._process.poll() is None:
            with suppress(OSError):
                self._process.kill()
        self._process.wait(timeout=10)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()


@contextmanager
def lowered(limits: Limits) -> Iterator[None]:
    """Run this process at an isolated child's priorities for a while, then restore its own.

    For work a parent must do itself before any child exists, such as a live
    check's pin and selection, which read the whole compaction manifest: the
    CPU, I/O and memory priorities of ``limits`` (not its cap), on Windows only.
    Elsewhere nothing changes, since a raised ``nice`` value cannot be lowered
    again without privileges.
    """
    if os.name != "nt":
        yield
        return
    process = psutil.Process()
    cpu, io, memory = process.nice(), process.ionice(), memory_priority(process.pid)
    _lower_priorities(process.pid, limits)
    try:
        yield
    finally:
        process.nice(cpu)
        process.ionice(io)
        _set_memory_priority(process.pid, memory)


def memory_priority(pid: int) -> int:
    """A process's memory priority, from 1 (very low) to 5 (normal); Windows only.

    psutil reads CPU and I/O priorities but not this one, so kernel32's
    ``GetProcessInformation`` reads it.
    """
    value = ctypes.c_uint32()  # MEMORY_PRIORITY_INFORMATION holds one ULONG
    with _opened(pid, _PROCESS_QUERY_LIMITED_INFORMATION) as process:
        _check(
            _kernel32().GetProcessInformation(
                process, _PROCESS_MEMORY_PRIORITY, ctypes.byref(value), ctypes.sizeof(value)
            )
        )
    return int(value.value)


def _start_gated(
    command: list[str],
    limits: Limits,
    *,
    cwd: str | Path | None,
    env: Mapping[str, str] | None,
    stdout: int | None = None,
) -> tuple[subprocess.Popen[bytes], _WindowsJob]:
    """Start the gate, lower it, put it in a new capped job, then release it.

    The command inherits the gate's standard output, ``stdout``.
    """
    interpreter = Path(sys.base_prefix) / "python.exe"
    if not interpreter.is_file():
        raise RuntimeError(f"Isolated runs need the base Python interpreter, {interpreter}")
    job = _WindowsJob(limits.memory_bytes)
    gate: subprocess.Popen[bytes] | None = None
    try:
        gate = subprocess.Popen(
            [str(interpreter), "-I", "-S", "-c", _GATE, *command],
            stdin=subprocess.PIPE,
            stdout=stdout,
            cwd=cwd,
            env=env,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        # Priorities before the job: CREATE_NO_WINDOW gives the gate a hidden
        # console, whose host process (conhost.exe) starts while the gate starts
        # up and takes the gate's job and priorities as they are at that moment.
        # In this order, nothing can join the job at the default priorities.
        _lower_priorities(gate.pid, limits)
        job.assign(gate.pid)
        assert gate.stdin is not None
        gate.stdin.write(b"R")
        gate.stdin.close()
    except BaseException:
        try:
            job.close()
        finally:
            if gate is not None:
                with suppress(OSError):
                    gate.kill()
                gate.wait(timeout=10)
                if gate.stdin is not None:
                    with suppress(OSError):
                        gate.stdin.close()
        raise
    return gate, job


def _lower_priorities(pid: int, limits: Limits) -> None:
    """Set the CPU, I/O and memory priorities that a process's descendants inherit."""
    process = psutil.Process(pid)
    process.nice(_CPU_CLASSES[limits.cpu])
    process.ionice(_IO_PRIORITIES[limits.io])
    _set_memory_priority(pid, limits.memory_priority)


def _set_memory_priority(pid: int, priority: int) -> None:
    """Set a process's memory priority, 1 (very low) to 5 (normal); Windows only."""
    value = ctypes.c_uint32(priority)  # MEMORY_PRIORITY_INFORMATION
    with _opened(pid, _PROCESS_SET_INFORMATION) as handle:
        _check(
            _kernel32().SetProcessInformation(
                handle, _PROCESS_MEMORY_PRIORITY, ctypes.byref(value), ctypes.sizeof(value)
            )
        )


def _nice_child() -> None:
    """Lower the child's CPU priority before its command starts (Linux and macOS)."""
    if sys.platform != "win32":
        os.nice(10)


class _BasicLimits(ctypes.Structure):
    """``JOBOBJECT_BASIC_LIMIT_INFORMATION``, in fixed-width fields of the Windows layout."""

    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", ctypes.c_uint32),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", ctypes.c_uint32),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", ctypes.c_uint32),
        ("SchedulingClass", ctypes.c_uint32),
    ]


class _ExtendedLimits(ctypes.Structure):
    """``JOBOBJECT_EXTENDED_LIMIT_INFORMATION``: the limits and the memory peaks."""

    _fields_ = [
        ("BasicLimitInformation", _BasicLimits),
        ("IoInfo", ctypes.c_uint64 * 6),  # IO_COUNTERS
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


def _process_id_list(capacity: int) -> Any:
    """An empty ``JOBOBJECT_BASIC_PROCESS_ID_LIST`` with room for ``capacity`` ids."""

    class ProcessIdList(ctypes.Structure):
        _fields_ = [
            ("NumberOfAssignedProcesses", ctypes.c_uint32),
            ("NumberOfProcessIdsInList", ctypes.c_uint32),
            ("ProcessIdList", ctypes.c_size_t * capacity),
        ]

    return ProcessIdList()


class _WindowsJob:
    """One job object: a cap on its processes' committed memory, ended with its handle."""

    def __init__(self, memory_bytes: int) -> None:
        self._kernel = _kernel32()
        # NULL security attributes make the handle non-inheritable, so no child
        # holds the job open; no name, so no other process can open it; and no
        # breakaway flags, so no member can start a process outside it.
        handle = self._kernel.CreateJobObjectW(None, None)
        _check(handle)
        self.handle: int | None = handle
        limits = _ExtendedLimits()
        limits.BasicLimitInformation.LimitFlags = (
            _JOB_OBJECT_LIMIT_JOB_MEMORY | _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        )
        limits.JobMemoryLimit = memory_bytes
        try:
            _check(
                self._kernel.SetInformationJobObject(
                    handle,
                    _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    ctypes.byref(limits),
                    ctypes.sizeof(limits),
                )
            )
        except BaseException:
            self.close()
            raise

    def assign(self, pid: int) -> None:
        """Put a process in the job: everything it starts from now on is born in it."""
        with _opened(pid, _PROCESS_SET_QUOTA | _PROCESS_TERMINATE) as process:
            _check(self._kernel.AssignProcessToJobObject(self.handle, process))

    def contains(self, pid: int) -> bool:
        member = ctypes.c_int32()
        with _opened(pid, _PROCESS_QUERY_LIMITED_INFORMATION) as process:
            _check(self._kernel.IsProcessInJob(process, self.handle, ctypes.byref(member)))
        return bool(member.value)

    def peak_memory(self) -> int:
        info = _ExtendedLimits()
        _check(
            self._kernel.QueryInformationJobObject(
                self.handle,
                _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(info),
                ctypes.sizeof(info),
                None,
            )
        )
        return int(info.PeakJobMemoryUsed)

    def pids(self) -> list[int]:
        capacity = 32
        while True:
            listing = _process_id_list(capacity)
            listed = self._kernel.QueryInformationJobObject(
                self.handle,
                _JOB_OBJECT_BASIC_PROCESS_ID_LIST,
                ctypes.byref(listing),
                ctypes.sizeof(listing),
                None,
            )
            count = listing.NumberOfProcessIdsInList
            if listed and count == listing.NumberOfAssignedProcesses:
                return [int(pid) for pid in listing.ProcessIdList[:count]]
            if not listed:
                error = _ctypes.get_last_error()
                if error != _ERROR_MORE_DATA:
                    raise _ctypes.WinError(error)
            # More members than room: ask again with enough room for all of them.
            capacity = max(2 * capacity, listing.NumberOfAssignedProcesses + 8)

    def end(self, exit_code: int, timeout: float) -> None:
        """Terminate every member, then wait up to ``timeout`` seconds for each to exit.

        Terminating is asynchronous, and the job stops listing a process as soon
        as it is told to end, before it has exited (probed: a terminated JVM
        still held its working folder). So this opens each member first and then
        waits on its own handle.
        """
        exiting = [
            process
            for process in (
                self._kernel.OpenProcess(_SYNCHRONIZE, False, pid) for pid in self.pids()
            )
            if process  # None once a process has ended since the listing
        ]
        try:
            _check(self._kernel.TerminateJobObject(self.handle, exit_code))
            deadline = time.monotonic() + timeout
            for process in exiting:
                remaining = max(0.0, deadline - time.monotonic())
                self._kernel.WaitForSingleObject(process, int(remaining * 1000))
        finally:
            for process in exiting:
                self._kernel.CloseHandle(process)

    def close(self) -> None:
        if self.handle is not None:
            handle, self.handle = self.handle, None
            _check(self._kernel.CloseHandle(handle))


@functools.cache
def _kernel32() -> Any:
    """kernel32, with the C signatures of the functions this module calls."""
    kernel = _ctypes.WinDLL("kernel32", use_last_error=True)
    handle, dword, boolean = ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int32
    signatures: dict[str, tuple[list[Any], Any]] = {
        "CreateJobObjectW": ([ctypes.c_void_p, ctypes.c_wchar_p], handle),
        "SetInformationJobObject": ([handle, ctypes.c_int, ctypes.c_void_p, dword], boolean),
        "QueryInformationJobObject": (
            [handle, ctypes.c_int, ctypes.c_void_p, dword, ctypes.c_void_p],
            boolean,
        ),
        "AssignProcessToJobObject": ([handle, handle], boolean),
        "TerminateJobObject": ([handle, ctypes.c_uint], boolean),
        "IsProcessInJob": ([handle, handle, ctypes.POINTER(boolean)], boolean),
        "OpenProcess": ([dword, boolean, dword], handle),
        "SetProcessInformation": ([handle, ctypes.c_int, ctypes.c_void_p, dword], boolean),
        "GetProcessInformation": ([handle, ctypes.c_int, ctypes.c_void_p, dword], boolean),
        "WaitForSingleObject": ([handle, dword], dword),
        "CloseHandle": ([handle], boolean),
    }
    for name, (arguments, result) in signatures.items():
        function = getattr(kernel, name)
        function.argtypes = arguments
        function.restype = result
    return kernel


def _check(result: object) -> None:
    """Raise the calling thread's last Windows error if a kernel32 call failed."""
    if not result:
        raise _ctypes.WinError(_ctypes.get_last_error())


@contextmanager
def _opened(pid: int, access: int) -> Iterator[int]:
    """A handle to process ``pid`` with ``access`` rights, closed afterwards."""
    kernel = _kernel32()
    process = kernel.OpenProcess(access, False, pid)
    _check(process)
    try:
        yield process
    finally:
        kernel.CloseHandle(process)
