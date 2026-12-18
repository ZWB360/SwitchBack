"""Single-volume host process: Streamlit plus optional ingestion worker."""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
import threading
from contextlib import suppress
from pathlib import Path
from typing import Any

from ridequeues.config import Settings
from ridequeues.logging_setup import configure_logging

PROCESS_GROUPS = os.name == "posix"
WINDOWS_JOBS = os.name == "nt"


class _WindowsJob:
    """A non-inheritable kernel handle owns one service process tree.

    Microsoft documents that children inherit membership and closing the last
    KILL_ON_JOB_CLOSE handle terminates all members, including orphaned children.
    https://learn.microsoft.com/en-us/windows/win32/procthread/job-objects
    """

    def __init__(self) -> None:
        import ctypes
        from ctypes import wintypes

        class BasicLimits(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class ExtendedLimits(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", BasicLimits),
                ("IoInfo", ctypes.c_ulonglong * 6),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        # Win32-only ctypes attributes are resolved here, keeping Linux imports
        # and type checks independent of Windows-only typeshed declarations.
        self._ctypes: Any = ctypes
        self._kernel: Any = self._ctypes.WinDLL("kernel32", use_last_error=True)
        signatures = {
            "CreateJobObjectW": ([ctypes.c_void_p, wintypes.LPCWSTR], wintypes.HANDLE),
            "SetInformationJobObject": (
                [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD],
                wintypes.BOOL,
            ),
            "OpenProcess": ([wintypes.DWORD, wintypes.BOOL, wintypes.DWORD], wintypes.HANDLE),
            "AssignProcessToJobObject": ([wintypes.HANDLE, wintypes.HANDLE], wintypes.BOOL),
            "TerminateJobObject": ([wintypes.HANDLE, wintypes.UINT], wintypes.BOOL),
            "CloseHandle": ([wintypes.HANDLE], wintypes.BOOL),
        }
        for name, (arguments, result) in signatures.items():
            function = getattr(self._kernel, name)
            function.argtypes = arguments
            function.restype = result
        # NULL security attributes make the handle non-inheritable. No named job
        # and no breakaway flags: unrelated processes cannot join accidentally.
        self.handle: int | None = self._kernel.CreateJobObjectW(None, None)
        self._check(self.handle)
        limits = ExtendedLimits()
        limits.BasicLimitInformation.LimitFlags = 0x00002000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        try:
            self._check(
                self._kernel.SetInformationJobObject(
                    self.handle, 9, ctypes.byref(limits), ctypes.sizeof(limits)
                )
            )
        except BaseException:
            self.close()
            raise

    def _check(self, result: object) -> None:
        if not result:
            raise self._ctypes.WinError(self._ctypes.get_last_error())

    def assign(self, pid: int) -> None:
        process = self._kernel.OpenProcess(0x0101, False, pid)  # SET_QUOTA | TERMINATE
        self._check(process)
        try:
            self._check(self._kernel.AssignProcessToJobObject(self.handle, process))
        finally:
            self._kernel.CloseHandle(process)

    def terminate(self) -> None:
        if self.handle is not None:
            self._check(self._kernel.TerminateJobObject(self.handle, 1))

    def close(self) -> None:
        if self.handle is not None:
            self._check(self._kernel.CloseHandle(self.handle))
            self.handle = None


class _WindowsJobProcess(subprocess.Popen[bytes]):
    """Gate application startup until its bootstrap belongs to its kernel job.

    The base interpreter bypasses Windows venv launchers, which themselves spawn
    processes. -I -S prevents startup hooks before assignment. Before the gate is
    released this trusted bootstrap only reads stdin; supervisor death causes EOF.
    Once assigned, every worker/dbt descendant inherits job membership.
    """

    def __init__(self, command: list[str]) -> None:
        interpreter = Path(sys.base_prefix) / "python.exe"
        if not interpreter.is_file():
            raise RuntimeError("Windows supervision requires the base CPython interpreter")
        self.job = _WindowsJob()
        bootstrap = (
            "import sys; "
            "token=sys.stdin.buffer.read(1); "
            'sys.exit(125) if token != b"R" else None; '
            "import subprocess; "
            "sys.exit(subprocess.call(sys.argv[1:]))"
        )
        started = False
        try:
            super().__init__(
                [str(interpreter), "-I", "-S", "-c", bootstrap, *command],
                stdin=subprocess.PIPE,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            started = True
            self.job.assign(self.pid)
            assert self.stdin is not None
            self.stdin.write(b"R")
            self.stdin.close()
        except BaseException:
            try:
                self.job.close()
            finally:
                if started:
                    with suppress(OSError):
                        self.kill()
                    self.wait(timeout=10)
                    if self.stdin is not None:
                        with suppress(OSError):
                            self.stdin.close()
            raise


def _spawn_child(command: list[str]) -> subprocess.Popen[bytes]:
    if WINDOWS_JOBS:
        return _WindowsJobProcess(command)
    return subprocess.Popen(command, start_new_session=PROCESS_GROUPS)


def _stop_child(child: subprocess.Popen[bytes], *, force: bool = False) -> None:
    """Stop Windows kernel-owned jobs and whole process groups on Linux hosts."""
    if isinstance(child, _WindowsJobProcess):
        # This works even after the bootstrap/worker exited: descendants still
        # belong to the job and no PID tree reconstruction is required.
        child.job.terminate()
    elif PROCESS_GROUPS:
        kill_group = getattr(os, "killpg", None)
        if kill_group is None:
            raise RuntimeError("Process-group termination is unavailable on this platform")
        with suppress(ProcessLookupError):
            # Attribute lookup keeps this module importable/type-checkable on Windows.
            kill_group(child.pid, getattr(signal, "SIGKILL", 9) if force else signal.SIGTERM)
    else:
        child.kill() if force else child.terminate()


def main() -> int:
    configure_logging()
    # The one-command showcase is demo-first. Live hosting is an explicit setting.
    configured = Settings()
    demo = configured.is_demo if "is_demo" in configured.model_fields_set else True
    directory = (
        configured.data_dir
        if "data_dir" in configured.model_fields_set
        else Path("data/demo" if demo else "data/live")
    )
    if not demo and (directory / "demo.json").exists():
        raise ValueError("RQ_DATA_DIR contains demo data; choose a separate live directory")
    os.environ["RQ_DATA_DIR"] = str(directory)
    os.environ["RQ_IS_DEMO"] = str(demo).lower()
    settings = Settings(data_dir=directory, is_demo=demo)
    enable_collector = not demo and settings.enable_collector
    if enable_collector:
        # Validate before expensive bootstrapping or spawning any child process.
        settings.collector_user_agent()
    port = int(os.environ.get("PORT", "8501"))
    if not 1 <= port <= 65535:
        raise ValueError("PORT must be between 1 and 65535")
    if settings.dashboard_enabled and settings.api_enabled and settings.api_port == port:
        raise ValueError("API and dashboard ports must be different")
    has_any_child = any(
        (
            settings.dashboard_enabled,
            enable_collector,
            not demo and settings.enable_enrichment,
            settings.enable_backups,
            settings.api_enabled,
        )
    )
    if not has_any_child:
        raise ValueError(
            "No service workers enabled; enable RQ_DASHBOARD_ENABLED, RQ_API_ENABLED, "
            "or a background worker"
        )
    from ridequeues.ingestion.storage import initialize_raw
    from ridequeues.warehouse import build_warehouse, published_database

    if demo:
        from ridequeues.demo import generate_demo

        generate_demo(settings)
    else:
        initialize_raw(settings)
    try:
        published = published_database(settings)
    except FileNotFoundError:
        published = settings.warehouse_path
    if not published.exists():
        build_warehouse(settings)

    children: list[subprocess.Popen[bytes]] = []
    stopping = threading.Event()

    def shutdown(signum: int, frame: object) -> None:
        stopping.set()

    previous = {
        signum: signal.signal(signum, shutdown) for signum in (signal.SIGTERM, signal.SIGINT)
    }
    try:
        if settings.dashboard_enabled:
            children.append(
                _spawn_child(
                    [
                        sys.executable,
                        "-m",
                        "streamlit",
                        "run",
                        "app.py",
                        "--server.address=0.0.0.0",
                        f"--server.port={port}",
                        "--server.headless=true",
                        "--browser.gatherUsageStats=false",
                    ],
                )
            )
        if enable_collector:
            command = [
                sys.executable,
                "-m",
                "ridequeues.cli",
                "--data-dir",
                str(directory),
                "watch",
            ]
            if settings.separate_model_worker:
                command.append("--raw-only")
            children.append(
                _spawn_child(
                    command,
                )
            )
            if settings.separate_model_worker:
                children.append(
                    _spawn_child(
                        [
                            sys.executable,
                            "-m",
                            "ridequeues.cli",
                            "--data-dir",
                            str(directory),
                            "model-watch",
                        ],
                    )
                )
        for enabled, job_command in (
            (not demo and settings.enable_enrichment, "enrichment-watch"),
            (settings.enable_backups, "backup-watch"),
            (settings.api_enabled, "api"),
        ):
            if enabled:
                children.append(
                    _spawn_child(
                        [
                            sys.executable,
                            "-m",
                            "ridequeues.cli",
                            "--data-dir",
                            str(directory),
                            job_command,
                        ],
                    )
                )
        while not stopping.wait(1):
            for child in children:
                if child.poll() is not None:
                    logging.error("A service process exited with code %s", child.returncode)
                    return child.returncode or 1
        return 0
    finally:
        try:
            for child in children:
                if isinstance(child, _WindowsJobProcess) or PROCESS_GROUPS or child.poll() is None:
                    _stop_child(child)
            for child in children:
                try:
                    child.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    _stop_child(child, force=True)
                    child.wait()
        finally:
            try:
                for child in children:
                    if isinstance(child, _WindowsJobProcess):
                        child.job.close()
            finally:
                for signum, handler in previous.items():
                    signal.signal(signum, handler)


if __name__ == "__main__":
    raise SystemExit(main())
