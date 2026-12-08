"""Where the lakehouse keeps its files, and the rules for writing them.

Everything lives under ``<data_dir>/lakehouse`` (spec Section 3)::

    bronze/<table>/                       Delta tables, append-only
    silver/<table>/                       Delta tables, replaced by each full refresh
    silver/_release.json                  the silver table versions readers pin (part 3c)
    _ckpt/b/<table>/<yyyymmdd>/           one streaming checkpoint per busy dataset and day
    _ckpt/b/<table>/all/                  one checkpoint for each small dataset
    _ckpt/s/<table>/<run_id>/             a refresh's stream on bronze, new each run (part 3c)
    _state/sealed/<table>/<yyyymmdd>.json sealed days with their file and row counts
    _state/optimized.json                 the sealed days ``lakehouse maintain`` compacted
    _state/silver.json                    what silver last read from bronze and wrote (part 3c)
    _state/silver_plan.json               the plan of a silver refresh not yet finished (part 3c)
    _runs/<run_id>.json                   one record per command run
    _spark/                               Spark's warehouse directory
    writer.lock                           one lakehouse writer at a time

A *checkpoint* is the folder where a Structured Streaming query remembers which
input files it has already processed, so a rerun picks up only new ones. Spark
nests files several levels deep inside it, and long paths are disabled on this
PC (Windows' limit is 260 characters), so the names here are deliberately short.
"""

from __future__ import annotations

import contextlib
import json
import os
import posixpath
import re
import secrets
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from filelock import FileLock, Timeout

from ridequeues.config import Settings

LAYERS = ("bronze", "silver")
TABLE_NAME = re.compile(r"[a-z][a-z0-9_]*")
LOCK_FILE = "writer.lock"
OWNER_FILE = "writer.owner.json"
# What `ridequeues demo` writes into a demo dataset; the live collector refuses one.
DEMO_MARKER = "demo.json"
REPLACE_ATTEMPTS = 5
REPLACE_RETRY_SECONDS = 0.1
# A drive letter at the start of a path, as in "D:/data" or a URI's "/D:/data".
_DRIVE = re.compile(r"/?([A-Za-z]):(?:/|$)")


class LakehouseBusy(RuntimeError):
    """Another lakehouse command holds the writer lock."""


class Lakehouse:
    """The paths of one data directory's lakehouse, ``<data_dir>/lakehouse``.

    Tables are addressed by path: there is no metastore (a catalog of table
    names); module 6 registers them in Databricks' Unity Catalog.
    """

    def __init__(self, settings: Settings) -> None:
        self.root = settings.lakehouse_dir
        self.runs = self.root / "_runs"
        self.spark_dir = self.root / "_spark"
        self.optimized = self.root / "_state" / "optimized.json"
        # Part 3c (silver_state.py, refresh.py): what silver last read and wrote,
        # the plan of a refresh under way, the release readers pin, and the
        # checkpoints of silver's streams on bronze.
        self.silver_state = self.root / "_state" / "silver.json"
        self.silver_plan = self.root / "_state" / "silver_plan.json"
        self.silver_release = self.root / "silver" / "_release.json"
        self.silver_checkpoints = self.root / "_ckpt" / "s"

    def bronze(self, table: str) -> Path:
        """A bronze table: landed rows unchanged, plus columns saying where they came from."""
        return self.root / "bronze" / _table(table)

    def silver(self, table: str) -> Path:
        """A silver table: one cleaned row per real-world fact."""
        return self.root / "silver" / _table(table)

    def checkpoint(self, table: str, day: date | None) -> Path:
        """One day's streaming checkpoint for a busy dataset, or ``all`` for a small one."""
        name = "all" if day is None else f"{day:%Y%m%d}"
        return self.checkpoints(table) / name

    def checkpoints(self, table: str) -> Path:
        """The folder holding every streaming checkpoint of one bronze table."""
        return self.root / "_ckpt" / "b" / _table(table)

    def seal(self, table: str, day: date) -> Path:
        """The marker saying a day is complete, so bronze stops looking at it."""
        return self.seals(table) / f"{day:%Y%m%d}.json"

    def seals(self, table: str) -> Path:
        """The folder holding one bronze table's seal markers."""
        return self.root / "_state" / "sealed" / _table(table)


def command_hint(settings: Settings, arguments: str) -> str:
    """A lakehouse command to paste, naming this dataset by its absolute path.

    Without ``--data-dir`` a command uses ``RQ_DATA_DIR`` or ``data/live``, the live
    dataset, so a hint always says which folder it is about.
    """
    folder = settings.data_dir.resolve().as_posix()
    if any(character.isspace() for character in folder):
        folder = f'"{folder}"'
    return f"`ridequeues --data-dir {folder} lakehouse {arguments}`"


def _table(name: str) -> str:
    """A table name, checked: it becomes a folder that ``lakehouse reset`` deletes."""
    if not TABLE_NAME.fullmatch(name):
        raise ValueError(f"Invalid lakehouse table name: {name!r}")
    return name


@contextlib.contextmanager
def writer_lock(lakehouse: Lakehouse, command: str) -> Iterator[None]:
    """Hold the lakehouse's single writer lock while ``command`` runs.

    One writer at a time: on Windows, Delta's log store makes a commit atomic only
    within one JVM, and two queries sharing a checkpoint would corrupt it. The
    lock never waits. A busy lakehouse raises ``LakehouseBusy`` at once, naming
    the holder from ``writer.owner.json`` (the CLI exits with code 2).
    """
    lakehouse.root.mkdir(parents=True, exist_ok=True)
    lock = FileLock(str(lakehouse.root / LOCK_FILE), timeout=0)
    owner = lakehouse.root / OWNER_FILE
    try:
        lock.acquire()
    except Timeout:
        raise LakehouseBusy(_busy_message(lakehouse)) from None
    try:
        # Written in place, not replaced: on Windows a replace fails while a refused
        # writer is reading the file, and the owner file is only informational.
        holder = {"pid": os.getpid(), "command": command, "started_at": _now().isoformat()}
        owner.write_text(json.dumps(holder), encoding="utf-8")
        yield
    finally:
        # A refused writer may be reading it right now (Windows then refuses the
        # delete); the next holder overwrites it, so never let that keep the lock.
        with contextlib.suppress(OSError):
            owner.unlink(missing_ok=True)
        lock.release()


def _busy_message(lakehouse: Lakehouse) -> str:
    try:
        holder = (lakehouse.root / OWNER_FILE).read_text(encoding="utf-8").strip()
    except OSError:
        holder = ""
    return (
        f"Another lakehouse command is writing to {lakehouse.root} "
        f"(owner: {holder or 'unknown, no readable ' + OWNER_FILE}); "
        "run this command again when it has finished"
    )


@dataclass
class RunRecord:
    """What one lakehouse command did, saved as ``_runs/<run_id>.json``.

    The command fills in ``counts`` (for example rows and days per table),
    ``errors`` (one dict per failure, such as a day that could not be read),
    ``timings`` (seconds per named step) and ``peak_rss_bytes`` (the most memory
    the Spark process tree used), then calls ``finish`` and ``save``. An isolated
    run (``supervisor.py``) also fills ``isolation``: its plan, its limits, each
    child and each guard stop. Arguments are saved as JSON, so dates and paths
    come back as text.
    """

    runs_dir: Path = field(repr=False, compare=False)
    run_id: str
    command: str
    args: dict[str, Any]
    started_at: datetime
    status: str = "running"
    finished_at: datetime | None = None
    duration_seconds: float | None = None
    timings: dict[str, float] = field(default_factory=dict)
    counts: dict[str, Any] = field(default_factory=dict)
    errors: list[dict[str, Any]] = field(default_factory=list)
    peak_rss_bytes: int | None = None
    isolation: dict[str, Any] | None = None
    # A monotonic clock for the duration: unlike the wall clock it never jumps.
    _clock: float = field(default_factory=time.monotonic, init=False, repr=False, compare=False)

    @classmethod
    def start(cls, lakehouse: Lakehouse, command: str, args: Mapping[str, Any]) -> RunRecord:
        """A new record; its id sorts by start time (UTC stamp plus 8 random hex digits)."""
        now = _now()
        return cls(
            runs_dir=lakehouse.runs,
            run_id=f"{now:%Y%m%dT%H%M%SZ}-{secrets.token_hex(4)}",
            command=command,
            args=dict(args),
            started_at=now,
        )

    def finish(self, status: str) -> None:
        """Record the outcome (for example ``succeeded`` or ``failed``) and the duration."""
        self.status = status
        self.finished_at = _now()
        self.duration_seconds = round(time.monotonic() - self._clock, 3)

    def to_json(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "command": self.command,
            "args": self.args,
            "status": self.status,
            "started_at": self.started_at.isoformat(),
            "finished_at": None if self.finished_at is None else self.finished_at.isoformat(),
            "duration_seconds": self.duration_seconds,
            "timings": self.timings,
            "counts": self.counts,
            "errors": self.errors,
            "peak_rss_bytes": self.peak_rss_bytes,
            "isolation": self.isolation,
        }

    def save(self) -> Path:
        """Write the record; a reader sees the old version or the new one, never half."""
        path = self.runs_dir / f"{self.run_id}.json"
        write_json(path, self.to_json())
        return path

    @classmethod
    def load(cls, path: Path) -> RunRecord:
        data = json.loads(path.read_text(encoding="utf-8"))
        finished = data["finished_at"]
        return cls(
            runs_dir=path.parent,
            run_id=data["run_id"],
            command=data["command"],
            args=data["args"],
            started_at=datetime.fromisoformat(data["started_at"]),
            status=data["status"],
            finished_at=None if finished is None else datetime.fromisoformat(finished),
            duration_seconds=data["duration_seconds"],
            timings=data["timings"],
            counts=data["counts"],
            errors=data["errors"],
            peak_rss_bytes=data["peak_rss_bytes"],
            isolation=data.get("isolation"),  # absent from records older than part 3b
        )


def write_json(path: Path, data: Mapping[str, Any], *, indent: int | None = 2) -> None:
    """Write ``data`` as JSON; a reader sees the old version or the new one, never half.

    For files only one process writes (run records, seal markers): a temporary
    file renamed over the target is then enough. The rename is retried briefly
    because on Windows it fails while a reader, such as ``lakehouse status``,
    has the file open. ``indent=None`` writes it on one line, for a file that
    can hold many thousands of values (a silver refresh's plan).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.stem}.{uuid4().hex[:8]}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(data, stream, indent=indent, default=str)
            stream.flush()
            os.fsync(stream.fileno())
        _replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _replace(source: Path, target: Path) -> None:
    """``os.replace``, retried a few times while Windows reports the target as in use."""
    for attempt in range(1, REPLACE_ATTEMPTS + 1):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempt == REPLACE_ATTEMPTS:
                raise
            time.sleep(REPLACE_RETRY_SECONDS * attempt)


def _now() -> datetime:
    return datetime.now(UTC)


def to_raw_relative(file_uri_or_path: str, raw_dir: Path) -> str:
    """A landed file's path relative to ``raw_dir``, with forward slashes.

    This is the form the compaction manifest uses, for example
    ``wait_times/park_id=160/dt=2026-10-22/<file>.parquet``. Spark names a file
    by URI (``file:/D:/data/raw/...`` or ``file:///...``, with characters such
    as spaces percent-encoded); Python code uses Windows or POSIX paths. A
    relative ``raw_dir`` is taken from the working directory, as Spark does.
    Raises ``ValueError`` for a file outside ``raw_dir``.
    """
    path = _absolute(file_uri_or_path)
    root = _absolute(str(raw_dir))
    # Windows compares paths without regard to case; POSIX file systems do not.
    windows = bool(_DRIVE.match(root) or _DRIVE.match(path))
    fold: Callable[[str], str] = str.casefold if windows else str
    root_parts = _parts(root)
    path_parts = _parts(path)
    inside = len(path_parts) > len(root_parts) and [
        fold(part) for part in path_parts[: len(root_parts)]
    ] == [fold(part) for part in root_parts]
    if not inside:
        raise ValueError(f"{file_uri_or_path} is not inside the raw folder {raw_dir}")
    return "/".join(path_parts[len(root_parts) :])


def _absolute(text: str) -> str:
    """An absolute path as text, with forward slashes and an upper-case drive letter."""
    if text[:5].lower() == "file:":
        parts = urlsplit(text)
        if parts.netloc not in ("", "localhost"):
            raise ValueError(f"Not a file on this computer: {text}")
        text = unquote(parts.path)
    text = text.replace("\\", "/")
    if not _DRIVE.match(text) and not text.startswith("/"):
        text = os.path.abspath(text).replace("\\", "/")
    drive = _DRIVE.match(text)
    if drive:
        text = f"{drive.group(1).upper()}:/{text[drive.end() :]}"
    # Resolve "." and ".." in the text only; the file need not exist.
    return posixpath.normpath(text)


def _parts(path: str) -> list[str]:
    return [part for part in path.split("/") if part]
