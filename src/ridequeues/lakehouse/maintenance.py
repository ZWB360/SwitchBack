"""Look after the lakehouse: report on it, check it, compact and clean it, reset it.

These are the engines of ``ridequeues lakehouse status``, ``check``, ``maintain``
and ``reset`` (spec Section 7); ``lakehouse/cli.py`` adds the writer lock, the run
record and the printing. Four Delta Lake operations do most of the work:

- ``DESCRIBE HISTORY`` lists a table's commits, newest first. Every write is a
  numbered *version* in the table's transaction log (its ``_delta_log`` folder).
- ``OPTIMIZE ... WHERE <partition filter>`` rewrites the small files of the
  partitions it names as a few large ones, in one commit, and leaves every other
  partition alone. Readers see the old files or the new ones, never a mix, and
  the old files stay on disk for *time travel* (reading an older version).
- ``VACUUM`` deletes the files no version inside the retention period needs:
  files a later commit replaced (by ``OPTIMIZE`` or a full refresh) and the
  leftovers of failed writes. The lakehouse keeps Delta's default retention of
  7 days; Delta's retention check, which stays on, refuses anything shorter.
- ``VACUUM ... DRY RUN`` lists what ``VACUUM`` would delete, deleting nothing.

``status`` and ``check`` only read. ``maintain`` and ``reset`` write, so their
caller holds the writer lock (``layout.writer_lock``).
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import tempfile
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from ridequeues.config import Settings
from ridequeues.lakehouse import duckdb_delta, evidence
from ridequeues.lakehouse.bronze import PARTITION_COLUMN, _describe, file_counts, root_change
from ridequeues.lakehouse.equivalence import TABLES as SILVER_TABLES
from ridequeues.lakehouse.layout import (
    LAYERS,
    OWNER_FILE,
    Lakehouse,
    _absolute,
    command_hint,
    write_json,
)
from ridequeues.lakehouse.sources import (
    EVIDENCE,
    EVIDENCE_TABLES,
    SOURCES,
    BronzeSource,
    day_files,
    source_days,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

# reset moves each piece to "<name>.deleting-<UTC time>" before removing it.
DELETING = ".deleting-"
# DuckDB only counts rows here; this PC's memory belongs to the live service first.
DUCKDB_MEMORY = "1GB"
DUCKDB_THREADS = 2
EXAMPLES = 5  # file names a problem quotes


def layer_tables(layer: str, names: Sequence[str] | None) -> list[str]:
    """The tables of ``layer`` that ``names`` picks, checked, in the lakehouse's order.

    Bronze tables are named after the raw datasets they land, then come the two
    evidence folders, whose files land in two tables they share; silver has its
    six tables. No names means every table of the layer, as ``reset`` takes it;
    ``lakehouse bronze`` chooses its own default (``bronze_tables``).
    """
    if layer == "bronze":
        known = [*SOURCES, *EVIDENCE]
    elif layer == "silver":
        known = list(SILVER_TABLES)
    else:
        raise ValueError(f"Unknown lakehouse layer {layer!r}; the layers are {', '.join(LAYERS)}")
    if not names:
        return known
    unknown = [name for name in names if name not in known]
    if unknown:
        raise ValueError(
            f"No {layer} table named {', '.join(unknown)}; the {layer} tables are "
            f"{', '.join(known)}"
        )
    return [name for name in known if name in names]


def bronze_tables(names: Sequence[str] | None) -> list[str]:
    """What ``lakehouse bronze`` lands: ``names``, checked, or else the nine Parquet datasets.

    The evidence folders land only when named, as in ``bronze.run_bronze``. Their
    backfill is the largest, and it runs last, after the Parquet one and a
    passing live check (3c spec Section 6), so a plain ``bronze``, ``--live``
    included, never starts it.
    """
    return layer_tables("bronze", names or list(SOURCES))


def tables(lakehouse: Lakehouse) -> list[tuple[str, str, Path]]:
    """Every table the lakehouse can hold, as ``(layer, name, path)``, bronze first."""
    return [
        *(("bronze", name, lakehouse.bronze(name)) for name in SOURCES),
        *(("silver", name, lakehouse.silver(name)) for name in SILVER_TABLES),
    ]


def is_table(path: Path) -> bool:
    """Whether a Delta table lives at ``path``: it has a transaction log."""
    return (path / "_delta_log").is_dir()


def delta_name(path: Path) -> str:
    """How Spark SQL names the Delta table at ``path``: ``delta.`<absolute path>```."""
    return "delta.`" + _absolute(str(path)).replace("`", "``") + "`"


# --- status -------------------------------------------------------------------------


def status(settings: Settings, spark: SparkSession) -> dict[str, Any]:
    """What ``lakehouse status`` prints: each table's state and size, and the last run.

    For each table that exists: its latest version; its rows; the data files of
    the current version and their bytes; the files and bytes ``VACUUM`` would
    delete now (a dry run, so nothing is deleted); and every byte in its folder,
    older versions and the transaction log included. Each busy bronze table
    also lists its sealed days. ``writer`` is the command holding the writer
    lock (from its owner file), or None, and ``last_run`` the newest run
    record; either says ``"stale": true`` when its process is gone (``_writer``).
    Changes nothing.
    """
    lakehouse = Lakehouse(settings)
    writer = _writer(lakehouse)
    report: dict[str, Any] = {
        "lakehouse": str(lakehouse.root),
        "writer": writer,
        "bronze": {},
        "silver": {},
        "last_run": _last_run(lakehouse, writer),
    }
    for layer, name, path in tables(lakehouse):
        entry: dict[str, Any] = _table_status(spark, path) if is_table(path) else {"exists": False}
        if layer == "bronze" and SOURCES[name].per_day:
            entry["sealed_days"] = day_ranges(seals(lakehouse, name))
        report[layer][name] = entry
    return report


def _table_status(spark: SparkSession, path: Path) -> dict[str, Any]:
    table = delta_name(path)
    latest = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    # DESCRIBE DETAIL describes the current version: its file count and bytes.
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    if latest is None or detail is None:
        raise RuntimeError(f"The Delta table at {path} has no commit")
    deletable = vacuum_dry_run(spark, path)
    return {
        "exists": True,
        "version": int(latest["version"]),
        "rows": spark.read.format("delta").load(_absolute(str(path))).count(),
        "files": int(detail["numFiles"]),
        "bytes": int(detail["sizeInBytes"]),
        "vacuum_files": len(deletable),
        "vacuum_bytes": sum(deletable.values()),
        "disk_bytes": disk_bytes(path),
    }


def vacuum_dry_run(spark: SparkSession, path: Path) -> dict[Path, int]:
    """The files ``VACUUM`` would delete now, with their sizes; deletes nothing.

    Delta lists them as file URIs (``file:/D:/...``), without sizes.
    """
    found: dict[Path, int] = {}
    for row in spark.sql(f"VACUUM {delta_name(path)} DRY RUN").collect():
        file = Path(_absolute(row["path"]))
        try:
            found[file] = file.stat().st_size
        except FileNotFoundError:  # deleted since Delta listed it
            found[file] = 0
    return found


def disk_bytes(path: Path) -> int:
    """The bytes of every file under ``path``."""
    total = 0
    for folder, _, names in os.walk(path):
        for name in names:
            with contextlib.suppress(OSError):  # removed while walking
                total += os.stat(os.path.join(folder, name)).st_size
    return total


def day_ranges(days: Iterable[date]) -> dict[str, Any]:
    """Days as their count and runs of consecutive days: ``2026-10-01 to 2026-10-20``."""
    ordered = sorted(days)
    runs: list[list[date]] = []
    for day in ordered:
        if runs and day - runs[-1][1] == timedelta(days=1):
            runs[-1][1] = day
        else:
            runs.append([day, day])
    return {
        "count": len(ordered),
        "ranges": [str(first) if first == last else f"{first} to {last}" for first, last in runs],
    }


def _writer(lakehouse: Lakehouse) -> dict[str, Any] | None:
    """The writer lock's holder, from its owner file, with ``stale`` when its process is gone.

    A command removes the owner file when it ends. One killed hard (its window
    closed, ``taskkill /f``, a crash) leaves the file behind, although the
    operating system releases the lock itself.
    """
    owner = _read_json(lakehouse.root / OWNER_FILE)
    if owner is not None:
        owner["stale"] = not _running(owner)
    return owner


def _running(owner: dict[str, Any]) -> bool:
    """Whether the owner's process still runs: its pid, started before it took the lock."""
    try:
        process = psutil.Process(int(owner["pid"]))
        took = datetime.fromisoformat(owner["started_at"]).timestamp()
        # A process started after the lock was taken only reuses a dead holder's pid.
        # (A second's leeway for clocks that round.)
        return bool(process.create_time() <= took + 1)
    except (psutil.Error, KeyError, TypeError, ValueError):
        return False


def _last_run(lakehouse: Lakehouse, writer: dict[str, Any] | None) -> dict[str, Any] | None:
    """The newest run record (run ids sort by start time), ``stale`` if killed mid-run.

    Only the lock's holder writes run records, so a record still ``running``
    while no live process holds the lock belongs to a command that was killed.
    """
    records = sorted(lakehouse.runs.glob("*.json"))
    record = _read_json(records[-1]) if records else None
    killed = writer is None or writer["stale"]
    if record is not None and record.get("status") == "running" and killed:
        record["stale"] = True
    return record


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):  # missing, or being replaced right now
        return None
    return data


# --- check --------------------------------------------------------------------------


@dataclass(frozen=True)
class Problem:
    """One thing ``lakehouse check`` found wrong."""

    table: str  # such as "bronze.wait_times"
    day: date | None  # the day it concerns, or None for the whole table
    problem: str  # a short code, such as "seal_mismatch"
    detail: str  # what was found, and what to do about it

    def to_json(self) -> dict[str, Any]:
        day = None if self.day is None else str(self.day)
        return {"table": self.table, "day": day, "problem": self.problem, "detail": self.detail}


@dataclass
class CheckReport:
    """What ``lakehouse check`` found; ``tables`` has each table's rows, Spark's and DuckDB's."""

    problems: list[Problem] = field(default_factory=list)
    tables: dict[str, dict[str, int]] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return not self.problems

    def add(self, table: str, day: date | None, problem: str, detail: str) -> None:
        self.problems.append(Problem(table, day, problem, detail))

    def to_json(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "problems": [problem.to_json() for problem in self.problems],
            "tables": self.tables,
        }


def check(settings: Settings, spark: SparkSession) -> CheckReport:
    """Everything ``lakehouse check`` verifies; no problems means all is well.

    - **The ledger** of each day that is not sealed (not sealed yet, or
      reopened): the raw files on disk against the distinct ``_source_file``
      values bronze holds for the day. An empty raw file (a poll with no rides)
      lands no row, so it may be absent from bronze; a file with rows may not.
      A small dataset's ledger covers all its days.
    - **Each file once**, on every day, sealed or not: no raw file's rows landed
      twice (``bronze.file_counts``), as they would after a lost checkpoint.
    - **Each seal** against the table (the day's rows and distinct files) and
      against the disk (the day's raw files), as counted when it was sealed.
      Bronze skips a sealed day, so a file that lands in one later waits for
      ``lakehouse bronze --reopen``; this is how you find out.
    - **Checkpoints**: a day bronze holds rows of keeps its checkpoint, or its
      next query (after a reopen, say) would ingest every file again; and
      checkpoints or seals without their table would make bronze skip files.
      The raw folder the checkpoints remember is today's, or the dataset moved
      and bronze refuses to run.
    - **The JSON evidence** (part 3c): each body against the checksum its
      metadata recorded, each body beside its metadata, the raw files of each
      day that is not sealed, and each Queue-Times poll against bronze
      ``wait_times`` and ``collection_log`` (``evidence.check``).
    - **Silver**: one row per key, each table's grain (spec Section 5), except
      ``ride_versions``, which has none: dbt's versions can overlap, so
      ``ride_key`` may repeat (part 3b's spec Section 4). A reading in two
      overlapping versions repeats in ``wait_readings``, which is reported.
    - **DuckDB** reads every table of the nine datasets and silver, and counts
      the rows Spark counts.

    Reads only, and takes no lock. It lists each day's raw folders: an open
    day's to compare names, a sealed day's to count files.
    """
    lakehouse = Lakehouse(settings)
    report = CheckReport()
    for source in SOURCES.values():
        _check_bronze(settings, spark, lakehouse, source, report)
    _check_evidence(settings, spark, lakehouse, report)
    for name, comparison in SILVER_TABLES.items():
        keys = comparison.keys if comparison.unique else None
        _check_silver(spark, lakehouse.silver(name), f"silver.{name}", keys, report)
    _check_duckdb(lakehouse, report)
    return report


def _check_bronze(
    settings: Settings,
    spark: SparkSession,
    lakehouse: Lakehouse,
    source: BronzeSource,
    report: CheckReport,
) -> None:
    name = f"bronze.{source.table}"
    path = lakehouse.bronze(source.table)
    sealed = seals(lakehouse, source.table)
    checkpoints = _folder_names(lakehouse.checkpoints(source.table))
    frame = spark.read.format("delta").load(_absolute(str(path))) if is_table(path) else None
    per_day: dict[date, DayCounts] = {}
    reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
    changed = root_change(settings, source)
    if changed is not None:
        report.add(name, None, "raw_root_changed", changed)
    if frame is not None:
        per_day = _day_counts(frame)
        report.tables[name] = {"rows": sum(counts.rows for counts in per_day.values())}
    elif checkpoints or sealed:
        report.add(
            name,
            None,
            "orphaned_state",
            f"The table is missing, but {len(checkpoints)} checkpoints and {len(sealed)} seals "
            f"remain, so bronze would skip the files they remember; run {reset}",
        )
    _check_landed_once(report, name, per_day, reset)
    _check_seals(report, name, settings, source, sealed, per_day)
    _check_open_days(report, name, settings, source, frame, (set(per_day), set(sealed)))
    # Each day bronze holds rows of keeps its checkpoint; a small dataset has a single one.
    with_rows = sorted(day for day, counts in per_day.items() if counts.rows)
    held: list[date | None] = list(with_rows) if source.per_day else [None] if with_rows else []
    for day in held:
        if _ckpt(day) not in checkpoints:
            report.add(
                name,
                day,
                "checkpoint_missing",
                "Bronze holds rows of this day but its checkpoint is gone, so the day's next "
                f"query would ingest every file again; run {reset}, then bronze again",
            )


def _check_evidence(
    settings: Settings, spark: SparkSession, lakehouse: Lakehouse, report: CheckReport
) -> None:
    """The two evidence folders; ``evidence.check`` says what it checks.

    With their seals, and ``wait_times``': the ride count looks in raw on open days only.
    """
    sealed = {name: seals(lakehouse, name) for name in (*EVIDENCE, "wait_times")}
    evidence.check(settings, spark, sealed, report.add)


def _check_landed_once(
    report: CheckReport, name: str, per_day: dict[date, DayCounts], reset: str
) -> None:
    """Every day, sealed or not: no raw file's rows landed twice.

    A seal records the table's counts when it was made, so a day ingested twice
    before its seal would match its seal; this finds it anyway.
    """
    for day, counts in sorted(per_day.items()):
        if counts.twice:
            report.add(
                name,
                day,
                "duplicate_rows",
                f"{_files(counts.twice)} landed more than once: bronze holds their rows twice "
                f"or more, as after a lost checkpoint; run {reset}, then bronze again",
            )


def _check_seals(
    report: CheckReport,
    name: str,
    settings: Settings,
    source: BronzeSource,
    sealed: dict[date, dict[str, Any]],
    per_day: dict[date, DayCounts],
) -> None:
    """Each sealed day's raw files on disk and rows in the table, against its marker."""
    for day, marker in sorted(sealed.items()):
        on_disk = len(day_files(settings.raw_dir, source, day))
        if on_disk != marker["files"]:
            reopen = command_hint(settings, f"bronze --dataset {source.table} --reopen {day}")
            report.add(
                name,
                day,
                "raw_changed_since_seal",
                f"The seal counted {marker['files']} raw files and {on_disk} are on disk now; "
                f"bronze skips a sealed day, so run {reopen}",
            )
        counts = per_day.get(day, DayCounts(0, 0, 0))
        rows, distinct = counts.rows, counts.files
        if (rows, distinct) != (marker["rows"], marker["distinct_source_files"]):
            report.add(
                name,
                day,
                "seal_mismatch",
                f"The seal recorded {marker['rows']} rows from {marker['distinct_source_files']} "
                f"files; the table holds {rows} rows from {distinct} files",
            )


def _check_open_days(
    report: CheckReport,
    name: str,
    settings: Settings,
    source: BronzeSource,
    frame: DataFrame | None,
    days: tuple[set[date], set[date]],
) -> None:
    """The ledger of every day that is not sealed: raw on disk against bronze's files.

    ``days`` holds the days the table has rows of and the sealed days, which
    ``_check_seals`` counted against their markers instead.
    """
    in_table, sealed = days
    raw_dir = settings.raw_dir
    if not source.per_day:  # never sealed: one ledger over all its days
        on_disk = [
            file for day in source_days(raw_dir, source) for file in day_files(raw_dir, source, day)
        ]
        landed_ever: set[str] = set()
        if frame is not None:
            for names in _files_by_day(frame, None).values():
                landed_ever |= names
        _ledger(report, name, None, settings, on_disk, landed_ever)
        return
    open_days = sorted((set(source_days(raw_dir, source)) | in_table) - sealed)
    landed = _files_by_day(frame, open_days) if frame is not None and open_days else {}
    for day in open_days:
        on_disk = day_files(raw_dir, source, day)
        _ledger(report, name, day, settings, on_disk, landed.get(day, set()))


def _ckpt(day: date | None) -> str:
    """The name of a day's checkpoint folder, as ``Lakehouse.checkpoint`` makes it."""
    return "all" if day is None else f"{day:%Y%m%d}"


def _ledger(
    report: CheckReport,
    name: str,
    day: date | None,
    settings: Settings,
    on_disk: Sequence[str],
    landed: set[str],
) -> None:
    """Compare the raw files on disk with the ``_source_file`` values bronze holds."""
    raw_dir = settings.raw_dir
    disk = set(on_disk)
    gone = sorted(landed - disk)
    if gone:
        report.add(
            name,
            day,
            "missing_from_raw",
            f"{_files(len(gone))} in bronze no longer in raw: {_some(gone)}",
        )
    pending: list[str] = []
    for relative in sorted(disk - landed):
        try:
            rows = pq.read_metadata(raw_dir / relative).num_rows  # the footer only
        except (OSError, pa.ArrowException) as error:
            report.add(
                name, day, "unreadable_raw_file", f"{relative} is not readable Parquet: {error}"
            )
            continue
        if rows:  # an empty raw file lands no row
            pending.append(relative)
    if pending:
        report.add(
            name,
            day,
            "not_in_bronze",
            f"{_files(len(pending))} with rows not in bronze: {_some(pending)}; "
            f"run {command_hint(settings, 'bronze')}",
        )


def _files(count: int) -> str:
    return "1 raw file" if count == 1 else f"{count} raw files"


def _some(names: Sequence[str]) -> str:
    shown = ", ".join(names[:EXAMPLES])
    return shown if len(names) <= EXAMPLES else f"{shown} and {len(names) - EXAMPLES} more"


@dataclass(frozen=True)
class DayCounts:
    """One day of a bronze table, as ``check`` counts it."""

    rows: int
    files: int  # distinct _source_file
    twice: int  # raw files whose rows landed more than once


def _day_counts(frame: DataFrame) -> dict[date, DayCounts]:
    """Each day's rows, distinct raw files and files landed twice in a bronze table."""
    from pyspark.sql import functions as F

    counts = (
        file_counts(frame)
        .groupBy(PARTITION_COLUMN)
        .agg(
            F.sum("rows").alias("rows"),
            F.count(F.lit(1)).alias("files"),
            F.count(F.when(F.col("twice"), True)).alias("twice"),
        )
    )
    return {
        row[PARTITION_COLUMN]: DayCounts(int(row["rows"]), int(row["files"]), int(row["twice"]))
        for row in counts.collect()
    }


def _files_by_day(frame: DataFrame, days: Sequence[date] | None) -> dict[date, set[str]]:
    """The distinct ``_source_file`` values of the given days (None: every day)."""
    from pyspark.sql import functions as F

    selected = frame if days is None else frame.where(F.col(PARTITION_COLUMN).isin(list(days)))
    found: dict[date, set[str]] = {}
    for row in selected.select(PARTITION_COLUMN, "_source_file").distinct().collect():
        found.setdefault(row[PARTITION_COLUMN], set()).add(row["_source_file"])
    return found


def _check_silver(
    spark: SparkSession, path: Path, name: str, keys: Sequence[str] | None, report: CheckReport
) -> None:
    """One row per key, the table's grain; a table not built yet has nothing to check.

    A table without a unique key (``keys`` None) only has its rows counted.
    """
    from pyspark.sql import functions as F

    if not is_table(path):
        return
    frame = spark.read.format("delta").load(_absolute(str(path)))
    if keys is None:
        report.tables[name] = {"rows": frame.count()}
        return
    per_key = frame.groupBy(*keys).agg(F.count(F.lit(1)).alias("_rows"))
    totals = per_key.agg(
        F.sum("_rows").alias("rows"),
        F.count(F.when(F.col("_rows") > 1, True)).alias("duplicated"),
    ).first()
    rows = 0 if totals is None or totals["rows"] is None else int(totals["rows"])
    duplicated = 0 if totals is None else int(totals["duplicated"])
    report.tables[name] = {"rows": rows}
    if duplicated:
        report.add(
            name,
            None,
            "duplicate_keys",
            f"{duplicated} keys ({', '.join(keys)}) have more than one row; each should have one",
        )


def _check_duckdb(lakehouse: Lakehouse, report: CheckReport) -> None:
    """DuckDB's ``delta`` extension reads each table and counts the rows Spark counted."""
    present = [
        (f"{layer}.{name}", path) for layer, name, path in tables(lakehouse) if is_table(path)
    ]
    if not present:
        return
    with tempfile.TemporaryDirectory(prefix="rq-check-", ignore_cleanup_errors=True) as spill:
        try:
            db = _duckdb(Path(spill))
        except (duckdb.Error, duckdb_delta.DeltaExtensionMissing) as error:
            report.add(
                "duckdb", None, "duckdb_unavailable", f"DuckDB could not load delta: {error}"
            )
            return
        with db:
            for name, path in present:
                try:
                    row = db.execute(
                        "SELECT count(*) FROM delta_scan(?)", [_absolute(str(path))]
                    ).fetchone()
                except duckdb.Error as error:
                    report.add(name, None, "duckdb_unreadable", f"DuckDB cannot read it: {error}")
                    continue
                counted = 0 if row is None else int(row[0])
                entry = report.tables.setdefault(name, {})
                entry["duckdb_rows"] = counted
                if counted != entry.get("rows"):
                    report.add(
                        name,
                        None,
                        "duckdb_mismatch",
                        f"DuckDB counts {counted} rows and Spark {entry.get('rows')}",
                    )


def _duckdb(spill: Path) -> duckdb.DuckDBPyConnection:
    """A small DuckDB with the ``delta`` extension ``setup`` installed, spilling to ``spill``."""
    db = duckdb.connect()
    try:
        db.execute(f"SET threads = {DUCKDB_THREADS}")
        db.execute(f"SET memory_limit = '{DUCKDB_MEMORY}'")
        db.execute("SET temp_directory = '" + spill.as_posix().replace("'", "''") + "'")
        duckdb_delta.load(db)  # never downloads: check works offline after setup
    except BaseException:
        db.close()
        raise
    return db


# --- maintain -----------------------------------------------------------------------


@dataclass
class MaintainReport:
    """What one ``maintain`` did; the command turns it into the run record."""

    # table: day: OPTIMIZE's file counts for that day
    optimized: dict[str, dict[str, dict[str, int]]] = field(default_factory=dict)
    vacuumed: dict[str, dict[str, int]] = field(default_factory=dict)  # files and bytes deleted
    errors: list[dict[str, Any]] = field(default_factory=list)
    timings: dict[str, float] = field(default_factory=dict)


def maintain(settings: Settings, spark: SparkSession) -> MaintainReport:
    """Compact each newly sealed day once, then delete files no version needs.

    A sealed day is new when ``_state/optimized.json`` does not hold its seal's
    ``sealed_at`` (a reopened day is sealed again at a new time, so it is
    compacted again). ``OPTIMIZE ... WHERE _source_day = '<day>'`` rewrites that
    day's small files as one or a few large ones and leaves the other days
    alone, so each run costs a day's worth of work however long the history
    grows. There is no Z-ordering on bronze: it is not incremental, and would
    rewrite all of history every time (spec Section 7).

    Then ``VACUUM`` runs on each table whose dry run lists files to delete, with
    Delta's default 7-day retention. Skipping the others saves a second listing
    of the table and, on Windows, two commits (``VACUUM START`` and ``VACUUM
    END``) that a ``VACUUM`` with nothing to delete still writes (seen on
    2026-10-22). A failure is recorded and the rest goes on.
    """
    lakehouse = Lakehouse(settings)
    report = MaintainReport()
    done: dict[str, dict[str, str]] = _read_json(lakehouse.optimized) or {}
    for source in SOURCES.values():
        path = lakehouse.bronze(source.table)
        for day, marker in sorted(seals(lakehouse, source.table).items()):
            if done.get(source.table, {}).get(str(day)) == marker["sealed_at"]:
                continue
            started = time.monotonic()
            try:
                files = optimize_day(spark, path, day)
            except Exception as error:  # one failing day must not stop the others
                report.errors.append(_error("optimize", source.table, day, error))
                continue
            report.optimized.setdefault(source.table, {})[str(day)] = files
            done.setdefault(source.table, {})[str(day)] = marker["sealed_at"]
            write_json(lakehouse.optimized, done)  # after each day: a crash loses no work
            _add_time(report.timings, f"optimize.{source.table}", started)
    for layer, name, path in tables(lakehouse):
        if not is_table(path):
            continue
        label = f"{layer}.{name}"
        started = time.monotonic()
        try:
            deletable = vacuum_dry_run(spark, path)
            if deletable:
                spark.sql(f"VACUUM {delta_name(path)}").collect()
        except Exception as error:
            report.errors.append(_error("vacuum", label, None, error))
            continue
        report.vacuumed[label] = {"files": len(deletable), "bytes": sum(deletable.values())}
        _add_time(report.timings, f"vacuum.{label}", started)
    return report


def optimize_day(spark: SparkSession, path: Path, day: date) -> dict[str, int]:
    """Compact one day of a bronze table; return how many files it replaced with how many.

    A day already in one file is left alone, with no commit.
    """
    query = f"OPTIMIZE {delta_name(path)} WHERE {PARTITION_COLUMN} = '{day:%Y-%m-%d}'"
    row = spark.sql(query).first()
    if row is None:
        raise RuntimeError(f"OPTIMIZE of {path} for {day} returned nothing")
    metrics = row["metrics"]
    return {
        "files_removed": int(metrics["numFilesRemoved"]),
        "files_added": int(metrics["numFilesAdded"]),
    }


def _error(step: str, table: str, day: date | None, error: BaseException) -> dict[str, Any]:
    day_text = None if day is None else str(day)
    return {"step": step, "table": table, "day": day_text, "error": _describe(error)}


def _add_time(timings: dict[str, float], name: str, started: float) -> None:
    timings[name] = round(timings.get(name, 0.0) + time.monotonic() - started, 3)


# --- reset --------------------------------------------------------------------------


class ResetRefused(RuntimeError):
    """``reset`` could not move every piece aside, so it removed nothing."""


@dataclass
class ResetReport:
    """What one ``reset`` removed, and what it could not finish removing."""

    removed: list[Path] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)


def reset_paths(lakehouse: Lakehouse, layer: str, names: Sequence[str]) -> list[Path]:
    """What a reset removes: each table's folder, and for bronze its checkpoints and seals.

    Both evidence folders land in the same two tables, so naming either resets
    both: the two tables, and both folders' checkpoints and seals. Either layer's
    reset also removes silver's state, a refresh's stored plan and its streams'
    checkpoints (part 3c), and a silver reset the silver release. Also anything
    an earlier reset moved aside (``<name>.deleting-<time>``) but could not
    finish removing.
    """
    pieces: list[Path] = []
    for name in names:
        if layer == "bronze" and name in EVIDENCE:
            continue  # below, once
        if layer == "bronze":
            pieces += [lakehouse.bronze(name), lakehouse.checkpoints(name), lakehouse.seals(name)]
        else:
            pieces.append(lakehouse.silver(name))
    if layer == "bronze" and any(name in EVIDENCE for name in names):
        pieces += [lakehouse.bronze(table) for table in EVIDENCE_TABLES]
        for folder in EVIDENCE:
            pieces += [lakehouse.checkpoints(folder), lakehouse.seals(folder)]
    pieces += [lakehouse.silver_checkpoints, lakehouse.silver_state, lakehouse.silver_plan]
    if layer == "silver":
        pieces.append(lakehouse.silver_release)
    found: list[Path] = []
    for piece in pieces:
        if piece.exists():
            found.append(piece)
        found += sorted(piece.parent.glob(f"{piece.name}{DELETING}*"))
    return found


def reset(lakehouse: Lakehouse, layer: str, names: Sequence[str]) -> ResetReport:
    """Remove tables together with their checkpoints and seals (spec Section 7).

    The pieces are coupled. A bronze table deleted without its checkpoints makes
    the next run ingest nothing (the checkpoints remember every file as done);
    checkpoints deleted without the table make it ingest everything again, as
    duplicates; a seal makes bronze skip its day. So reset first renames every
    piece to ``<name>.deleting-<time>``. On Windows a rename fails while any
    program holds a file inside open (a reader, say), and then every piece
    already renamed is put back and ``ResetRefused`` is raised: nothing changed.
    Only when all are aside are they deleted. A deletion that fails is recorded
    in the report and its piece stays aside, where the next reset removes it.

    Silver tables have no checkpoints or seals of their own: a silver reset
    removes the tables, and the next ``lakehouse silver`` rebuilds them. Part 3c's
    record of what silver read from bronze and wrote (``_state/silver.json``), the
    plan of a refresh not yet finished (``_state/silver_plan.json``) and its
    streams' checkpoints (``_ckpt/s``) describe the tables either reset removes,
    so they go too, and the next refresh is a full one. A silver reset
    also removes the release (``silver/_release.json``): it names versions of the
    tables removed, and a table built again starts at version 0, so a reader
    pinning an old release could pair a new table with older ones. A bronze reset
    also makes ``maintain`` forget the days it compacted.
    """
    stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    moved: list[tuple[Path, Path]] = []  # (original path, where it is now)
    for target in reset_paths(lakehouse, layer, names):
        if DELETING in target.name:  # an earlier reset moved it aside already
            moved.append((target, target))
            continue
        aside = target.with_name(f"{target.name}{DELETING}{stamp}")
        try:
            target.rename(aside)
        except OSError as error:
            stuck = _put_back(moved)
            message = (
                f"Could not move {target} aside ({error}), so nothing was removed; close any "
                "program reading the lakehouse and run reset again"
            )
            if stuck:
                message += f". These could not be moved back and keep their new names: {stuck}"
            raise ResetRefused(message) from error
        moved.append((target, aside))
    if layer == "bronze":
        _forget_optimized(lakehouse, names)
    report = ResetReport()
    for original, aside in moved:
        try:
            if aside.is_dir():
                shutil.rmtree(aside)
            else:
                aside.unlink()
        except OSError as error:
            report.errors.append(
                {"step": "reset", "path": str(aside), "error": f"{type(error).__name__}: {error}"}
            )
        else:
            report.removed.append(original)
    return report


def _put_back(moved: Sequence[tuple[Path, Path]]) -> list[str]:
    """Undo the renames of a refused reset; return what could not be renamed back."""
    stuck: list[str] = []
    for original, aside in reversed(moved):
        if original == aside:
            continue
        try:
            aside.rename(original)
        except OSError:
            stuck.append(str(aside))
    return stuck


def _forget_optimized(lakehouse: Lakehouse, names: Sequence[str]) -> None:
    done = _read_json(lakehouse.optimized)
    if done and any(name in done for name in names):
        write_json(
            lakehouse.optimized, {key: days for key, days in done.items() if key not in names}
        )


# --- shared -------------------------------------------------------------------------


def seals(lakehouse: Lakehouse, table: str) -> dict[date, dict[str, Any]]:
    """A bronze table's seal markers by day (a small dataset is never sealed)."""
    found: dict[date, dict[str, Any]] = {}
    for marker in sorted(lakehouse.seals(table).glob("*.json")):
        try:
            day = datetime.strptime(marker.stem, "%Y%m%d").date()
        except ValueError:
            continue
        found[day] = json.loads(marker.read_text(encoding="utf-8"))
    return found


def _folder_names(directory: Path) -> set[str]:
    try:
        with os.scandir(directory) as entries:
            return {entry.name for entry in entries if entry.is_dir()}
    except FileNotFoundError:
        return set()
