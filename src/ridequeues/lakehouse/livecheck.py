"""The live check: silver against one published warehouse version, on exactly its inputs.

``ridequeues lakehouse check --live --against-warehouse`` compares silver with the
dbt warehouse the live service publishes (part 3b's spec Section 5). A difference
must come from silver, never from the two sides having read different raw files,
so the check first fixes exactly what the warehouse read:

1. **Pin one version** (``pin_version``). Each warehouse build is published as a
   new DuckDB file under ``warehouse/versions/``, and ``current.json`` is then
   switched to name it; old versions are deleted later. The check reads the
   pointer once and *attaches* the file it names (opens it as a second catalog of
   an in-memory DuckDB) read-only, on one connection kept for the whole run.
   Reading the pointer again could find a newer build, and once a version is
   deleted (Windows allows that while it is open) only a connection that already
   has it can still read it. The ``parks.duckdb`` mirror is never used: it is
   replaced in place.
2. **Select that version's exact inputs** (``manifest_selection``). dbt never reads
   raw files itself: ``compaction.py`` packs them into *batches* and records each
   in the compaction manifest, ``compacted/manifest.sqlite`` (its ``batches``
   table, and ``source_files``: every raw file with its row count and batch).
   Each build records the batches it loaded in its own ``warehouse_loaded_batches``
   table, including those an incremental build inherited from the version it
   copied. Those batches' source files are the version's inputs, late files and
   files outside any day folder included.
3. **Bronze, brought up to date** (``check_units``): the queries ``lakehouse
   bronze`` would run now, each busy source's open days and each small source,
   run after the pin. The collector lands files in today's folder all the time
   and each build compacts what has landed, so a bronze run made before the
   check would lack the files that landed between its listing and the pinned
   version's compaction; listed after the pin, the open days hold them all.
4. **The two-sided ledger** (``ledger``) holds bronze against that selection, file
   by file, for all nine datasets dbt reads: the files with rows the version
   loaded against the distinct ``_source_file`` values bronze holds, and their
   rows. Whatever does not match lands in one of four lists: files *missing in
   bronze* (in a sealed day, reopen it; ``Ledger.reopen`` names those days),
   files bronze can *never read* (no source reads their folder: stop and name
   them, and the owner decides whether bronze gains a source), files *newer
   than the warehouse* (in bronze, not yet in the version: ignored) and files
   whose *row counts* differ. Silver is built from the selection only when the
   ledger is ``ready``.

Both sides name a file by its path relative to ``raw/``, with forward slashes:
compaction from its listing, bronze from Spark's file URI
(``bronze.source_file_column``), so the names compare as text.

The manifest is a SQLite database in WAL mode (*write-ahead logging*: writers
append to a log that is folded into the database at *checkpoints*). Readers never
block the live compaction, but a checkpoint cannot pass an open read, and the log
grows until one does. So the manifest is read in one short read-only transaction,
streamed straight into a Parquet file in the check's scratch folder, and closed
before anything else happens.

Then, with the ledger ``ready``:

5. **Silver from exactly that selection** (``build_silver``): bronze's rows of
   the selected files only, every park and every day, into the check's own
   folder (``CheckFiles``). Whatever the check compares, silver is built whole:
   ``poll_sequence`` numbers each park's polls from its first, and a reading's
   receipts span parks.
6. **Compare, partition by partition** (``compare_table``), in DuckDB only, with
   the pinned version attached: per partition (a UTC day, or a park), each side's
   row count and the sum of its rows' hashes, then ``EXCEPT ALL`` on the
   partitions that differ, for sample rows. ``--parks`` and ``--since``
   (``CheckScope``) choose the partitions compared, never silver's inputs.
7. **Triage**: where ``wait_readings`` differs, the published fact is joined to
   the published ``dim_ride`` again, with dbt's own join. A reading whose stored
   ``ride_key`` that join no longer gives is *dbt incremental drift*: the
   warehouse is built incrementally and kept a key its history has since moved.

Isolated (``--isolated``, which ``--live`` implies), the parent pins the version
and makes the selection, a Spark child runs bronze's open queries, the ledger
and silver, and a second child, which never starts Spark, compares: a JVM keeps
its grown heap, so DuckDB gets the whole memory cap only in a fresh process
(``supervisor.FRESH_CHILD``).
The children attach the version the parent pinned, through a *hard link* (a
second name for the same file) in the check's folder: the publisher may delete
the version's own name meanwhile.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sqlite3
import sys
import time
import uuid
from collections import Counter
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import closing
from dataclasses import asdict, dataclass, field, replace
from datetime import date, datetime, timedelta
from datetime import time as time_of_day
from decimal import Decimal
from functools import reduce
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ridequeues.config import Settings, bytes_from
from ridequeues.lakehouse import duckdb_delta
from ridequeues.lakehouse.bronze import _spark_path
from ridequeues.lakehouse.equivalence import (
    _MEMORY,
    TABLES,
    Comparison,
    Rows,
    _name,
    _text,
    sample_order,
    sides,
    tied_groups,
)
from ridequeues.lakehouse.layout import Lakehouse, RunRecord, _replace, write_json
from ridequeues.lakehouse.maintenance import is_table
from ridequeues.lakehouse.silver import TABLES as SILVER_TABLES
from ridequeues.lakehouse.sources import SOURCES, _day
from ridequeues.lakehouse.supervisor import Unit

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from ridequeues.lakehouse.bronze import QueryResult
    from ridequeues.lakehouse.silver import SilverReport, TableResult

LOGGER = logging.getLogger(__name__)
POINTER = "current.json"
SELECTION = "selection.parquet"
# A selection file's metadata names the version whose inputs it holds.
VERSION_KEY = b"ridequeues.version"
SELECTION_SCHEMA = pa.schema(
    [
        ("dataset", pa.string()),
        ("path", pa.string()),
        ("row_count", pa.int64()),
        ("batch_id", pa.string()),
    ]
)
# Rows per fetchmany: a few megabytes of tuples at a time, never the whole manifest
# (as Python dicts, 2.5 million rows took about 1.7 GiB: the 3b spec review).
FETCH_ROWS = 50_000
EXAMPLES = 20  # the paths a list keeps beside its count; never_readable keeps every one
DUCKDB_MEMORY = "1GB"
DUCKDB_THREADS = 2
CHECK_DIR = "lakehouse-check"  # the check's own folder in the dataset, beside the lakehouse
# What a comparison child commits besides DuckDB's own memory, with a margin: about 700 MiB
# measured on 2026-10-27, nearly all of it numpy's OpenBLAS buffers (32 MiB for each CPU,
# walkthrough J9), the rest the interpreter, the gate and the venv launcher. This comes off
# the cap first, and DuckDB gets three quarters of what is left (duckdb_memory), never
# less than the floor.
DUCKDB_PROCESS = 768 * 2**20
DUCKDB_FLOOR = 256 * 2**20
PARTITION_SAMPLES = 5  # rows of each side a differing partition shows
DRIFT_SAMPLES = 20  # drifted readings the report shows
SUMMARY_PARTITIONS = 5  # differing partitions per table the console summary names
LEDGER = Unit("check", "ledger")
# A check's units after bronze's (check_units), in order: the ledger and silver need
# Spark; the comparisons run in DuckDB, in a child that starts with them
# (supervisor.FRESH_CHILD).
UNITS = [
    LEDGER,
    *(Unit("silver", table) for table in SILVER_TABLES),
    *(Unit("compare", table) for table in TABLES),
]
# The bronze sources by their raw folder (each table is named after its folder).
_BY_DATASET = {source.dataset: source for source in SOURCES.values()}
# Every batch the pinned version loaded, against the manifest: one row per batch
# that does not match, with the reason. "IS NOT" compares NULLs as values.
_CHECKED = """
    SELECT batch_id, dataset, reason FROM (
      SELECT batch_id, dataset,
        CASE
          WHEN known IS NULL THEN 'is not in the manifest'
          WHEN manifest_sha256 IS NOT sha256 THEN 'has another sha256 in the manifest'
          WHEN manifest_count IS NOT source_count
            THEN 'has another source_count in the manifest'
          WHEN files IS NOT source_count
            THEN 'has ' || files || ' source files in the manifest, not ' || source_count
        END AS reason
      FROM (
        SELECT l.batch_id, l.dataset, l.sha256, l.source_count, b.batch_id AS known,
          b.sha256 AS manifest_sha256, b.source_count AS manifest_count,
          (SELECT count(*) FROM main.source_files s WHERE s.batch_id = l.batch_id) AS files
        FROM temp.loaded l LEFT JOIN main.batches b ON b.batch_id = l.batch_id
      )
    ) WHERE reason IS NOT NULL
"""
# The loaded batches' source files: each raw file the version read, once.
_SELECTED = """
    SELECT s.dataset, s.path, s.row_count, s.batch_id
    FROM temp.loaded l JOIN main.source_files s ON s.batch_id = l.batch_id
"""


class SelectionRefused(RuntimeError):
    """The pinned version loaded batches the compaction manifest does not match.

    Then its exact inputs cannot be known, so the check stops. A ``compacted/``
    folder recreated or edited since that build does this.
    """


class HoldRefused(RuntimeError):
    """The file system refused the hard link that keeps the pinned version's file.

    Then nothing would keep it: the publisher deletes old versions by name, and a
    later step of the check, hours on, could no longer attach it. So the check
    stops before it starts.
    """


@dataclass
class Pinned:
    """One published warehouse version, attached read-only on a connection kept open.

    ``db`` has the version's catalog in use, so dbt's relations have their
    warehouse names (``SELECT * FROM dim_ride``). Close it when the check ends.
    ``held`` is the hard link that keeps the version's file for the whole check
    (``pin_version``'s ``hold``), which ``db`` attaches; None when no hold was
    asked for.
    """

    version: str
    database: Path
    pointer: dict[str, Any]  # current.json, as it was read
    db: duckdb.DuckDBPyConnection = field(repr=False)
    held: Path | None = None

    def to_json(self) -> dict[str, Any]:
        """Which version the check compared with, for its run record."""
        return {
            "version": self.version,
            "database": str(self.database),
            **{key: self.pointer.get(key) for key in ("built_at", "incremental", "tests_run")},
            "held": None if self.held is None else str(self.held),
        }

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> Pinned:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def pin_version(
    settings: Settings,
    *,
    spill: Path | None = None,
    memory_limit: str = DUCKDB_MEMORY,
    hold: Path | None = None,
) -> Pinned:
    """Read ``current.json`` once and attach the version it names, read-only (step 1).

    The pointer is checked as ``warehouse.published_database`` checks it (a
    ``.duckdb`` file directly in ``versions/``) but read here, once, so the version
    recorded is the version attached; the database's ``warehouse_metadata`` must
    name the same version. The file is attached under its own name, the catalog
    dbt's views refer to. DuckDB works in UTC, with two threads and
    ``memory_limit``, and spills to ``spill``; without one it never spills (its
    default would be a ``.tmp`` folder in the working directory).

    With ``hold``, a folder, the version's file is first given a second name
    there (``_hold``), which is attached instead, so the file outlives the
    publisher deleting old versions for as long as the check runs; when the file
    system refuses that name, ``HoldRefused`` is raised.
    """
    if not _MEMORY.fullmatch(memory_limit):
        raise ValueError(f"memory_limit must look like '2GB' or '512MB', not {memory_limit!r}")
    pointer = settings.warehouse_dir / POINTER
    try:
        document = json.loads(pointer.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise FileNotFoundError(
            f"No published warehouse: {pointer} is missing. Run `ridequeues build` first"
        ) from None
    if not (
        isinstance(document, dict)
        and isinstance(document.get("version"), str)
        and isinstance(document.get("database"), str)
    ):
        raise ValueError(f"{pointer} must be a JSON object naming a version and its database")
    versions = (settings.warehouse_dir / "versions").resolve()
    database = (versions / document["database"]).resolve()
    if database.parent != versions or database.suffix != ".duckdb":
        raise ValueError(f"{pointer} names {document['database']!r}, not a database in {versions}")
    if not database.is_file():
        raise FileNotFoundError(f"Published database missing: {database}")
    held = None if hold is None else _hold(database, hold)
    try:
        db, version = _attach(held or database, spill=spill, memory_limit=memory_limit)
        if version != document["version"]:
            db.close()
            raise ValueError(
                f"{pointer} names version {document['version']!r}, but {database.name} "
                f"holds version {version!r}"
            )
    except BaseException:
        if held is not None:
            held.unlink(missing_ok=True)
        raise
    return Pinned(document["version"], database, document, db, held)


def open_version(
    database: Path, version: str, *, spill: Path | None, memory_limit: str
) -> duckdb.DuckDBPyConnection:
    """Attach a pinned version's file again, read-only, as ``pin_version`` attached it.

    For a process of the check other than the one that pinned it, such as the
    comparison child: the pointer is never read again (spec Section 5), so
    ``database`` is the file the check pinned (its hold), and it must still
    hold ``version``.
    """
    if not database.is_file():
        raise FileNotFoundError(f"The pinned warehouse version is gone: {database}")
    db, held = _attach(database, spill=spill, memory_limit=memory_limit)
    if held != version:
        db.close()
        raise ValueError(f"{database.name} holds version {held!r}, not the pinned {version!r}")
    return db


def _attach(
    database: Path, *, spill: Path | None, memory_limit: str
) -> tuple[duckdb.DuckDBPyConnection, str | None]:
    """A new DuckDB connection with ``database`` attached read-only and in use.

    Returns it with the version the database's ``warehouse_metadata`` names.
    """
    if not _MEMORY.fullmatch(memory_limit):
        raise ValueError(f"memory_limit must look like '2GB' or '512MB', not {memory_limit!r}")
    db = duckdb.connect()
    try:
        db.execute("SET TimeZone = 'UTC'")
        # Imported where __main__ has no file (`python -c`), DuckDB draws a progress
        # bar on standard output for every query over 2 seconds, and the check's
        # standard output must hold its run record alone.
        db.execute("SET enable_progress_bar = false")
        db.execute(f"SET threads = {DUCKDB_THREADS}")
        db.execute(f"SET memory_limit = '{memory_limit}'")
        if spill is None:
            db.execute("SET temp_directory = ''")
        else:
            spill.mkdir(parents=True, exist_ok=True)
            db.execute(f"SET temp_directory = {_text(spill)}")
        catalog = _name(database.stem)
        db.execute(f"ATTACH {_text(database)} AS {catalog} (READ_ONLY)")
        db.execute(f"USE {catalog}")
        row = db.execute("SELECT version FROM warehouse_metadata").fetchone()
    except BaseException:
        db.close()
        raise
    return db, None if row is None else row[0]


def _hold(database: Path, folder: Path) -> Path:
    """A hard link to ``database`` in ``folder``: it keeps the file while the check runs.

    A *hard link* is a second name for the same file. The publisher deletes old
    versions (``warehouse._prune_versions``) by their names; the file itself stays
    until its last name goes. Keeping it open is not enough: Windows lets another
    process delete a file DuckDB holds open, after which nothing can attach it
    again (probed). ``HoldRefused`` when the file system refuses a link
    (``folder`` on another drive, or a file system without hard links): the
    publisher deletes a version about an hour after it is published on the live
    cadence, and a live check runs for hours.
    """
    folder.mkdir(parents=True, exist_ok=True)
    link = folder / database.name
    link.unlink(missing_ok=True)
    try:
        os.link(database, link)
    except OSError as error:
        raise HoldRefused(
            f"Cannot hold warehouse version {database.name} with a hard link in {folder} "
            f"({error}). Without one the publisher may delete the version while the check "
            f"runs, so the check stops before it starts: keep {CHECK_DIR}/ on the same NTFS "
            "volume as the warehouse"
        ) from error
    return link


def manifest_selection(settings: Settings, pinned: Pinned, scratch: Path) -> Path:
    """Write the raw files the pinned version loaded to ``<scratch>/selection.parquet`` (step 2).

    One row per file: ``dataset``, ``path`` (relative to ``raw/``, as bronze's
    ``_source_file``), ``row_count`` (its Parquet footer's count, as compaction
    recorded it) and ``batch_id``; the file's metadata names the version. Every
    batch the version loaded must first be in the manifest with the same
    ``sha256`` and ``source_count``, and the manifest must list that many source
    files for it: otherwise ``SelectionRefused`` is raised and nothing is written.

    The version's batches go into a temporary table of the manifest connection
    (a ``TEMP`` table lives in the connection's own scratch database, which a
    read-only connection may write); then one read-only transaction checks them
    and streams their files into the Parquet file with ``fetchmany``, and the
    manifest is closed. The file appears whole or not at all.
    """
    manifest = settings.data_dir.resolve() / "compacted" / "manifest.sqlite"
    if not manifest.is_file():
        raise FileNotFoundError(f"No compaction manifest at {manifest}")
    scratch.mkdir(parents=True, exist_ok=True)
    target = scratch / SELECTION
    temporary = scratch / f".{SELECTION}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with closing(
            sqlite3.connect(manifest.as_uri() + "?mode=ro", uri=True, isolation_level=None)
        ) as db:
            _load_batches(db, pinned)
            db.execute("BEGIN")  # one snapshot of the manifest for the check and the stream
            try:
                _check_batches(db, pinned)
                _stream_files(db, temporary, pinned.version)
            finally:
                db.execute("ROLLBACK")  # ends the read; nothing was written
        _replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return target


def _load_batches(db: sqlite3.Connection, pinned: Pinned) -> None:
    """Copy the batches the pinned version loaded into the temporary table ``loaded``."""
    db.execute("PRAGMA temp_store = MEMORY")  # a few megabytes; never a file on the system drive
    db.execute(
        "CREATE TEMP TABLE loaded "
        "(batch_id TEXT PRIMARY KEY, dataset TEXT, sha256 TEXT, source_count INTEGER)"
    )
    batches = pinned.db.execute(
        "SELECT batch_id, dataset, sha256, source_count FROM warehouse_loaded_batches"
    )
    db.execute("BEGIN")
    while rows := batches.fetchmany(FETCH_ROWS):
        db.executemany("INSERT INTO temp.loaded VALUES (?, ?, ?, ?)", rows)
    db.execute("COMMIT")


def _check_batches(db: sqlite3.Connection, pinned: Pinned) -> None:
    """Raise ``SelectionRefused`` naming the loaded batches the manifest does not match."""
    row = db.execute(f"SELECT count(*) FROM ({_CHECKED})").fetchone()
    refused = 0 if row is None else int(row[0])
    if not refused:
        return
    examples = db.execute(f"{_CHECKED} ORDER BY batch_id LIMIT {EXAMPLES}").fetchall()
    shown = "; ".join(f"{batch} ({dataset}) {reason}" for batch, dataset, reason in examples)
    more = f"; and {refused - len(examples)} more" if refused > len(examples) else ""
    batches = "1 batch" if refused == 1 else f"{refused} batches"
    raise SelectionRefused(
        f"Warehouse version {pinned.version} loaded {batches} the compaction manifest does not "
        f"match: {shown}{more}. Its exact raw inputs cannot be known, so the check stops; a "
        "compacted/ folder recreated or edited since that build does this"
    )


def _stream_files(db: sqlite3.Connection, path: Path, version: str) -> None:
    """Stream the loaded batches' source files into a Parquet file at ``path``."""
    schema = SELECTION_SCHEMA.with_metadata({VERSION_KEY: version.encode()})
    files = db.execute(_SELECTED)
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        while rows := files.fetchmany(FETCH_ROWS):
            columns = zip(*rows, strict=True)
            arrays = [
                pa.array(values, kind) for values, kind in zip(columns, schema.types, strict=True)
            ]
            writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))


def readable_day(dataset: str, path: str) -> date | None:
    """The day a bronze source reads a raw file in, or None when no source reads it.

    ``path`` is relative to ``raw/``. A source reads the ``*.parquet`` files in its
    day folders, ``<dataset>[/park_id=<N>]/dt=<YYYY-MM-DD>/``, skipping hidden names
    (starting with ``.`` or ``_``), as Spark does: its globs (``sources.day_glob``
    and ``whole_glob``) and the files its seals count (``sources.day_files``). So
    a file outside a day folder, in one whose name is not a date, with a hidden
    name or further down (where seals do not look), and every file of a dataset
    that is not a source, is never readable. The ledger asks only about files
    bronze does not hold.
    """
    source = _BY_DATASET.get(dataset)
    if source is None:
        return None
    parts = path.split("/")
    if len(parts) != (4 if source.park_partitioned else 3) or parts[0] != source.dataset:
        return None
    if source.park_partitioned and not parts[1].startswith("park_id="):
        return None
    folder, name = parts[-2], parts[-1]
    if not folder.startswith("dt=") or not name.endswith(".parquet") or name.startswith((".", "_")):
        return None
    return _day(folder.removeprefix("dt="))


@dataclass(frozen=True)
class Files:
    """Raw files in one of the ledger's lists: how many, and their paths, sorted.

    ``paths`` holds the first ``EXAMPLES``, except in ``never_readable``, which
    keeps every one: the check must name them all.
    """

    count: int
    paths: tuple[str, ...]

    def to_json(self) -> dict[str, Any]:
        return {"count": self.count, "paths": list(self.paths)}


@dataclass(frozen=True)
class Mismatch:
    """A raw file bronze holds with other rows than the warehouse loaded from it."""

    path: str
    warehouse_rows: int
    bronze_rows: int


@dataclass(frozen=True)
class Mismatches:
    """A dataset's files whose rows differ: how many, and the first ``EXAMPLES`` by path."""

    count: int
    examples: tuple[Mismatch, ...]

    def to_json(self) -> dict[str, Any]:
        return {"count": self.count, "examples": [asdict(example) for example in self.examples]}


@dataclass(frozen=True)
class Ledger:
    """Bronze against the exact raw files a pinned version loaded, per dataset (step 2).

    ``loaded`` counts the files with rows the version loaded (an empty file lands
    no row in bronze, so it is left out), every bronze source included, and
    ``matched`` those bronze holds with the same rows. The rest are in the lists:

    - ``missing_in_bronze``, by day: a bronze source reads the file's folder but
      bronze lacks it. ``reopen`` names the days among them that bronze has
      sealed: the file landed after the seal, and ``bronze --reopen`` takes it.
      A check runs bronze's open queries after it pins its version
      (``check_units``), so a file missing in a day bronze has not sealed means
      one of those queries failed, or the day began after the check planned them.
    - ``never_readable``: no bronze source reads the file (``readable_day``).
    - ``newer_than_warehouse``: bronze holds the file, the version did not load it.
    - ``row_count_mismatches``: bronze holds the file with other rows, as when it
      landed twice.
    """

    loaded: dict[str, int]
    matched: dict[str, int]
    missing_in_bronze: dict[str, dict[date, Files]]
    never_readable: dict[str, Files]
    newer_than_warehouse: dict[str, Files]
    row_count_mismatches: dict[str, Mismatches]
    reopen: dict[str, tuple[date, ...]] = field(default_factory=dict)  # sealed days, by dataset

    @property
    def ready(self) -> bool:
        """Whether silver may be built from the selection: bronze holds every input's rows.

        The spec's rule (nothing missing in bronze, nothing it can never read), and
        no row counts that differ: silver built from those could not match dbt.
        Newer files are ignored; the silver build leaves them out.
        """
        return not (self.missing_in_bronze or self.never_readable or self.row_count_mismatches)

    def to_json(self) -> dict[str, Any]:
        return {
            "ready": self.ready,
            "datasets": {
                name: {"loaded": count, "matched": self.matched[name]}
                for name, count in self.loaded.items()
            },
            "missing_in_bronze": {
                name: {str(day): files.to_json() for day, files in sorted(days.items())}
                for name, days in self.missing_in_bronze.items()
            },
            "reopen": {name: [str(day) for day in days] for name, days in self.reopen.items()},
            "never_readable": {
                name: files.to_json() for name, files in self.never_readable.items()
            },
            "newer_than_warehouse": {
                name: files.to_json() for name, files in self.newer_than_warehouse.items()
            },
            "row_count_mismatches": {
                name: mismatches.to_json() for name, mismatches in self.row_count_mismatches.items()
            },
        }


class _Kept:
    """A count of items, and the first ``limit`` of them (all, when None)."""

    def __init__(self, limit: int | None = EXAMPLES) -> None:
        self.count = 0
        self.items: list[Any] = []
        self.limit = limit

    def add(self, item: Any) -> None:
        self.count += 1
        if self.limit is None or len(self.items) < self.limit:
            self.items.append(item)

    def files(self) -> Files:
        return Files(self.count, tuple(self.items))


def ledger(spark: SparkSession, settings: Settings, selection: Path) -> Ledger:
    """Hold bronze against a selection file, every raw file once (step 2).

    One Spark job joins the selection's files with rows to bronze's rows per
    ``_source_file`` in the nine bronze tables, and streams back only the files
    that do not match (``toLocalIterator`` fetches one partition at a time, so
    the driver never holds all of them), sorted by path. The counts per dataset
    come from the selection file itself. Reads only.
    """
    from pyspark.sql import functions as F

    loaded = _loaded(selection)
    lakehouse = Lakehouse(settings)
    selected = (
        spark.read.parquet(_spark_path(selection))
        .where(F.col("row_count") > 0)
        .select("dataset", "path", F.col("row_count").alias("warehouse_rows"))
    )
    differing = (
        selected.join(_landed(spark, lakehouse), "path", "full_outer")
        .where(
            F.col("warehouse_rows").isNull()
            | F.col("bronze_rows").isNull()
            | (F.col("warehouse_rows") != F.col("bronze_rows"))
        )
        .select(
            F.coalesce("dataset", "table").alias("dataset"),
            "path",
            "warehouse_rows",
            "bronze_rows",
        )
        .orderBy("path")
    )
    missing: dict[str, dict[date, _Kept]] = {}
    never: dict[str, _Kept] = {}
    newer: dict[str, _Kept] = {}
    mismatched: dict[str, _Kept] = {}
    for row in differing.toLocalIterator():
        dataset, path = row["dataset"], row["path"]
        warehouse_rows, bronze_rows = row["warehouse_rows"], row["bronze_rows"]
        if warehouse_rows is None:
            newer.setdefault(dataset, _Kept()).add(path)
        elif bronze_rows is not None:
            mismatch = Mismatch(path, int(warehouse_rows), int(bronze_rows))
            mismatched.setdefault(dataset, _Kept()).add(mismatch)
        elif (day := readable_day(dataset, path)) is None:
            never.setdefault(dataset, _Kept(None)).add(path)
        else:
            missing.setdefault(dataset, {}).setdefault(day, _Kept()).add(path)
    unmatched: Counter[str] = Counter()
    for name, days in missing.items():
        unmatched[name] += sum(kept.count for kept in days.values())
    for lists in (never, mismatched):
        for name, kept in lists.items():
            unmatched[name] += kept.count
    sealed = {  # each table is named after its dataset; a small source has no seals
        name: tuple(day for day in sorted(days) if lakehouse.seal(name, day).exists())
        for name, days in missing.items()
    }
    return Ledger(
        loaded=loaded,
        matched={name: count - unmatched[name] for name, count in loaded.items()},
        missing_in_bronze={
            name: {day: kept.files() for day, kept in days.items()}
            for name, days in missing.items()
        },
        never_readable={name: kept.files() for name, kept in never.items()},
        newer_than_warehouse={name: kept.files() for name, kept in newer.items()},
        row_count_mismatches={
            name: Mismatches(kept.count, tuple(kept.items)) for name, kept in mismatched.items()
        },
        reopen={name: days for name, days in sealed.items() if days},
    )


def _loaded(selection: Path) -> dict[str, int]:
    """The files with rows per dataset in a selection file, every bronze source first."""
    counts = dict.fromkeys(_BY_DATASET, 0)
    with pq.ParquetFile(selection) as file:
        for batch in file.iter_batches(columns=["dataset", "row_count"]):
            with_rows = batch.filter(pc.greater(batch.column("row_count"), 0))
            for entry in pc.value_counts(with_rows.column("dataset")).to_pylist():
                counts[entry["values"]] = counts.get(entry["values"], 0) + entry["counts"]
    return counts


def _landed(spark: SparkSession, lakehouse: Lakehouse) -> DataFrame:
    """Bronze's rows per raw file across its tables: ``table``, ``path``, ``bronze_rows``."""
    from pyspark.sql import functions as F

    frames: list[DataFrame] = []
    for source in SOURCES.values():
        table = lakehouse.bronze(source.table)
        if not is_table(table):
            continue
        rows = (
            spark.read.format("delta")
            .load(_spark_path(table))
            .groupBy("_source_file")
            .agg(F.count(F.lit(1)).alias("bronze_rows"))
        )
        frames.append(
            rows.select(
                F.lit(source.dataset).alias("table"),
                F.col("_source_file").alias("path"),
                "bronze_rows",
            )
        )
    if not frames:
        return spark.createDataFrame([], "table string, path string, bronze_rows bigint")
    return reduce(lambda left, right: left.unionByName(right), frames)


# --- Part 2: silver from the selection, the comparison and triage ---------------------


class LedgerNotReady(RuntimeError):
    """Bronze lacks some of the pinned version's inputs, so silver is not built (step 3)."""


class CheckFiles:
    """The check's own folder, ``<data_dir>/lakehouse-check``; nothing else writes there.

    ::

        selection.parquet     the raw files the pinned version loaded (step 2)
        pinned/<version>      the hard link that holds the pinned version's file
        silver/<table>/       silver built from the selection (step 3)
        reports/<unit>.json   each finished unit's result: the report is made of them
        _spill/               where DuckDB spills

    Each check empties it first; the writer lock keeps to one check at a time.
    After a check, the selection, silver and the reports stay for a look.
    """

    def __init__(self, settings: Settings) -> None:
        self.root = settings.data_dir / CHECK_DIR
        self.selection = self.root / SELECTION
        self.pinned = self.root / "pinned"
        self.silver = self.root / "silver"
        self.reports = self.root / "reports"
        self.spill = self.root / "_spill"

    def clear(self) -> None:
        """Remove an earlier check's files."""
        if self.root.exists():
            shutil.rmtree(self.root)

    def release(self) -> None:
        """End the hold on the pinned version, and remove what DuckDB spilled."""
        for link in self.pinned.glob("*"):
            try:
                link.unlink()
            except OSError as error:  # the next check's clear() removes it
                LOGGER.warning("Could not remove the check's hold %s: %s", link, error)
        shutil.rmtree(self.spill, ignore_errors=True)

    def save(self, unit: Unit, result: Mapping[str, Any]) -> None:
        write_json(self._report(unit), result)

    def load(self, unit: Unit) -> dict[str, Any] | None:
        """A finished unit's result, or None when it has not finished."""
        try:
            loaded: dict[str, Any] = json.loads(self._report(unit).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        return loaded

    def _report(self, unit: Unit) -> Path:
        return self.reports / f"{unit.layer}.{unit.table}.json"


@dataclass(frozen=True)
class CheckScope:
    """Which rows a check compares (``--parks`` and ``--since``); silver is always whole.

    ``parks`` keeps those parks' rows. ``since`` keeps the partitions from that
    day on, and a partition without a day, which no day can place. A table
    split by park (``parks``) has no days, so ``since`` keeps all of it.
    """

    parks: tuple[int, ...] | None = None
    since: date | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "parks": None if self.parks is None else list(self.parks),
            "since": None if self.since is None else self.since.isoformat(),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> CheckScope:
        parks, since = data.get("parks"), data.get("since")
        return cls(
            parks=None if parks is None else tuple(int(park) for park in parks),
            since=None if since is None else date.fromisoformat(since),
        )


EVERYTHING = CheckScope()


@dataclass(frozen=True)
class CheckContext:
    """What every process of one check shares: the pinned version and the scope.

    ``database`` is the file the comparison attaches: the hold on the version
    (``pin_version``'s hard link, without which a check does not start).
    """

    version: str
    database: Path
    pinned: dict[str, Any]  # Pinned.to_json(), for the report
    scope: CheckScope

    def to_json(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "database": str(self.database),
            "pinned": self.pinned,
            "scope": self.scope.to_json(),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> CheckContext:
        return cls(
            version=str(data["version"]),
            database=Path(data["database"]),
            pinned=dict(data["pinned"]),
            scope=CheckScope.from_json(data["scope"]),
        )


def build_silver(
    spark: SparkSession,
    settings: Settings,
    selection: Path,
    root: Path,
    *,
    report: SilverReport | None = None,
    skip: Collection[str] = (),
    between_units: Callable[[TableResult], bool] | None = None,
) -> SilverReport:
    """Silver's six tables from exactly the files of ``selection``, into ``root`` (step 3).

    Bronze is read with the rows of the selection's files that have rows, and no
    others (``silver.read_bronze`` with ``files``), from every park and every
    day: ``poll_sequence`` numbers each park's polls from its first, and a
    reading's receipts span parks. Files bronze holds and the version did not
    load (newer than the warehouse) are left out. The join is on
    ``_source_file``, the path both sides name a file by; it names the file's day
    folder too. ``skip`` and ``between_units`` are ``silver.run_silver``'s.
    """
    from pyspark.sql import functions as F

    from ridequeues.lakehouse.silver import read_bronze, run_silver

    files = (
        spark.read.parquet(_spark_path(selection))
        .where(F.col("row_count") > 0)
        .select("dataset", F.col("path").alias("_source_file"))
    )
    bronze = read_bronze(spark, settings, files=files)
    return run_silver(
        settings,
        spark,
        report,
        skip=skip,
        between_units=between_units,
        bronze=bronze,
        root=root,
    )


def duckdb_memory(settings: Settings) -> str:
    """DuckDB's ``memory_limit`` in a comparison child: the cap less ``DUCKDB_PROCESS``, times 3/4.

    The job's cap counts everything the child commits, but ``memory_limit`` bounds
    only DuckDB's buffer manager, which keeps the pages it read cached up to the
    limit. So the process's own memory comes off first, DuckDB gets three quarters
    of what is left, and the last quarter is for what DuckDB allocates outside its
    limit: (4500 - 768) * 3/4 = 2799MiB at the default 4500m. That quarter is sized
    for the default cap, not as a share DuckDB needs: at live size DuckDB committed
    about 0.4 GiB beyond its limit whatever the limit was, which the default's
    933 MiB covers and a 2g cap's 320 MiB would not (walkthrough K8).
    The cap less 512 MiB reached the cap 11 seconds into the 2026-10-25 live
    check's ``wait_polls`` (walkthrough K8). ``check --against-full`` uses it too.
    """
    usable = (bytes_from(settings.lakehouse_memory_limit) - DUCKDB_PROCESS) * 3 // 4
    return f"{max(usable, DUCKDB_FLOOR) // 2**20}MiB"


def delta_source(path: Path) -> str:
    """A silver Delta table as a DuckDB relation (``delta_scan``)."""
    return f"delta_scan({_text(path.absolute())})"


@dataclass(frozen=True)
class PartitionDifference:
    """One partition where silver and the pinned warehouse hold different rows.

    ``silver_rows`` or ``dbt_rows`` is None when that side has no row in the
    partition at all. In ``wait_readings``, ``drift`` counts the readings whose
    stored ``ride_key`` the warehouse's own ``dim_ride`` no longer gives (step 5),
    and ``explained`` says every row that differs is such a reading's.
    """

    partition: date | int | None
    silver_rows: int | None
    dbt_rows: int | None
    only_in_silver: Rows
    only_in_dbt: Rows
    drift: int = 0
    explained: bool = False

    def to_json(self) -> dict[str, Any]:
        return {
            "partition": _plain(self.partition),
            "silver_rows": self.silver_rows,
            "dbt_rows": self.dbt_rows,
            "only_in_silver": _rows_json(self.only_in_silver),
            "only_in_dbt": _rows_json(self.only_in_dbt),
            "drift": self.drift,
            "explained": self.explained,
        }


@dataclass(frozen=True)
class Drifted:
    """A reading the published fact holds with other ``ride_key`` values than dbt's join gives.

    Both lists are sorted; a reading in two overlapping versions has two keys.
    """

    observation_key: str
    partition: date | None
    stored: tuple[str | None, ...]  # in fact_wait_observation
    rejoined: tuple[str | None, ...]  # the fact joined to the published dim_ride again


@dataclass(frozen=True)
class TableCheck:
    """One silver table against its dbt relation, partition by partition (step 4).

    ``partitions`` lists every partition compared (NULL first) and the row counts
    are those of the compared partitions. ``differences`` holds each partition
    where a row differs. In ``wait_readings``, ``drift`` counts the drifted
    readings in those partitions, and ``drifted`` holds the first of them.
    """

    table: str
    relation: str
    partitions: tuple[date | int | None, ...]
    silver_rows: int
    dbt_rows: int
    tied_groups: int
    differences: tuple[PartitionDifference, ...]
    drift: int = 0
    drifted: tuple[Drifted, ...] = ()
    seconds: float = 0.0

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "relation": self.relation,
            "partitions": [_plain(partition) for partition in self.partitions],
            "silver_rows": self.silver_rows,
            "dbt_rows": self.dbt_rows,
            "tied_groups": self.tied_groups,
            "differences": [difference.to_json() for difference in self.differences],
        }
        if self.table == "wait_readings":
            result["drift"] = {
                "readings": self.drift,
                "samples": [
                    {
                        "observation_key": reading.observation_key,
                        "partition": _plain(reading.partition),
                        "stored": list(reading.stored),
                        "rejoined": list(reading.rejoined),
                    }
                    for reading in self.drifted
                ],
            }
        result["seconds"] = self.seconds
        return result


# The partitions of both sides, matched: NULL matches NULL, and a partition only
# one side has is kept with the other's columns NULL.
_MATCHED = """
    SELECT CASE WHEN s._rows IS NULL THEN d._partition ELSE s._partition END AS _partition,
      s._rows AS silver_rows, d._rows AS dbt_rows,
      (s._rows IS DISTINCT FROM d._rows OR s._hash IS DISTINCT FROM d._hash) AS _flagged
    FROM ({silver}) s FULL OUTER JOIN ({dbt}) d ON s._partition IS NOT DISTINCT FROM d._partition
"""
_FLAGGED = (
    "EXISTS (SELECT 1 FROM temp.check_partitions p "
    "WHERE p._flagged AND p._partition IS NOT DISTINCT FROM {partition})"
)
# Triage (step 5): each reading of the flagged partitions, with the ride_key values
# the fact stores for it, and those dbt's join (fact_wait_observation.sql) gives
# when the reading is joined to the published dim_ride again. A reading in two
# overlapping versions is in the fact twice, so each side is a sorted list.
_DRIFT = """
    WITH facts AS (
      SELECT observation_key, ride_key, park_id, ride_id, observed_at,
        CAST(observed_at AS DATE) AS _partition
      FROM fact_wait_observation f WHERE {flagged}{parks}
    ), stored AS (
      SELECT observation_key, any_value(_partition) AS _partition,
        any_value(park_id) AS park_id, any_value(ride_id) AS ride_id,
        any_value(observed_at) AS observed_at,
        list(ride_key ORDER BY ride_key NULLS LAST) AS stored
      FROM facts GROUP BY observation_key
    ), rejoined AS (
      SELECT s.observation_key, list(d.ride_key ORDER BY d.ride_key NULLS LAST) AS rejoined
      FROM stored s LEFT JOIN dim_ride d
        ON s.park_id = d.park_id AND s.ride_id = d.ride_id AND s.observed_at >= d.valid_from
        AND (d.valid_to IS NULL OR s.observed_at < d.valid_to) AND NOT d.is_retired
      GROUP BY s.observation_key
    )
    SELECT s.observation_key, s._partition, s.stored, r.rejoined
    FROM stored s JOIN rejoined r ON r.observation_key = s.observation_key
    WHERE s.stored IS DISTINCT FROM r.rejoined
"""
# Per differing partition: whether every row that differs is a drifted reading's.
_EXPLAINED = """
    SELECT l._partition, bool_and(d.observation_key IS NOT NULL)
    FROM (
      SELECT _partition, observation_key FROM temp.check_only_in_silver
      UNION ALL SELECT _partition, observation_key FROM temp.check_only_in_dbt
    ) l LEFT JOIN (SELECT DISTINCT observation_key FROM temp.check_drift) d
      ON d.observation_key = l.observation_key
    GROUP BY l._partition
"""


def compare_table(
    db: duckdb.DuckDBPyConnection, table: str, silver: str, scope: CheckScope = EVERYTHING
) -> TableCheck:
    """Compare one silver table with its dbt relation, partition by partition (steps 4, 5).

    ``db`` has the pinned version in use (``open_version``) and ``silver`` is the
    relation holding the silver table (``delta_source``). Both sides are mapped
    to silver's types as ``equivalence`` maps them (``sides``), then split into
    partitions (``Comparison.partition``) within ``scope``. Per partition, each
    side gives its row count and the sum of every row's ``hash()`` of all its
    columns in a fixed order, as a 128-bit ``HUGEINT``: a sum of 64-bit hashes
    cannot overflow it, and a duplicated row adds its hash again, where XOR
    would cancel it out. The two sides' partitions are matched with a full outer
    join on ``IS NOT DISTINCT FROM``, so a partition without a day, or one that
    only one side has, is compared too. Every partition whose count or hash
    differs then goes through ``EXCEPT ALL`` both ways, which leaves the rows
    one side holds more often than the other: a partition differs when that
    leaves a row. In ``wait_readings``, differing partitions are then triaged.
    """
    started = time.monotonic()
    spec = TABLES[table]
    groups = tied_groups(db, spec)
    silver_side, dbt_side = (_scoped(spec, side, scope) for side in sides(spec, silver))
    db.execute(
        "CREATE OR REPLACE TEMP TABLE check_partitions AS "
        + _MATCHED.format(silver=_hashed(spec, silver_side), dbt=_hashed(spec, dbt_side))
    )
    flagged = _FLAGGED.format(partition="x._partition")
    for name, first, second in (
        ("check_only_in_silver", silver_side, dbt_side),
        ("check_only_in_dbt", dbt_side, silver_side),
    ):
        db.execute(
            f"CREATE OR REPLACE TEMP TABLE {name} AS "
            f"SELECT * FROM ({first}) x WHERE {flagged} "
            f"EXCEPT ALL SELECT * FROM ({second}) x WHERE {flagged}"
        )
    partitions = tuple(
        row[0]
        for row in db.execute(
            "SELECT _partition FROM temp.check_partitions ORDER BY _partition NULLS FIRST"
        ).fetchall()
    )
    totals = db.execute(
        "SELECT coalesce(sum(silver_rows), 0), coalesce(sum(dbt_rows), 0) "
        "FROM temp.check_partitions"
    ).fetchone()
    silver_rows, dbt_rows = (0, 0) if totals is None else (int(totals[0]), int(totals[1]))
    ours = _leftovers(db, "temp.check_only_in_silver", spec)
    theirs = _leftovers(db, "temp.check_only_in_dbt", spec)
    differences: list[PartitionDifference] = []
    for partition, in_silver, in_dbt in db.execute(
        "SELECT _partition, silver_rows, dbt_rows FROM temp.check_partitions "
        "WHERE _flagged ORDER BY _partition NULLS FIRST"
    ).fetchall():
        mine, other = ours.get(partition), theirs.get(partition)
        if mine is None and other is None:
            continue  # rows that compare equal but hash apart, such as 0.0 and -0.0
        differences.append(
            PartitionDifference(
                partition=partition,
                silver_rows=in_silver,
                dbt_rows=in_dbt,
                only_in_silver=mine or Rows(0, ()),
                only_in_dbt=other or Rows(0, ()),
            )
        )
    drift = 0
    drifted: tuple[Drifted, ...] = ()
    if table == "wait_readings" and differences:
        drift, differences, drifted = _triage(db, scope, differences)
    return TableCheck(
        table=table,
        relation=spec.relation,
        partitions=partitions,
        silver_rows=silver_rows,
        dbt_rows=dbt_rows,
        tied_groups=groups,
        differences=tuple(differences),
        drift=drift,
        drifted=drifted,
        seconds=round(time.monotonic() - started, 3),
    )


def _scoped(spec: Comparison, side: str, scope: CheckScope) -> str:
    """One side's rows with their partition (``_partition``), within ``scope``."""
    query = f"SELECT *, {spec.partition_sql()} AS _partition FROM ({side})"
    conditions = []
    if scope.parks is not None:
        conditions.append(f"park_id IN ({_ids(scope.parks)})")
    if scope.since is not None and spec.by_day:
        since = f"DATE '{scope.since.isoformat()}'"
        conditions.append(f"(_partition IS NULL OR _partition >= {since})")
    if not conditions:
        return query
    return f"SELECT * FROM ({query}) WHERE {' AND '.join(conditions)}"


def _hashed(spec: Comparison, side: str) -> str:
    """A side's row count and order-independent hash per partition."""
    columns = [_name(column) for column in spec.columns]
    if spec.ties is not None:
        columns.append("_tied")
    hashed = f"sum(hash({', '.join(columns)})::HUGEINT)"
    return (
        f"SELECT _partition, count(*) AS _rows, {hashed} AS _hash FROM ({side}) GROUP BY _partition"
    )


def _ids(parks: Sequence[int]) -> str:
    return ", ".join(str(int(park)) for park in parks)


def _leftovers(
    db: duckdb.DuckDBPyConnection, relation: str, spec: Comparison
) -> dict[date | int | None, Rows]:
    """The rows one side holds more often than the other, per partition: counts and samples."""
    counts = dict(
        db.execute(f"SELECT _partition, count(*) FROM {relation} GROUP BY ALL").fetchall()
    )
    order = ", ".join(_name(column) for column in sample_order(spec))
    cursor = db.execute(
        f"SELECT * FROM {relation} QUALIFY row_number() OVER "
        f"(PARTITION BY _partition ORDER BY {order}) <= {PARTITION_SAMPLES} "
        f"ORDER BY _partition NULLS FIRST, {order}"
    )
    names = [column[0] for column in cursor.description]
    samples: dict[date | int | None, list[dict[str, Any]]] = {}
    for row in cursor.fetchall():
        values = dict(zip(names, row, strict=True))
        samples.setdefault(values.pop("_partition"), []).append(values)
    return {
        partition: Rows(int(count), tuple(samples.get(partition, ())))
        for partition, count in counts.items()
    }


def _triage(
    db: duckdb.DuckDBPyConnection, scope: CheckScope, differences: list[PartitionDifference]
) -> tuple[int, list[PartitionDifference], tuple[Drifted, ...]]:
    """Find dbt incremental drift in the differing partitions of ``wait_readings`` (step 5)."""
    parks = "" if scope.parks is None else f" AND f.park_id IN ({_ids(scope.parks)})"
    flagged = _FLAGGED.format(partition="CAST(f.observed_at AS DATE)")
    db.execute(
        "CREATE OR REPLACE TEMP TABLE check_drift AS " + _DRIFT.format(flagged=flagged, parks=parks)
    )
    per_partition = dict(
        db.execute("SELECT _partition, count(*) FROM temp.check_drift GROUP BY ALL").fetchall()
    )
    explained = dict(db.execute(_EXPLAINED).fetchall())
    samples = db.execute(
        "SELECT observation_key, _partition, stored, rejoined FROM temp.check_drift "
        f"ORDER BY observation_key LIMIT {DRIFT_SAMPLES}"
    ).fetchall()
    drifted = tuple(
        Drifted(key, partition, tuple(stored), tuple(rejoined))
        for key, partition, stored, rejoined in samples
    )
    classified = [
        replace(
            difference,
            drift=int(per_partition.get(difference.partition, 0)),
            explained=bool(explained.get(difference.partition, False)),
        )
        for difference in differences
    ]
    return sum(int(count) for count in per_partition.values()), classified, drifted


def check_units(settings: Settings) -> list[Unit]:
    """A check's units, in order: bronze's open queries, the ledger, silver, the comparisons.

    Bronze's queries are what ``lakehouse bronze`` would run now
    (``bronze.plan_queries``): each busy source's days that are not sealed, and
    each small source. A check plans them once it has pinned its version, and
    runs them first. Bronze lists an open day's folder only when it runs, and
    the live collector lands files in it all day, while each build compacts
    whatever has landed: so bronze, run before the check, would lack the files
    that landed between its listing and the pinned version's compaction (the 3b
    review's open-day race). Listing them after the pin finds every file the
    pinned version loaded, except a file that landed in a day after its seal.
    Reads folder names and seal markers only.
    """
    from ridequeues.lakehouse.bronze import plan_queries

    return [*(Unit("bronze", table, day) for table, day in plan_queries(settings)), *UNITS]


def start(settings: Settings, scope: CheckScope) -> CheckContext:
    """Begin a check: empty its folder, pin and hold the version, select its inputs.

    Steps 1 and 2's selection, in the process that runs the check, or in an
    isolated check's parent, so that every child uses the same version.
    """
    files = CheckFiles(settings)
    files.clear()
    try:
        with pin_version(settings, hold=files.pinned) as pinned:
            assert pinned.held is not None  # or pin_version raised HoldRefused
            manifest_selection(settings, pinned, files.root)
            return CheckContext(
                version=pinned.version,
                database=pinned.held,
                pinned=pinned.to_json(),
                scope=scope,
            )
    except BaseException:
        files.release()
        raise


def run_units(
    settings: Settings,
    context: CheckContext,
    units: Sequence[Unit],
    *,
    spark: Callable[[], SparkSession],
    record: RunRecord,
    done: Callable[[Unit], bool] | None = None,
) -> None:
    """Run a check's units, in ``check_units``' order: bronze, the ledger, silver, the comparisons.

    ``units`` are those left (all of them in a check without children). Bronze's
    queries go into the run record as a bronze run's do (``bronze.record_bronze``);
    every other finished unit's result goes into the check's folder
    (``CheckFiles``), and ``finish`` makes the report of them. ``spark`` starts
    Spark when first called: a child with only comparisons left never starts it.
    ``done`` (an isolated child's ``Child.done``) is called after each unit and
    returns True to stop before the next. Raises ``LedgerNotReady`` when bronze
    lacks some of the version's inputs; silver is then not built.
    """
    files = CheckFiles(settings)
    left = list(units)

    def finished(unit: Unit) -> bool:
        return done is not None and done(unit)

    queries = [(unit.table, unit.day) for unit in left if unit.layer == "bronze"]
    if queries:
        from ridequeues.lakehouse.bronze import record_bronze, run_bronze

        ended = False

        def after_query(query: QueryResult) -> bool:
            nonlocal ended
            ended = finished(Unit("bronze", query.table, query.day))
            return ended

        report = run_bronze(settings, spark(), queries=queries, between_units=after_query)
        record_bronze(record, report, list(dict.fromkeys(table for table, _ in queries)))
        if ended:
            return
    if LEDGER in left:
        started = time.monotonic()
        result = ledger(spark(), settings, files.selection)
        record.timings["check.ledger"] = round(time.monotonic() - started, 3)
        files.save(LEDGER, result.to_json())
        if not result.ready:
            raise LedgerNotReady(_not_ready(result))
        if finished(LEDGER):
            return
    building = [unit.table for unit in left if unit.layer == "silver"]
    if building:
        stopped = False

        def after(table: TableResult) -> bool:
            nonlocal stopped
            record.timings[f"check.silver.{table.table}"] = table.seconds
            stopped = finished(Unit("silver", table.table))
            return stopped

        written = [table for table in SILVER_TABLES if table not in building]
        build_silver(
            spark(), settings, files.selection, files.silver, skip=written, between_units=after
        )
        if stopped:
            return
    comparisons = [unit for unit in left if unit.layer == "compare"]
    if not comparisons:
        return
    db = open_version(
        context.database, context.version, spill=files.spill, memory_limit=duckdb_memory(settings)
    )
    with closing(db):
        duckdb_delta.load(db)  # installed by `lakehouse setup`; never downloaded here
        for unit in comparisons:
            checked = compare_table(
                db, unit.table, delta_source(files.silver / unit.table), context.scope
            )
            record.timings[f"check.compare.{unit.table}"] = checked.seconds
            files.save(unit, checked.to_json())
            if finished(unit):
                return


def finish(
    settings: Settings, context: CheckContext, record: RunRecord, *, stopped: str | None = None
) -> str:
    """End a check: its report into the run record, the hold ended; return its summary.

    The report (``counts.check``) is made of the units' results in the check's
    folder. A check that compared every table and found a difference records an
    error, so the command exits with 1.
    """
    files = CheckFiles(settings)
    report = _report(files, context)
    record.counts["check"] = report
    if report["complete"] and not report["ok"]:
        record.errors.append(
            {
                "step": "check",
                "error": f"Silver differs from warehouse version {context.version} in "
                f"{_count(report['differing_partitions'], 'partition')} (counts.check)",
            }
        )
    files.release()
    return summary(report, stopped=stopped)


def run_check(
    settings: Settings, spark: Callable[[], SparkSession], record: RunRecord, scope: CheckScope
) -> None:
    """A whole check in this process (a demo dataset without ``--isolated``).

    Prints the summary to stderr; the report goes into ``record``.
    """
    context = start(settings, scope)
    try:
        run_units(settings, context, check_units(settings), spark=spark, record=record)
    except LedgerNotReady as error:
        record.errors.append({"step": "check.ledger", "error": str(error)})
    finally:
        print(finish(settings, context, record), file=sys.stderr, flush=True)


def supervise_check(
    settings: Settings,
    record: RunRecord,
    scope: CheckScope,
    *,
    max_minutes: int | None,
    live: bool,
) -> str | None:
    """An isolated check's parent: it pins and selects, then plans; children do the rest.

    The pin and the selection read the whole compaction manifest, and the plan
    reads it again, so the parent first waits as it would before a child (room
    in RAM, no tested build, ``--max-minutes``), then does them at a child's
    priorities (``isolation.lowered``). The children's units come from the
    journal, with the pinned version and the scope (``CheckContext``): a Spark
    child runs bronze's open queries, the ledger and silver, then hands over to
    a child that compares (``supervisor.FRESH_CHILD``). The guards stop and
    restart children as for any isolated run. Prints the plan and the summary
    to stderr; returns why the run stopped early, as ``supervisor.supervise``
    does.
    """
    from ridequeues.lakehouse import supervisor
    from ridequeues.lakehouse.isolation import Limits, lowered

    deadline = None if max_minutes is None else record.started_at + timedelta(minutes=max_minutes)
    isolation = supervisor.describe(settings, [], None, deadline)  # its plan follows the pin
    record.isolation = isolation
    stopped = supervisor.wait_for_room(settings, isolation, deadline)
    if stopped is not None:
        print(
            f"Lakehouse check: stopped ({stopped}) before it pinned a warehouse version",
            file=sys.stderr,
            flush=True,
        )
        return stopped
    limits = Limits(
        memory_bytes=bytes_from(settings.lakehouse_memory_limit), cpu=settings.lakehouse_cpu
    )
    with lowered(limits):
        context = start(settings, scope)
    try:
        with lowered(limits):
            units = check_units(settings)  # after the pin: see check_units
            estimates = supervisor.manifest_files(settings, units)
        isolation["plan"] = supervisor.plan_section(units, estimates)
        print(plan_text(settings, context, isolation), file=sys.stderr, flush=True)
        journal = supervisor.Journal.of(Lakehouse(settings), record.run_id)
        journal.start(units, reopen=(), deadline=deadline, check=context.to_json())
        record.save()
        command = supervisor.child_command(settings, "check", record.run_id, live=live)
        stopped = supervisor.supervise(settings, record, journal, command)
    finally:
        print(finish(settings, context, record, stopped=stopped), file=sys.stderr, flush=True)
    return stopped


def plan_text(settings: Settings, context: CheckContext, isolation: Mapping[str, Any]) -> str:
    """What an isolated check prints before it starts a child."""
    from ridequeues.lakehouse.supervisor import bronze_lines

    files = CheckFiles(settings)
    selected = pq.read_metadata(files.selection).num_rows
    plan = isolation["plan"]
    silver = (
        f"the ledger, then silver from the {_count(selected, 'raw file')} the version loaded, "
        f"into {files.silver}"
    )
    lines = [
        f"Isolated lakehouse check against warehouse version {context.version}: memory cap "
        f"{isolation['memory_limit']}, RAM reserve {isolation['ram_reserve']}, CPU priority "
        f"{isolation['cpu']}",
    ]
    if plan["bronze"]:
        lines += [
            "  A Spark child: first bronze's open queries, so that bronze holds every file the "
            "version loaded,",
            *bronze_lines(plan, indent="    "),
            f"  then {silver}",
        ]
    else:
        lines.append(f"  A Spark child: {silver}")
    lines.append(
        f"  Then a DuckDB child: each table compared partition by partition, {_scope(context)}"
    )
    if plan["bronze"] and plan["files_from"] is not None:
        lines.append(
            "  File counts are the compaction manifest's: it has not seen the newest files."
        )
    if isolation["deadline"] is not None:
        lines.append(f"  No unit starts after {isolation['deadline']} (--max-minutes).")
    return "\n".join(lines)


def summary(report: Mapping[str, Any], *, stopped: str | None = None) -> str:
    """A check's report in a few lines, for the console."""
    lines = [f"Lakehouse check against warehouse version {report['version']['version']}"]
    found = report["ledger"]
    if found is None:
        lines.append("  ledger: not run")
    elif not found["ready"]:
        lists = _ledger_lists(found, advice=False)
        lines.append(f"  ledger: not ready ({'; '.join(lists)}); silver was not built")
    for name, table in report["tables"].items():
        if table is None:
            lines.append(f"  {name}: not compared")
            continue
        compared, differing = len(table["partitions"]), table["differences"]
        if not differing:
            lines.append(f"  {name}: {_count(compared, 'partition')}, none differs")
            continue
        lines.append(f"  {name}: {len(differing)} of {_count(compared, 'partition')} differ")
        for difference in differing[:SUMMARY_PARTITIONS]:
            partition = "NULL" if difference["partition"] is None else difference["partition"]
            cause = "; dbt incremental drift" if difference["explained"] else ""
            lines.append(
                f"    {partition}: {_count(difference['only_in_silver']['count'], 'row')} "
                f"only in silver, {difference['only_in_dbt']['count']} only in dbt{cause}"
            )
        if len(differing) > SUMMARY_PARTITIONS:
            lines.append("    ... (the report in the run record lists every one)")
    if report["ok"]:
        lines.append("Silver matches the warehouse.")
    elif stopped is not None:
        lines.append(f"The check stopped ({stopped}) before it compared every table.")
    elif report["complete"]:
        partitions = _count(report["differing_partitions"], "partition")
        lines.append(f"Silver differs from the warehouse in {partitions}.")
    else:
        lines.append("The check did not finish: the run record's errors say why.")
    return "\n".join(lines)


def _report(files: CheckFiles, context: CheckContext) -> dict[str, Any]:
    """A check's report, made of its units' results: ``ok`` when every partition matches."""
    found = files.load(LEDGER)
    tables = {table: files.load(Unit("compare", table)) for table in TABLES}
    complete = (
        found is not None
        and bool(found["ready"])
        and all(table is not None for table in tables.values())
    )
    differing = sum(len(table["differences"]) for table in tables.values() if table is not None)
    selected = pq.read_metadata(files.selection).num_rows if files.selection.is_file() else None
    return {
        "ok": complete and differing == 0,
        "complete": complete,
        "version": context.pinned,
        "scope": context.scope.to_json(),
        "folder": str(files.root),
        "selected_files": selected,
        "ledger": found,
        "differing_partitions": differing,
        "tables": tables,
    }


def _not_ready(result: Ledger) -> str:
    lists = _ledger_lists(result.to_json(), advice=True)
    return f"The ledger is not ready: {'; '.join(lists)}. Silver was not built"


def _ledger_lists(found: Mapping[str, Any], *, advice: bool) -> list[str]:
    """A phrase for each of a ledger's lists that keep it from being ready (as JSON).

    Files missing in bronze are split by their day: one bronze has sealed, where
    the file landed after the seal, or one it has not. ``advice`` adds what to do.
    """
    missing, sealed = found["missing_in_bronze"], found["reopen"]
    late = sum(
        int(entry["count"])
        for name, days in missing.items()
        for day, entry in days.items()
        if day in sealed.get(name, ())
    )
    unsealed = _files(missing) - late
    phrases = []
    if late:
        days = ", ".join(sorted({day for listed in sealed.values() for day in listed}))
        phrase = f"{_count(late, 'file')} missing in bronze in days it sealed ({days})"
        if advice:
            phrase += (
                ": they landed after the seal; run `lakehouse bronze --reopen <day>` for each "
                "day (with --live on the live dataset), then check again"
            )
        phrases.append(phrase)
    if unsealed:
        phrase = f"{_count(unsealed, 'file')} missing in bronze in days it has not sealed"
        if advice:
            phrase += (
                ": the check's own bronze queries list those days after the pin, so one of "
                "them failed (the errors say why), or the day began after the check planned "
                "them; check again"
            )
        phrases.append(phrase)
    for name, label, what in (
        ("never_readable", "never readable by bronze", "name them to the owner"),
        (
            "row_count_mismatches",
            "with other rows in bronze than the warehouse loaded",
            "bronze's table needs a repair",
        ),
    ):
        if found[name]:
            phrase = f"{_count(_files(found[name]), 'file')} {label}"
            phrases.append(f"{phrase} ({what})" if advice else phrase)
    return phrases


def _files(entries: Mapping[str, Any]) -> int:
    """How many files one of the ledger's lists (as JSON) holds, across its datasets."""
    total = 0
    for entry in entries.values():
        if "count" in entry:
            total += int(entry["count"])
        else:  # missing_in_bronze: by day
            total += sum(int(day["count"]) for day in entry.values())
    return total


def _scope(context: CheckContext) -> str:
    scope = context.scope
    if scope.parks is None and scope.since is None:
        return "every park and day"
    parts = []
    if scope.parks is not None:
        parts.append(f"parks {', '.join(str(park) for park in scope.parks)}")
    if scope.since is not None:
        parts.append(f"days from {scope.since}")
    return " and ".join(parts) + " only (silver is built from everything)"


def _rows_json(rows: Rows) -> dict[str, Any]:
    return {
        "count": rows.count,
        "samples": [{name: _plain(value) for name, value in row.items()} for row in rows.samples],
    }


def _plain(value: Any) -> Any:
    """A value DuckDB returned, as JSON can hold it: times and dates as ISO text."""
    if isinstance(value, datetime | date | time_of_day):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"
