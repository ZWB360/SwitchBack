"""Bronze: land every raw Parquet file in a Delta table, exactly once.

Bronze is the lakehouse's first layer: the collector's rows unchanged, plus
columns saying where each row came from (spec Sections 3 and 4). It is built with
Spark *Structured Streaming*, Spark's engine for data that keeps arriving. A
streaming query joins a *source* (here, the Parquet files in some raw folders) to
a *sink* (here, a Delta table) and keeps a *checkpoint*: a folder where it records
which files it has read and which *micro-batches* (the slices of input it
processes one at a time) it has committed. Started with
``trigger(availableNow=True)``, a query processes every file that exists now,
then stops. So each run picks up exactly the files that are new since the last
one, a rerun with nothing new writes nothing, and an interrupted run resumes
where it stopped: the Delta sink skips any micro-batch the table already holds.

The busy datasets (wait times, collection log, weather, published hours, cycle
log) get one query, and one checkpoint, per day folder, so no query ever lists
or remembers more than one day's files; each small dataset gets a single query. Once a day is old enough
it is *sealed*: a small JSON marker records its counts, and later runs skip the
day without listing it. ``reopen`` removes a seal so a run looks at the day
again; its checkpoint still knows every file it read, so only new files land.

A checkpoint remembers each file by its full path, as text. So Spark is always
given the raw folder as it is spelled on disk (``raw_root``), and the folder is
recorded beside each table's checkpoints: a run whose raw folder is somewhere
else (a moved dataset) is refused, as every file would look new.

The caller holds the writer lock (``layout.writer_lock``): two writers sharing a
checkpoint would corrupt it.

The two raw folders of JSON evidence (part 3c) go through the same runs:
``run_bronze`` and ``plan_queries`` take their names like a dataset's, and hand
each of their days to ``evidence.py``, which lands the files as bytes.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import (
    _DRIVE,
    Lakehouse,
    RunRecord,
    _absolute,
    command_hint,
    write_json,
)
from ridequeues.lakehouse.sources import (
    EVIDENCE,
    SOURCES,
    BronzeSource,
    EvidenceSource,
    arrow_to_spark,
    day_files,
    day_glob,
    evidence_days,
    source_days,
    whole_glob,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

LOGGER = logging.getLogger(__name__)

# Only a safety cap: a day normally goes in one micro-batch (spec Section 4).
MAX_FILES_PER_TRIGGER = 50_000
PARTITION_COLUMN = "_source_day"
ERROR_CHARS = 2_000
# SQL settings for bronze's queries: set on the session for the run, then restored.
BRONZE_CONF = {
    # Spark plans a read as if opening a file cost as much as reading 4 MB, so it
    # gives each task few small files, and each task writes its own output file.
    # Raw files are a few kilobytes: at 64 KB a task takes hundreds of them, so a
    # day lands as a handful of Parquet files instead of hundreds.
    "spark.sql.files.openCostInBytes": "64k",
    # Delta's optimized writes regroup the rows of each partition (here, a day)
    # before writing, into files of up to 512 MB: one file a day instead of one
    # per read task. Measured on 2026-10-22: 1 file instead of 2 for a day of 200
    # or 2,000 tiny files, in no more time. Without it a live day (about 40,000
    # files) would land as roughly 20 files (estimated from Spark's packing rule).
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    # Rows added are summed from a query's progress reports, of which Spark keeps
    # 100 by default. A day normally takes one micro-batch, but a small
    # max_files_per_trigger can take many.
    "spark.sql.streaming.numRecentProgressUpdates": "1000",
}
SOURCE_OPTIONS = {
    # Parquet files only. Spark also skips hidden names itself (starting with "."
    # or "_"), such as a writer's temporary file.
    "pathGlobFilter": "*.parquet",
    # By default a file source ignores an unseen file a week older than the newest
    # file it has seen, to bound what it remembers. A late or restored file can be
    # that old, so never skip one: each query remembers only one day, or one small
    # dataset, anyway.
    "maxFileAge": "36500d",
}


# In each table's checkpoint folder (``_ckpt/b/<table>/``): the raw folder its
# checkpoints remember files under, so ``reset`` removes it with them.
ROOT_RECORD = "raw_root.json"


class RawRootChanged(RuntimeError):
    """The raw folder is not where a table's checkpoints remember it, so bronze refuses."""


class CheckpointLost(RuntimeError):
    """Bronze holds rows of a query's day, but not the checkpoint that remembers their files."""


class SealRefused(RuntimeError):
    """A day's ledger does not balance, so it is not sealed and stays open."""


@dataclass(frozen=True)
class QueryResult:
    """One streaming query of a bronze run: one day of a busy source, or a small source."""

    table: str
    day: date | None  # None for a small source's single query over all its days
    rows: int = 0  # rows this run added
    seconds: float = 0.0
    error: str | None = None  # why it failed; None when it succeeded


@dataclass
class BronzeReport:
    """What one bronze run did; the command turns it into the run record."""

    queries: list[QueryResult] = field(default_factory=list)
    reopened: list[tuple[str, date]] = field(default_factory=list)  # seals removed
    sealed: list[tuple[str, date]] = field(default_factory=list)
    # Whether this Spark gives each row's position in its file (_metadata.row_index),
    # stored as _source_row; None when the run started no query.
    row_index: bool | None = None

    @property
    def failures(self) -> list[QueryResult]:
        return [query for query in self.queries if query.error is not None]

    def rows(self, table: str) -> int:
        """The rows this run added to one bronze table."""
        return sum(query.rows for query in self.queries if query.table == table)


def run_bronze(
    settings: Settings,
    spark: SparkSession,
    *,
    tables: Sequence[str] | None = None,
    since: date | None = None,
    until: date | None = None,
    max_days: int | None = None,
    reopen: Iterable[date] = (),
    today: date | None = None,
    max_files_per_trigger: int = MAX_FILES_PER_TRIGGER,
    queries: Sequence[tuple[str, date | None]] | None = None,
    between_units: Callable[[QueryResult], bool] | None = None,
) -> BronzeReport:
    """Ingest every raw file that is not in bronze yet, one streaming query at a time.

    ``tables`` picks the sources (default: the nine Parquet datasets, in registry
    order); an evidence folder (``EVIDENCE``) is a busy source that runs only
    when named, after them, its days landed by ``evidence.ingest``. A busy
    source runs its day folders that are not sealed, from ``since`` to ``until``
    (inclusive), oldest first, at most ``max_days`` of them, so a long backfill
    can go in bounded sessions. A small source is always one query over all its
    days (``plan_queries`` lists them). Days in ``reopen`` lose their seal first.
    A day that succeeds and is more than ``settings.lakehouse_seal_after_days``
    older than ``today`` (default: today in UTC) is sealed. A failing query is
    recorded in ``report.failures`` and the run goes on with the next one. A
    source whose checkpoints remember another raw folder (``root_change``) stops
    the whole run with ``RawRootChanged`` before anything changes.

    ``queries`` runs exactly these ``(table, day)`` queries, in this order,
    instead of choosing them from ``tables``, ``since``, ``until`` and
    ``max_days``: an isolated run's child runs the ones its run planned and no
    earlier child finished (``supervisor.py``). Then only those days lose their
    seal, so a reopened day an earlier child already resealed stays sealed.
    ``between_units`` is called with each query's result as the query ends (and
    its day is sealed), and returning True stops the run before the next query.
    """
    if max_files_per_trigger < 1:
        raise ValueError(f"max_files_per_trigger must be at least 1, not {max_files_per_trigger}")
    if queries is None:
        sources = _sources(tables)
        planned = plan_queries(
            settings, tables=tables, since=since, until=until, max_days=max_days, reopen=reopen
        )
    elif tables is not None or since is not None or until is not None or max_days is not None:
        raise ValueError("queries replaces tables, since, until and max_days")
    else:
        planned = _checked(queries)
        sources = _sources(list(dict.fromkeys(table for table, _ in planned)))
    for source in sources:  # before anything changes, a reopen included
        changed = root_change(settings, source)
        if changed is not None:
            raise RawRootChanged(changed)
    lakehouse = Lakehouse(settings)
    today = today or datetime.now(UTC).date()
    report = BronzeReport()
    for source in sources:
        for reopened in sorted(set(reopen)) if source.per_day else ():
            if queries is not None and (source.table, reopened) not in planned:
                continue
            marker = lakehouse.seal(source.table, reopened)
            if marker.exists():
                marker.unlink()
                report.reopened.append((source.table, reopened))
    with _session_conf(spark, BRONZE_CONF):
        for table, day in planned:
            old = day is not None and (today - day).days > settings.lakehouse_seal_after_days
            if table in EVIDENCE:
                from ridequeues.lakehouse import evidence  # it builds on this module

                evidence.ingest(
                    settings,
                    spark,
                    EVIDENCE[table],
                    day,
                    report,
                    seal=old,
                    max_files=max_files_per_trigger,
                )
            else:
                _ingest(
                    settings,
                    spark,
                    SOURCES[table],
                    day,
                    report,
                    seal=old,
                    max_files=max_files_per_trigger,
                )
            if between_units is not None and between_units(report.queries[-1]):
                break
    return report


def record_bronze(record: RunRecord, report: BronzeReport, tables: Sequence[str]) -> None:
    """Put a bronze run in a run record: per table, its queries, rows, failures and seals.

    ``counts.bronze.<table>`` gets the queries, the rows added (in all and per
    day), the failed queries, and the days sealed and reopened; each failure is
    also an error. ``lakehouse bronze`` records its run so, and so does a check,
    which runs bronze's open queries first.
    """
    counts = record.counts.setdefault("bronze", {})
    for table in tables:
        queries = [query for query in report.queries if query.table == table]
        counts[table] = {
            "queries": len(queries),
            "rows": sum(query.rows for query in queries),
            "failed": sum(query.error is not None for query in queries),
            "days": {str(query.day): query.rows for query in queries if query.day is not None},
            "sealed": [str(day) for name, day in report.sealed if name == table],
            "reopened": [str(day) for name, day in report.reopened if name == table],
        }
        record.timings[f"bronze.{table}"] = round(sum(query.seconds for query in queries), 3)
    if report.row_index is not None:  # whether bronze stores _source_row
        record.counts["source_row"] = report.row_index
    for failure in report.failures:
        day = None if failure.day is None else str(failure.day)
        record.errors.append(
            {"step": "bronze", "table": failure.table, "day": day, "error": failure.error}
        )


def plan_queries(
    settings: Settings,
    *,
    tables: Sequence[str] | None = None,
    since: date | None = None,
    until: date | None = None,
    max_days: int | None = None,
    reopen: Iterable[date] = (),
) -> list[tuple[str, date | None]]:
    """The queries a bronze run makes, in order, as ``(table, day)``; changes nothing.

    For each source of ``tables`` (default: the nine Parquet datasets, in
    registry order; the evidence folders only when named, after them): a busy
    source's days that are not sealed, within ``since`` and ``until``, oldest
    first, at most ``max_days`` of them; a small source's single query, with day
    None, once any of its days has landed. A day in ``reopen`` counts as not
    sealed, as the run removes its seal first. Reads folder names and seal
    markers only, never a day's files.
    """
    if max_days is not None and max_days < 1:
        raise ValueError(f"max_days must be at least 1, not {max_days}")
    lakehouse = Lakehouse(settings)
    reopened = frozenset(reopen)
    return [
        (source.table, day)
        for source in _sources(tables)
        for day in _days(settings.raw_dir, lakehouse, source, since, until, max_days, reopened)
    ]


def start_query(
    settings: Settings,
    spark: SparkSession,
    source: BronzeSource,
    day: date | None,
    *,
    max_files_per_trigger: int = MAX_FILES_PER_TRIGGER,
) -> StreamingQuery:
    """Start bronze's query for one day of a source (``None``: a small source) and return.

    ``run_bronze`` waits for each query to finish; this returns at once, so a
    test can stop a query part of the way through. It runs with the session's
    current settings: ``run_bronze`` adds ``BRONZE_CONF``, which changes how
    rows are packed into files and how many progress reports Spark keeps, not
    which rows land.
    """
    query, _ = _start(settings, spark, source, day, max_files_per_trigger, row_index=None)
    return query


def raw_root(settings: Settings) -> str:
    """The raw folder as Spark is given it: absolute, with the spelling it has on disk.

    Spark's file source remembers each file it has read by its full path, as
    text. On Windows one folder has many spellings (``Data`` and ``data``, or a
    working directory typed in lower case in a shell), and to Spark each one
    names new files: a run with another spelling would ingest every file of an
    open day again. ``Path.resolve`` returns the spelling on disk, whatever was
    typed, and follows links.
    """
    return _absolute(str(Path(settings.raw_dir).resolve()))


def root_change(settings: Settings, source: BronzeSource | EvidenceSource) -> str | None:
    """Why ``source``'s checkpoints cannot go on with today's raw folder, or None.

    A moved dataset (or a folder renamed on disk) gives every raw file a new
    path, so each would look new. ``lakehouse check`` reports the same text.
    """
    recorded = _recorded_root(Lakehouse(settings), source.table)
    current = raw_root(settings)
    if recorded is None or recorded == current:
        return None
    reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
    return (
        f"The checkpoints of bronze {source.table} remember raw files under {recorded}, and "
        f"raw is at {current} now. Spark remembers files by their full path, so it would "
        f"ingest every file of an open day again. Put raw back at {recorded}, or run {reset}, "
        "then bronze again"
    )


def _recorded_root(lakehouse: Lakehouse, table: str) -> str | None:
    """The raw folder a table's checkpoints remember, or None when none remembers any.

    Checkpoints made before roots were recorded have no record: the next query
    records the current folder, the only one there is to go by.
    """
    folder = lakehouse.checkpoints(table)
    record = folder / ROOT_RECORD
    if not record.is_file() or not _has_checkpoint(folder):
        return None
    recorded: str = json.loads(record.read_text(encoding="utf-8"))["raw_root"]
    return recorded


def _has_checkpoint(folder: Path) -> bool:
    """Whether a table's checkpoint folder holds any checkpoint (one folder each)."""
    try:
        with os.scandir(folder) as entries:
            return any(entry.is_dir() for entry in entries)
    except FileNotFoundError:
        return False


def _lost_checkpoint(
    spark: SparkSession, settings: Settings, source: BronzeSource, day: date | None
) -> str | None:
    """Why a query must not start: bronze holds rows of its day, but no checkpoint.

    A query without a checkpoint remembers no file, so it would ingest them all
    again, as duplicates. A new day has no partition folder in the table yet,
    so the usual case costs no Spark job.
    """
    lakehouse = Lakehouse(settings)
    if lakehouse.checkpoint(source.table, day).exists():
        return None
    table = lakehouse.bronze(source.table)
    folder = table if day is None else table / f"{PARTITION_COLUMN}={day:%Y-%m-%d}"
    if not (table / "_delta_log").is_dir() or not folder.is_dir():
        return None
    from pyspark.sql import functions as F

    rows = spark.read.format("delta").load(_spark_path(table))
    if day is not None:
        rows = rows.where(F.col(PARTITION_COLUMN) == F.lit(day))
    if rows.isEmpty():
        return None
    held = "this dataset" if day is None else f"{day}"
    reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
    return (
        f"Bronze {source.table} holds rows of {held} but the checkpoint that remembers their "
        f"files is gone, so a query would ingest every file again. Run {reset}, then bronze again"
    )


def file_counts(frame: DataFrame) -> DataFrame:
    """Each raw file's rows in a bronze table, and whether they landed more than once.

    One row per ``_source_day`` and ``_source_file``, with ``rows`` and
    ``twice``. A file landed once when each of its rows is there once: each
    ``_source_row``, its position in the file, appears once. Without
    ``_source_row`` (a Spark that does not offer it), ``_ingested_at`` tells: a
    file is read in one micro-batch, whose rows all share one ``_ingested_at``,
    so a second value means a second landing.
    """
    from pyspark.sql import functions as F

    rows = F.count(F.lit(1))
    if "_source_row" in frame.columns:
        twice = rows > F.count_distinct("_source_row")
    else:
        twice = F.count_distinct("_ingested_at") > 1
    return frame.groupBy(PARTITION_COLUMN, "_source_file").agg(
        rows.alias("rows"), twice.alias("twice")
    )


def _remember_root(lakehouse: Lakehouse, table: str, root: str) -> None:
    """Record the raw folder a table's queries read, unless a checkpoint already did."""
    if _recorded_root(lakehouse, table) is None:
        write_json(lakehouse.checkpoints(table) / ROOT_RECORD, {"raw_root": root})


def source_file_column(file_path: Column, raw_dir: Path) -> Column:
    """``_source_file``: a Spark file URI as a path relative to ``raw_dir``.

    The Spark twin of ``layout.to_raw_relative``, made of Spark's own string
    functions: a Python function (a UDF) would send every row to a Python
    worker process and back. A file outside ``raw_dir`` fails the query.
    """
    from pyspark.sql import functions as F

    root = _absolute(str(raw_dir))
    prefix = root.rstrip("/") + "/"
    # file:/D:/x, file:///D:/x and file://localhost/D:/x all name /D:/x. A host
    # (file://server/x) is not this computer: its "//" stays and fails the check.
    path = F.regexp_replace(file_path, r"^file:(?://localhost(?=/)|//(?=/))?", "")
    # Undo the URI's percent-encoding (%20 is a space). Spark's url_decode is
    # Java's decoder for form data, which also reads "+" as a space; in a URI
    # path "+" is a plus sign, so encode it first.
    path = F.url_decode(F.regexp_replace(path, r"\+", "%2B"))
    path = F.regexp_replace(path, r"^/([A-Za-z]:)", "$1")  # a URI writes D:/x as /D:/x
    head = F.substring(path, 1, len(prefix))
    # Windows compares paths without regard to case; POSIX file systems do not.
    inside = F.lower(head) == prefix.lower() if _DRIVE.match(root) else head == prefix
    outside = F.concat(
        F.lit("Spark read "), file_path, F.lit(f", which is not inside the raw folder {raw_dir}")
    )
    return F.when(inside, F.substr(path, F.lit(len(prefix) + 1))).otherwise(F.raise_error(outside))


def _has_row_index(frame: DataFrame) -> bool:
    """Whether Spark offers each row's position in its file, ``_metadata.row_index``."""
    from pyspark.sql.types import StructType

    metadata = frame.select("_metadata").schema["_metadata"].dataType
    return isinstance(metadata, StructType) and "row_index" in metadata.fieldNames()


def _sources(tables: Sequence[str] | None) -> list[BronzeSource | EvidenceSource]:
    """The sources ``tables`` names, Parquet datasets first; None: the nine Parquet ones."""
    if tables is None:
        return list(SOURCES.values())
    known = [*SOURCES, *EVIDENCE]
    unknown = [table for table in tables if table not in known]
    if unknown:
        raise ValueError(
            f"Unknown bronze table {', '.join(unknown)}; the tables are {', '.join(known)}"
        )
    registered: list[tuple[str, BronzeSource | EvidenceSource]] = [
        *SOURCES.items(),
        *EVIDENCE.items(),
    ]
    return [source for table, source in registered if table in tables]


def _days(
    raw_dir: Path,
    lakehouse: Lakehouse,
    source: BronzeSource | EvidenceSource,
    since: date | None,
    until: date | None,
    max_days: int | None,
    reopen: frozenset[date] = frozenset(),
) -> list[date | None]:
    """The queries a source needs now: its open days in range, or ``None`` for a small one.

    A day in ``reopen`` is open even while its seal is still there.
    """
    if isinstance(source, EvidenceSource):
        existing = evidence_days(raw_dir, source)
    else:
        existing = source_days(raw_dir, source)
    if not source.per_day:
        return [None] if existing else []
    days: list[date | None] = [
        day
        for day in existing
        if (day in reopen or not lakehouse.seal(source.table, day).exists())
        and (since is None or day >= since)
        and (until is None or day <= until)
    ]
    return days[:max_days]


def _checked(queries: Sequence[tuple[str, date | None]]) -> list[tuple[str, date | None]]:
    """Given queries, checked: known tables, a day for each busy source and none for a small one."""
    for table, day in queries:
        source = SOURCES.get(table) or EVIDENCE.get(table)
        if source is None:
            raise ValueError(f"No bronze source named {table!r}")
        if source.per_day == (day is None):
            kind = "a day" if day is None else "no day"
            raise ValueError(f"Bronze {table} needs {kind} in a query, not {day!r}")
    return list(queries)


def _ingest(
    settings: Settings,
    spark: SparkSession,
    source: BronzeSource,
    day: date | None,
    report: BronzeReport,
    *,
    seal: bool,
    max_files: int,
) -> None:
    """Run one query to its end, seal its day if asked, and add the outcome to ``report``."""
    label = "every day" if day is None else str(day)
    started = time.monotonic()
    query: StreamingQuery | None = None
    try:
        query, report.row_index = _start(
            settings, spark, source, day, max_files, row_index=report.row_index
        )
        query.awaitTermination()  # raises the query's error if it failed
        if seal and day is not None:
            _seal(spark, settings, source, day)
            report.sealed.append((source.table, day))
    except Exception as error:  # one failing query must not stop the others
        seconds = round(time.monotonic() - started, 3)
        reason = _describe(error)
        LOGGER.error("Bronze %s, %s failed after %.1f s: %s", source.table, label, seconds, reason)
        rows = 0
        with contextlib.suppress(Exception):  # the batches it committed before failing
            rows = _rows_added(query)
        report.queries.append(QueryResult(source.table, day, rows, seconds, reason))
        return
    rows, seconds = _rows_added(query), round(time.monotonic() - started, 3)
    LOGGER.info("Bronze %s, %s: %d new rows in %.1f s", source.table, label, rows, seconds)
    report.queries.append(QueryResult(source.table, day, rows, seconds))


def _start(
    settings: Settings,
    spark: SparkSession,
    source: BronzeSource,
    day: date | None,
    max_files: int,
    *,
    row_index: bool | None,
) -> tuple[StreamingQuery, bool]:
    """Start one query; ``row_index=None`` first detects whether ``_source_row`` is offered."""
    lakehouse = Lakehouse(settings)
    changed = root_change(settings, source)  # run_bronze checked; start_query has not
    if changed is not None:
        raise RawRootChanged(changed)
    lost = _lost_checkpoint(spark, settings, source, day)
    if lost is not None:
        raise CheckpointLost(lost)
    root = raw_root(settings)
    _remember_root(lakehouse, source.table, root)
    frame = _read(spark, root, source, day, max_files)
    if row_index is None:
        row_index = _has_row_index(frame)
    rows = _with_metadata(frame, Path(root), source, day, row_index=row_index)
    query = (
        rows.writeStream.format("delta")
        .outputMode("append")
        .partitionBy(PARTITION_COLUMN)
        .option("checkpointLocation", _spark_path(lakehouse.checkpoint(source.table, day)))
        .queryName(f"bronze_{source.table}_{'all' if day is None else f'{day:%Y%m%d}'}")
        .trigger(availableNow=True)
        .start(_spark_path(lakehouse.bronze(source.table)))
    )
    return query, row_index


def _read(
    spark: SparkSession, root: str, source: BronzeSource, day: date | None, max_files: int
) -> DataFrame:
    """A stream of one day's raw files of a source, or of every day of a small source.

    ``root`` is the raw folder as ``raw_root`` spells it. It reads the
    contract's columns only, with the declared schema: Spark never guesses a
    stream's schema from its files, and park_id comes from the file's content,
    not from its ``park_id=`` folder name.
    """
    pattern = whole_glob(source) if day is None else day_glob(source, day)
    reader = spark.readStream.schema(arrow_to_spark(source.schema))
    for key, value in SOURCE_OPTIONS.items():
        reader = reader.option(key, value)
    reader = reader.option("maxFilesPerTrigger", max_files)
    return reader.parquet(f"{root}/{pattern}")


def _with_metadata(
    frame: DataFrame, raw_dir: Path, source: BronzeSource, day: date | None, *, row_index: bool
) -> DataFrame:
    """The raw columns, then bronze's own: where each row came from and when it landed.

    ``_metadata`` is a hidden column Spark's file sources offer: the file each
    row came from, its size and modification time, and its position in it.
    """
    from pyspark.sql import functions as F

    source_file = source_file_column(F.col("_metadata.file_path"), raw_dir)
    if day is None:
        # A small source's query reads every day: take each file's day from its folder.
        # A dt= folder that is not a date fails the query (ANSI mode) instead of
        # landing rows without a day.
        folder_day = F.regexp_extract(source_file, r"(?:^|/)dt=(\d{4}-\d{2}-\d{2})/", 1)
        source_day = F.to_date(folder_day, "yyyy-MM-dd")
    else:
        source_day = F.lit(day)
    columns = [F.col(name) for name in source.schema.names]
    columns.append(source_file.alias("_source_file"))
    if row_index:
        columns.append(F.col("_metadata.row_index").alias("_source_row"))
    columns += [
        F.col("_metadata.file_modification_time").alias("_source_modified_at"),
        F.current_timestamp().alias("_ingested_at"),  # the micro-batch's start
        source_day.alias(PARTITION_COLUMN),
    ]
    return frame.select(*columns)


def _seal(spark: SparkSession, settings: Settings, source: BronzeSource, day: date) -> None:
    """Write a finished day's marker, so later runs skip the day without listing it.

    The marker is the day's ledger at seal time: ``files`` counts the raw files
    on disk (those Spark reads), ``rows`` and ``distinct_source_files`` the day's
    rows in bronze. A raw file with no rows (an empty poll) counts in ``files``
    only. It is written only when the ledger balances, as a sealed day is never
    looked at again: every raw file with rows is in bronze, once. A file that
    landed after the query listed the day's folders, or rows that landed twice,
    raise ``SealRefused`` and the day stays open, so the next run takes the file
    (and ``check`` reports the duplicates).
    """
    from pyspark.sql import functions as F

    lakehouse = Lakehouse(settings)
    files = day_files(settings.raw_dir, source, day)
    table = lakehouse.bronze(source.table)
    landed: dict[str, int] = {}  # raw file: its rows in bronze
    twice = 0
    if (table / "_delta_log").is_dir():  # no table yet if no query has written to it
        frame = (
            spark.read.format("delta")
            .load(_spark_path(table))
            .where(F.col(PARTITION_COLUMN) == F.lit(day))
        )
        for row in file_counts(frame).collect():
            landed[row["_source_file"]] = int(row["rows"])
            twice += bool(row["twice"])
    missing = [
        name
        for name in files
        if name not in landed and pq.read_metadata(settings.raw_dir / name).num_rows
    ]
    if missing:
        one = len(missing) == 1
        raise SealRefused(
            f"{_raw_files(len(missing))} with rows {'is' if one else 'are'} not in bronze "
            f"({', '.join(missing[:5])}), so the day is not sealed: the next bronze run looks "
            "at it again"
        )
    if twice:
        reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
        raise SealRefused(
            f"{_raw_files(twice)} landed more than once, so the day is not sealed; run {reset}, "
            "then bronze again"
        )
    marker = {
        "files": len(files),
        "rows": sum(landed.values()),
        "distinct_source_files": len(landed),
        "sealed_at": datetime.now(UTC).isoformat(),
    }
    write_json(lakehouse.seal(source.table, day), marker)


def _raw_files(count: int) -> str:
    return "1 raw file" if count == 1 else f"{count} raw files"


@contextlib.contextmanager
def _session_conf(spark: SparkSession, conf: Mapping[str, str]) -> Iterator[None]:
    """Set SQL settings on the session while bronze runs, then put back what was there.

    They must stay set while each query runs, not only when it starts: Spark
    plans each micro-batch's file reads with the settings of the session that
    created the stream.
    """
    previous = {key: spark.conf.get(key, None) for key in conf}
    try:
        for key, value in conf.items():
            spark.conf.set(key, value)
        yield
    finally:
        for key, earlier in previous.items():
            if earlier is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, earlier)


def _rows_added(query: StreamingQuery | None) -> int:
    if query is None:
        return 0
    return sum(progress.numInputRows for progress in query.recentProgress)


def _describe(error: BaseException) -> str:
    """The first line of the error and of each of its causes, cut short.

    Spark wraps the real reason (say, a file that is not Parquet) in a few
    layers, and the outer message can be as vague as "Exception thrown in
    awaitResult". PySpark keeps each wrapped Java exception in the error's
    ``_cause``; without it, only the outer message is kept.
    """
    lines: list[str] = []
    current: BaseException | None = error
    while current is not None and len(lines) < 10:
        text = str(current).strip()
        first = text.splitlines()[0] if text else ""
        lines.append(f"{type(current).__name__}: {first}")
        current = getattr(current, "_cause", None) or current.__cause__
    described = " | caused by: ".join(lines)
    return described if len(described) <= ERROR_CHARS else described[: ERROR_CHARS - 3] + "..."


def _spark_path(path: Path) -> str:
    """An absolute path with forward slashes, as Spark is given every path.

    Absolute, because a relative one would be taken from the Java process's
    working directory, which need not be Python's.
    """
    return _absolute(str(path))
