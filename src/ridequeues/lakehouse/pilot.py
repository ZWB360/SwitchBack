"""The pilot: measure a sample of the real work before a backfill (3b spec Section 2).

A *backfill* loads every day a source has ever written. On the live dataset
that is millions of raw files, hours of work beside the live service. Before
starting one, ``ridequeues lakehouse pilot --live`` measures a sample of it, in
the same isolated, capped and guarded child processes a backfill uses:

- one *sealed* day of each busy source: by default its newest day folder that is
  more than ``RQ_LAKEHOUSE_SEAL_AFTER_DAYS`` old, which bronze seals as it lands
  it (the collector has finished with it), or the day ``--day`` names;
- each small source whole, as bronze always reads it;
- then silver, from those.

Everything goes into a scratch lakehouse, ``<data_dir>/lakehouse-pilot/``.
``PilotSettings`` gives it the layout of ``lakehouse/``, so the pilot runs
bronze's and silver's own code, and the dataset's lakehouse never changes. Each
pilot empties it first (``start_over``): bronze remembers every file it has read,
so a second pilot would otherwise find nothing new to time. The run records stay
in ``lakehouse-pilot/_runs/``.

The report (``counts.pilot`` in the run record; a summary goes to stderr) has:

- per source, the raw files and rows it read, the seconds that took, and both
  rates (a busy day's files are the ones its seal counted);
- the job's peak *committed* memory (what Windows has promised its processes,
  backed by RAM or the page file: the quantity the job's cap limits) and its peak
  *resident* memory (the working set: the RAM they actually held). Only an
  isolated run has a job; in this process the report has the Spark tree's
  resident peak alone;
- the JVM's metaspace (class metadata) and code cache (compiled code): their
  peaks and bounds. A child's JVM bounds both, and metaspace had the least
  headroom when part 3b measured it (191 of 256 MB): past its bound a run fails
  mid-way with ``OutOfMemoryError: Metaspace``;
- ``refresh``: what part 3c's timed units measured (below);
- the guards' stops, and the page file's use at the start and at the end;
- the *extrapolation*: each source's files in the compaction manifest (all its
  days, counted as ``supervisor.manifest_files`` counts them) times the seconds
  per file measured here. It assumes each day costs per file what the measured
  one did, and the manifest has not seen the newest files: an estimate, not a
  promise. Silver is not extrapolated, because a full refresh reads all of bronze
  at once and its time does not grow file by file; part 3c measures it.

One caution about the rates: the first query in a fresh JVM also pays for the
JVM's warm-up (loading classes, compiling the code it runs most). A live busy
day's tens of thousands of files dwarf that; a demo's handful do not.

Part 3c adds three timed units once silver is built (``TIMED``; 3c spec Section
4), which say whether an hourly ``lakehouse refresh`` fits its budget:

- one full ``ride_versions`` build from the pilot's silver. Every incremental
  refresh rebuilds that table in full, from every complete poll, so its time
  grows with history; its rate (``wait_polls`` rows a second) scales the measured
  day to the live history. It is written to a scratch table (``_timed/``), so
  silver stays as its state records it;
- an incremental refresh after 5 minutes of *synthetic* polls, then another after
  60: each park polls again every ``poll_interval_seconds`` with the rides and
  waits of its newest poll. They are written straight to the pilot's bronze
  tables (``append_polls``), never to ``raw/``, whose files are the dataset's own
  (on the live PC, the live ones). Each refresh is ``lakehouse refresh``'s silver
  half: its plan, then each step, all timed.
"""

from __future__ import annotations

import json
import logging
import shutil
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ridequeues.config import Settings, bytes_from
from ridequeues.lakehouse.bronze import PARTITION_COLUMN
from ridequeues.lakehouse.layout import Lakehouse, RunRecord, _absolute
from ridequeues.lakehouse.silver import TABLES
from ridequeues.lakehouse.sources import SOURCES, day_files, source_days
from ridequeues.lakehouse.supervisor import Unit, manifest_files

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

    from ridequeues.lakehouse.refresh import Decision

LOGGER = logging.getLogger(__name__)

PILOT_DIR = "lakehouse-pilot"  # the pilot's scratch lakehouse, beside the dataset's own
# What the pilot times once silver is built (part 3c), each a unit of its own: one
# full ride_versions build, then an incremental refresh after each of these minutes of
# synthetic polls.
TIMED_LAYER = "pilot"
REFRESH_MINUTES = (5, 60)
TIMED = ("ride_versions", *(f"after_{minutes}_minutes" for minutes in REFRESH_MINUTES))
TIMED_DIR = "_timed"  # the full ride_versions build's table, in the pilot's lakehouse
# The cycle ids and file names of the polls the pilot makes up start with it.
SYNTHETIC = "pilot-synthetic"
# The JVM memory pools the report quotes, by their names in Java 17. The code cache
# is one pool when it is small (a child's is 128 MB) and three "CodeHeap" segments
# when it is 240 MB or more (the JVM's default).
JVM_POOLS = {"Metaspace": "metaspace", "CodeCache": "code_cache"}
CODE_HEAP = "CodeHeap "
NO_DAY_FOLDER = "no raw day folder"


class PilotSettings(Settings):
    """A dataset's settings with its lakehouse moved to the scratch ``lakehouse-pilot/``.

    Every lakehouse path comes from ``lakehouse_dir`` (``layout.Lakehouse``, and
    Spark's warehouse and crash-file folders), so this one change moves them all.
    The raw files, the warehouse and the compaction manifest stay the dataset's.
    """

    @property
    def lakehouse_dir(self) -> Path:
        return self.data_dir / PILOT_DIR


def pilot_settings(settings: Settings) -> PilotSettings:
    """The same settings with the pilot's lakehouse, without reading the environment again."""
    return PilotSettings.model_construct(
        _fields_set=set(settings.model_fields_set), **dict(settings)
    )


@dataclass(frozen=True)
class PilotPlan:
    """A pilot's units in order, and the bronze sources it leaves out, each with why."""

    units: list[Unit]
    skipped: dict[str, str]


def newest_day(settings: Settings, today: date | None = None) -> date:
    """The newest day bronze seals as it lands it: one more than the seal window old."""
    today = today or datetime.now(UTC).date()
    return today - timedelta(days=settings.lakehouse_seal_after_days + 1)


def plan(settings: Settings, *, day: date | None = None, today: date | None = None) -> PilotPlan:
    """One sealed day of each busy source, each small source whole, silver's tables, ``TIMED``.

    A busy source's day is ``day``, or by default its newest day folder that
    bronze seals as it lands it. Reads folder names only, as an isolated run's
    plan does. Raises ``ValueError`` for a ``day`` too new to be sealed, or when
    no source has a day to measure.
    """
    newest = newest_day(settings, today)
    if day is not None and day > newest:
        raise ValueError(
            f"--day {day} is not sealed yet: bronze seals a day once it is more than "
            f"{settings.lakehouse_seal_after_days} days old (RQ_LAKEHOUSE_SEAL_AFTER_DAYS), "
            f"and the pilot measures sealed days, so pick {newest} or earlier"
        )
    units: list[Unit] = []
    skipped: dict[str, str] = {}
    for source in SOURCES.values():
        days = source_days(settings.raw_dir, source)
        if not days:
            skipped[source.table] = NO_DAY_FOLDER
        elif not source.per_day:
            units.append(Unit("bronze", source.table))
        elif day is not None and day not in days:
            skipped[source.table] = f"no day folder for {day}"
        elif day is not None:
            units.append(Unit("bronze", source.table, day))
        elif days[0] > newest:
            skipped[source.table] = (
                f"no day folder older than the seal window ({newest} or earlier)"
            )
        else:
            units.append(Unit("bronze", source.table, max(d for d in days if d <= newest)))
    if not units:
        raise ValueError(
            f"Nothing for the pilot to measure in {settings.raw_dir.resolve().as_posix()}: no "
            f"busy source has a sealed day ({newest} or earlier) and no small source has landed"
        )
    units.extend(Unit("silver", table) for table in TABLES)
    units.extend(Unit(TIMED_LAYER, name) for name in TIMED)
    return PilotPlan(units, skipped)


def start_over(settings: Settings) -> None:
    """Remove an earlier pilot's tables, checkpoints, seals and timed table; its run records stay.

    It uses ``lakehouse reset``'s own code (``maintenance.reset``), which moves
    every piece aside before deleting it, and also removes silver's state and a
    refresh's plan. It refuses any lakehouse but the pilot's own, so it can
    never empty the dataset's.
    """
    from ridequeues.lakehouse import maintenance

    lakehouse = _own(settings, "empties")
    for layer in ("silver", "bronze"):
        report = maintenance.reset(lakehouse, layer, maintenance.layer_tables(layer, None))
        for error in report.errors:  # moved aside, so out of the way; the next pilot retries
            LOGGER.warning("The pilot could not remove %s: %s", error["path"], error["error"])
    shutil.rmtree(lakehouse.root / TIMED_DIR, ignore_errors=True)


def time_unit(name: str, settings: Settings, spark: SparkSession, *, run_id: str) -> dict[str, Any]:
    """Run one of ``TIMED`` in the pilot's lakehouse; return what it measured.

    ``run_id`` names the run's refreshes (``refresh.plan_refresh``), each with its
    minutes after it.
    """
    if name == TIMED[0]:
        return time_ride_versions(settings, spark)
    minutes = {f"after_{minutes}_minutes": minutes for minutes in REFRESH_MINUTES}.get(name)
    if minutes is None:
        raise ValueError(f"The pilot times no {name!r}; it times {', '.join(TIMED)}")
    return time_refresh(settings, spark, minutes, run_id=f"{run_id}-{minutes}m")


def time_ride_versions(settings: Settings, spark: SparkSession) -> dict[str, Any]:
    """One full build of ``ride_versions`` from the pilot's silver, written and timed.

    The build reads every ``wait_polls`` row (``input_rows``) and writes
    ``rows``; ``rows_per_second`` is the input's rate, by which the time scales
    with history. It goes to ``_timed/ride_versions``, so silver's own table
    stays at the version its state records.
    """
    from ridequeues.lakehouse.silver import _last_write, build_ride_versions, write_table

    lakehouse = _own(settings, "writes")
    waits = _read(spark, lakehouse.silver("wait_polls"))
    complete = _read(spark, lakehouse.silver("complete_polls"))
    input_rows = waits.count()
    target = lakehouse.root / TIMED_DIR / "ride_versions"
    started = time.monotonic()
    write_table(build_ride_versions(waits, complete), target)
    seconds = round(time.monotonic() - started, 3)
    _, rows = _last_write(spark, target)
    return {
        "input_rows": input_rows,
        "rows": rows,
        "seconds": seconds,
        "rows_per_second": _rate(input_rows, seconds),
    }


def time_refresh(
    settings: Settings, spark: SparkSession, minutes: int, *, run_id: str
) -> dict[str, Any]:
    """Land ``minutes`` of synthetic polls in the pilot's bronze, then time one refresh of them.

    The refresh is ``lakehouse refresh``'s silver half: its plan
    (``refresh.plan_refresh``, which streams bronze's new commits), then each
    step (``refresh.apply_plan``). A refresh an earlier child left part way (one
    ended for a tested build) is finished first, untimed, so the one timed
    starts from silver as a refresh leaves it. ``polls`` counts the polls the
    timed refresh recomputed, ``rows`` the wait-times rows landed; ``seconds`` is
    the plan's and every step's.
    """
    from ridequeues.lakehouse import refresh

    lakehouse = _own(settings, "writes")
    if lakehouse.silver_plan.exists():
        _follow(settings, spark, refresh.plan_refresh(settings, spark, run_id=f"{run_id}-left"))
    rows = append_polls(settings, spark, minutes)
    started = time.monotonic()
    decision = refresh.plan_refresh(settings, spark, run_id=run_id)
    planned = round(time.monotonic() - started, 3)
    steps = _follow(settings, spark, decision)
    return {
        "mode": refresh.describe(decision)["mode"],
        "polls": 0 if decision.plan is None else len(decision.plan.polls),
        "rows": rows,
        "seconds": round(planned + sum(steps.values()), 3),
        "plan_seconds": planned,
        "steps": steps,
    }


def append_polls(settings: Settings, spark: SparkSession, minutes: int) -> int:
    """Land ``minutes`` of synthetic polls in the pilot's bronze; return the wait rows landed.

    Every ``poll_interval_seconds`` after its newest poll in bronze, for
    ``minutes``, each park polls again: its newest poll's wait-times and log
    rows, moved on in time, under a new cycle id, as files of their own
    (``_source_file``; ``_source_day`` is the new time's UTC day, as the
    collector names its day folders). Both bronze tables are read at their
    versions as this starts, so the second sees none of the first's new rows.
    The rows go straight into bronze's Delta tables, one commit each as a bronze
    run makes them, never into ``raw/``: the pilot reads the dataset's own raw
    files, on the live PC the live ones.
    """
    from pyspark.sql import functions as F

    from ridequeues.lakehouse.silver import _last_write
    from ridequeues.lakehouse.silver_state import _latest

    lakehouse = _own(settings, "writes")
    interval = settings.poll_interval_seconds
    copies = spark.range(1, max(1, minutes * 60 // interval) + 1).withColumnRenamed("id", "_copy")
    tables = {}
    for table in ("wait_times", "collection_log"):
        latest = _latest(spark, lakehouse.bronze(table))
        if latest is not None:  # a table bronze has not created has nothing to copy
            tables[table] = _read(spark, lakehouse.bronze(table), latest.version)
    if "wait_times" not in tables:
        return 0
    timed = tables["wait_times"].where(
        F.col("park_id").isNotNull()
        & F.col("cycle_id").isNotNull()
        & F.col("observed_at").isNotNull()
    )
    newest = (
        timed.groupBy("park_id")
        .agg(F.max(F.struct("observed_at", "cycle_id")).alias("_newest"))
        .select(
            "park_id",
            F.col("_newest.cycle_id").alias("cycle_id"),
            F.col("_newest.observed_at").alias("_polled_at"),
        )
    )

    def later(column: str) -> Column:
        return F.expr(f"timestampadd(SECOND, _copy * {interval}, {column})")

    cycle = F.concat_ws(
        "-", F.lit(f"{SYNTHETIC}-{minutes}m"), F.col("_copy").cast("string"), F.col("cycle_id")
    )
    landed_at = F.current_timestamp()
    rows = 0
    for table, bronze in tables.items():
        moved = ("observed_at", "source_updated_at") if table == "wait_times" else ("observed_at",)
        values = {
            **{column: later(column) for column in moved},
            "cycle_id": cycle,
            PARTITION_COLUMN: F.to_date(later("_polled_at")),
            "_source_file": F.concat(
                F.lit(f"{SOURCES[table].dataset}/{SYNTHETIC}/"), cycle, F.lit(".parquet")
            ),
            "_source_modified_at": landed_at,
            "_ingested_at": landed_at,
        }
        picked = bronze.join(newest, ["park_id", "cycle_id"]).crossJoin(copies)
        synthetic = picked.withColumns(
            {column: value for column, value in values.items() if column in bronze.columns}
        ).select(*bronze.columns)
        path = _absolute(str(lakehouse.bronze(table)))
        synthetic.write.format("delta").mode("append").partitionBy(PARTITION_COLUMN).save(path)
        if table == "wait_times":
            rows = _last_write(spark, lakehouse.bronze(table))[1]
    return rows


def _follow(settings: Settings, spark: SparkSession, decision: Decision) -> dict[str, float]:
    """Do what a refresh decided (``refresh.plan_refresh``); return each step's seconds.

    An incremental refresh's steps (``refresh.apply_plan``), or a full refresh's
    tables, or nothing.
    """
    from ridequeues.lakehouse import refresh
    from ridequeues.lakehouse.silver import run_silver

    if decision.plan is not None:
        report = refresh.apply_plan(settings, spark, decision.plan)
        return {result.step: result.seconds for result in report.steps}
    if decision.full_refresh is not None:
        return {result.table: result.seconds for result in run_silver(settings, spark).tables}
    return {}


def _own(settings: Settings, does: str) -> Lakehouse:
    """The pilot's own lakehouse; any other is refused, so the pilot never changes the dataset's."""
    if settings.lakehouse_dir != settings.data_dir / PILOT_DIR:
        raise ValueError(
            f"The pilot {does} only its own lakehouse, {PILOT_DIR}/, not "
            f"{settings.lakehouse_dir.as_posix()}"
        )
    return Lakehouse(settings)


def _read(spark: SparkSession, path: Path, version: int | None = None) -> DataFrame:
    """A Delta table, at ``version`` (time travel) or its latest."""
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(_absolute(str(path)))


def jvm_memory(spark: SparkSession) -> dict[str, Any] | None:
    """The JVM's metaspace and code cache: each one's peak use since the JVM started, and bound.

    Read through Py4J from Java's own memory pools (``MemoryPoolMXBean``). A bound
    is None when the JVM sets none. None when the pools cannot be read: a
    measurement never fails a run.
    """
    try:
        jvm = spark.sparkContext._jvm
        if jvm is None:
            return None
        peaks: dict[str, int] = {}
        bounds: dict[str, int | None] = {}
        for pool in jvm.java.lang.management.ManagementFactory.getMemoryPoolMXBeans():
            name = str(pool.getName())
            area = "code_cache" if name.startswith(CODE_HEAP) else JVM_POOLS.get(name)
            if area is None:
                continue
            peaks[area] = peaks.get(area, 0) + int(pool.getPeakUsage().getUsed())
            bound, known = int(pool.getUsage().getMax()), bounds.get(area, 0)
            bounds[area] = None if bound < 0 or known is None else known + bound
    except Exception as error:
        LOGGER.warning("Could not read the JVM's memory pools: %s", error)
        return None
    return {area: {"peak_bytes": peaks[area], "max_bytes": bounds[area]} for area in peaks}


def report(
    settings: Settings,
    record: RunRecord,
    planned: PilotPlan,
    *,
    page_file: tuple[int, int] | None = None,
) -> dict[str, Any]:
    """The pilot's report, from its run record once the work is done.

    An isolated run's record has the job's memory, the stops and the page file
    in its ``isolation`` section; a run in this process passes ``page_file``, its
    use at the start and at the end.
    """
    sources = {
        unit.table: _measured(settings, record, unit)
        for unit in planned.units
        if unit.layer == "bronze"
    }
    isolation = record.isolation
    memory: dict[str, Any]
    stops: list[dict[str, Any]] = []
    start: int | None
    end: int | None
    if isolation is None:
        memory = {
            "cap_bytes": None,
            "peak_committed_bytes": None,
            "peak_resident_bytes": record.peak_rss_bytes,
            "cap_reached": None,
        }
        start, end = (None, None) if page_file is None else page_file
    else:
        memory = _job_memory(isolation)
        stops = list(isolation["stops"])
        start, end = isolation["page_file_start_bytes"], isolation["page_file_end_bytes"]
    memory.update(_jvm_peaks(record.counts.get("jvm") or []))
    return {
        "folder": Lakehouse(settings).root.absolute().as_posix(),
        "isolated": isolation is not None,
        "cpu": None if isolation is None else isolation["cpu"],
        "sources": sources,
        "skipped": dict(planned.skipped),
        "silver": _silver(record),
        "refresh": _timed_report(record),
        "memory": memory,
        "stops": stops,
        "page_file": {
            "start_bytes": start,
            "end_bytes": end,
            "change_bytes": None if start is None or end is None else end - start,
        },
        "extrapolation": _extrapolate(settings, sources),
    }


def summary(report: Mapping[str, Any]) -> str:
    """The report in a few lines, as the pilot prints it to stderr (stdout keeps the JSON)."""
    how = f"isolated, CPU priority {report['cpu']}" if report["isolated"] else "in this process"
    lines = [f"Lakehouse pilot in {report['folder']} ({how}):"]
    for table, measured in report["sources"].items():
        when = "every day" if measured["day"] is None else measured["day"]
        lines.append(f"  bronze.{table}, {when}: {_measurement(measured)}")
    for table, why in report["skipped"].items():
        lines.append(f"  bronze.{table}: not measured, {why}")
    silver = report["silver"]
    tables = _count(len(silver["tables"]), "table")
    lines.append(f"  silver: {tables} in {silver['seconds']:,.1f} s")
    lines.extend(_timed_lines(report["refresh"]))
    lines.append(f"  Memory: {_memory_text(report['memory'])}")
    stops = ", ".join(stop["reason"] for stop in report["stops"]) or "none"
    page_file = report["page_file"]
    lines.append(
        f"  Guard stops: {stops}. Page file: {_mb(page_file['start_bytes'])} at the start, "
        f"{_mb(page_file['end_bytes'])} at the end"
    )
    lines.append(f"  {_extrapolation_text(report['extrapolation'])}")
    return "\n".join(lines)


def _measured(settings: Settings, record: RunRecord, unit: Unit) -> dict[str, Any]:
    """One source's measurement: what its query read, how long it took, and the rates.

    In an isolated run, a unit no child reported has no rows or seconds, so no
    rate: its child was ended before it could report (a tested build), or a stop
    came before any child ran it.
    """
    counted = record.counts.get("bronze", {}).get(unit.table) or {}
    reported = bool(counted.get("queries"))
    rows = int(counted["rows"]) if reported else None
    seconds = record.timings.get(f"bronze.{unit.table}") if reported else None
    files = _files(settings, unit)
    return {
        "day": None if unit.day is None else unit.day.isoformat(),
        "files": files,
        "rows": rows,
        "seconds": seconds,
        "files_per_second": _rate(files, seconds),
        "rows_per_second": _rate(rows, seconds),
    }


def _files(settings: Settings, unit: Unit) -> int | None:
    """The raw files a unit read: a busy day's as its seal counted them, a small source's listed.

    Bronze lists a day's files to seal it, so the seal's count costs nothing more
    (a live busy day holds tens of thousands). None when the day has no seal: its
    query failed, or never ran.
    """
    source = SOURCES[unit.table]
    if unit.day is None:
        return sum(
            len(day_files(settings.raw_dir, source, day))
            for day in source_days(settings.raw_dir, source)
        )
    marker = Lakehouse(settings).seal(unit.table, unit.day)
    try:
        return int(json.loads(marker.read_text(encoding="utf-8"))["files"])
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _rate(amount: int | None, seconds: float | None) -> float | None:
    if amount is None or not seconds:
        return None
    return round(amount / seconds, 3)


def _job_memory(isolation: Mapping[str, Any]) -> dict[str, Any]:
    """The peaks of an isolated run's jobs: the largest of its children's.

    Off Windows there is no job object, so no committed peak (each child's is 0).
    """
    children = isolation["children"]
    committed = max((int(child["peak_job_memory_bytes"]) for child in children), default=0)
    resident = max((int(child["peak_working_set_bytes"]) for child in children), default=0)
    return {
        "cap_bytes": bytes_from(isolation["memory_limit"]),
        "peak_committed_bytes": committed or None,
        "peak_resident_bytes": resident or None,
        "cap_reached": any(child.get("outcome") == "memory cap reached" for child in children),
    }


def _jvm_peaks(entries: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The metaspace and code cache peaks over every JVM of the run (one a child)."""
    peaks: dict[str, Any] = {"metaspace": None, "code_cache": None}
    for entry in entries:
        for area in peaks:
            measured = entry.get(area)
            if measured is None:
                continue
            peak = int(measured["peak_bytes"])
            if peaks[area] is not None:
                peak = max(peak, peaks[area]["peak_bytes"])
            # Every child's JVM starts with the same options, so the same bounds.
            peaks[area] = {"peak_bytes": peak, "max_bytes": measured["max_bytes"]}
    return peaks


def _silver(record: RunRecord) -> dict[str, Any]:
    """Each silver table's rows and seconds, and their total."""
    tables = {
        table: {"rows": entry["rows"], "seconds": record.timings.get(f"silver.{table}")}
        for table, entry in (record.counts.get("silver") or {}).items()
    }
    seconds = sum(table["seconds"] or 0.0 for table in tables.values())
    return {"tables": tables, "seconds": round(seconds, 3)}


def _timed_report(record: RunRecord) -> dict[str, Any]:
    """What each of ``TIMED`` measured, from the run record (``counts.timed``); None: not run."""
    timed = record.counts.get("timed") or {}
    return {name: timed.get(name) for name in TIMED}


def _timed_lines(timed: Mapping[str, Any]) -> list[str]:
    """The summary's lines for the timed units."""
    lines = []
    rides = timed[TIMED[0]]
    if rides is None:
        lines.append("  ride_versions in full: not measured")
    else:
        rate = rides["rows_per_second"]
        speed = "" if rate is None else f" ({rate:,.0f} wait_polls rows/s)"
        lines.append(
            f"  ride_versions in full: {_count(rides['rows'], 'row')} from "
            f"{_count(rides['input_rows'], 'wait_polls row')} in {rides['seconds']:,.1f} s{speed}"
        )
    for minutes in REFRESH_MINUTES:
        measured = timed[f"after_{minutes}_minutes"]
        label = f"  A refresh after {minutes} minutes of synthetic polls:"
        if measured is None:
            lines.append(f"{label} not measured")
            continue
        lines.append(
            f"{label} {measured['seconds']:,.1f} s for {_count(measured['polls'], 'poll')} "
            f"({measured['mode']}; its plan took {measured['plan_seconds']:,.1f} s)"
        )
    return lines


def _extrapolate(settings: Settings, sources: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """Each measured source's files in the compaction manifest, times its seconds per file."""
    manifest = manifest_files(settings, [Unit("bronze", table) for table in sources])
    estimates: dict[str, dict[str, Any]] = {}
    for table, measured in sources.items():
        files, seconds = measured["files"], measured["seconds"]
        if manifest is None or not files or seconds is None:
            continue  # no manifest to count with, or no rate: nothing read, or not reported
        per_file = seconds / files
        total = manifest.get(table, 0)
        estimates[table] = {
            "files": total,
            "seconds_per_file": per_file,
            "seconds": round(total * per_file, 3),
        }
    return {
        "files_from": None if manifest is None else "compaction manifest",
        "sources": estimates,
        "seconds": (
            round(sum(estimate["seconds"] for estimate in estimates.values()), 3)
            if estimates
            else None
        ),
    }


def _measurement(measured: Mapping[str, Any]) -> str:
    if measured["seconds"] is None:
        return "not measured: no child reported it (see the guard stops)"
    rates = [
        f"{rate:,.1f} {noun}/s"
        for rate, noun in (
            (measured["files_per_second"], "files"),
            (measured["rows_per_second"], "rows"),
        )
        if rate is not None
    ]
    text = (
        f"{_count(measured['files'], 'file')} and {_count(measured['rows'], 'row')} in "
        f"{measured['seconds']:,.1f} s"
    )
    return f"{text} ({', '.join(rates)})" if rates else text


def _memory_text(memory: Mapping[str, Any]) -> str:
    parts: list[str] = []
    committed = memory["peak_committed_bytes"]
    if committed is not None:
        text = f"peak committed {_mb(committed)}"
        if memory["cap_bytes"] is not None:
            text += f" of the {_mb(memory['cap_bytes'])} cap"
        if memory["cap_reached"]:
            text += " (the cap was reached)"
        parts.append(text)
    parts.append(f"peak resident {_mb(memory['peak_resident_bytes'])}")
    for area, name in (("metaspace", "metaspace"), ("code_cache", "code cache")):
        measured = memory[area]
        if measured is not None:
            bound = measured["max_bytes"]
            limit = "" if bound is None else f" of {_mb(bound)}"
            parts.append(f"{name} peak {_mb(measured['peak_bytes'])}{limit}")
    return "; ".join(parts)


def _extrapolation_text(extrapolation: Mapping[str, Any]) -> str:
    if extrapolation["files_from"] is None:
        return "No backfill estimate: there is no compaction manifest to count the files with"
    if extrapolation["seconds"] is None:
        return "No backfill estimate: no source has a measured rate"
    files = sum(estimate["files"] for estimate in extrapolation["sources"].values())
    return (
        f"A full bronze backfill, extrapolated: about {_duration(extrapolation['seconds'])} for "
        f"{_count(files, 'file')} (the compaction manifest's counts; it has not seen the "
        "newest files)"
    )


def _count(number: int | None, noun: str) -> str:
    if number is None:
        return f"an unknown number of {noun}s"
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def _mb(size: int | None) -> str:
    return "unknown" if size is None else f"{size / 2**20:,.0f} MB"


def _duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f} s"
    minutes = round(seconds / 60)
    if minutes < 60:
        return f"{minutes} min"
    return f"{minutes // 60} h {minutes % 60} min"
