"""Silver's incremental refresh: the new bronze rows, each run's plan, and the merges.

Part 3c keeps silver current by recomputing only what changed since the last
refresh (3c spec Section 2). The first half of a refresh finds what that is, and
writes it down before it writes any silver table:

- the *dirty polls*: the polls bronze has new ``wait_times`` or ``collection_log``
  rows for. A Delta stream reads each table's commits after the version the state
  recorded, on a checkpoint of its own that no earlier run used;
- the *time-zone parks*: the parks whose effective time zone differs between the
  ``parks`` table silver holds and the one bronze would build now. Every poll of
  such a park is dirty too, because all of its local times change;
- *the plan*: both, with the bronze versions the refresh reads and the silver
  versions it starts from, in ``_state/silver_plan.json``. A run stopped part way
  leaves its plan, and the next run takes it up instead of looking again: the
  tables the stopped run already rewrote would hide what changed.

Each test of that half builds its own small lakehouse: three parks polled on two
days, landed in bronze, then a first full refresh. Bronze's checkpoints remember
each raw file by its full path, so a copy of a lakehouse elsewhere could not take
new raw files.

The second half follows the plan (``apply_plan``) and must end with exactly the
tables a full refresh builds. Its tests (from "Part 2" below) write bronze's Delta
tables directly, as a bronze run commits them, so that the property test can make
dozens of bronze changes in minutes, and compare every incremental table with a
fresh full refresh, row for row, after each change.
"""

from __future__ import annotations

import json
import os
import random
import shutil
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from ridequeues.config import Settings
from ridequeues.ingestion.contracts import write_optional
from ridequeues.ingestion.storage import write_collection_log, write_parks, write_wait_times
from ridequeues.lakehouse import duckdb_delta, maintenance, silver_state
from ridequeues.lakehouse.bronze import PARTITION_COLUMN, BronzeReport, run_bronze
from ridequeues.lakehouse.layout import Lakehouse
from ridequeues.lakehouse.maintenance import delta_name
from ridequeues.lakehouse.refresh import (
    POLL_INPUTS,
    STEPS,
    Decision,
    Poll,
    RefreshPlan,
    StepResult,
    apply_plan,
    load_plan,
    plan_refresh,
    save_plan,
)
from ridequeues.lakehouse.silver import (
    PARTITIONS,
    TABLES,
    build_parks,
    read_bronze,
    run_silver,
    write_table,
)
from ridequeues.lakehouse.sources import SOURCES, arrow_to_spark

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DAYS = (date(2026, 9, 1), date(2026, 9, 2))
# Park 1 is in the catalogue as UTC, and in the registry, which corrects nothing yet;
# park 2's catalogue row has no time zone; park 3 polls but is in no catalogue.
# Silver localizes all three in UTC.
PARKS = (1, 2, 3)
RIDES = (1, 2)
# Run ids as lakehouse run records make them.
RUN, LATER_RUN, LAST_RUN = (f"20261023T1{hour}0000Z-0000000{hour}" for hour in (1, 2, 3))


def _at(day: date, hour: int = 12) -> datetime:
    return datetime(day.year, day.month, day.day, hour, tzinfo=UTC)


def _cycle(park: int, day: date) -> str:
    return f"c{park}-{day:%Y%m%d}"


def _land_poll(
    settings: Settings, park: int, cycle: str, at: datetime, *, waits: bool = True, log: bool = True
) -> None:
    """One poll of a park, as the collector lands it: its wait times file and its log row."""
    if waits:
        rows = [
            {
                "cycle_id": cycle,
                "park_id": park,
                "ride_id": ride,
                "ride_name": f"Ride {ride}",
                "land_id": 1,
                "land_name": "Land",
                "observed_at": at,
                "source_updated_at": at - timedelta(minutes=1),
                "wait_minutes": 5 * ride,
                "is_open": True,
                "is_demo": True,
                "payload_json": "{}",
            }
            for ride in RIDES
        ]
        write_wait_times(rows, settings, park, at, cycle)
    if log:
        row = {
            "cycle_id": cycle,
            "park_id": park,
            "observed_at": at,
            "http_status": 200,
            "ride_count": len(RIDES),
            "duration_ms": 12.5,
            "error": None,
            "is_demo": True,
        }
        write_collection_log([row], settings, park, at, cycle)


def _catalogue(settings: Settings, at: datetime, zones: dict[int, str | None]) -> None:
    """A park catalogue file: each park with its time zone."""
    rows = [
        {"park_id": park, "name": f"Park {park}", "timezone": zone, "observed_at": at}
        for park, zone in zones.items()
    ]
    write_parks(rows, settings, at, f"cat-{at:%d%H}")


def _registry(settings: Settings, at: datetime, park: int, zone: str | None) -> None:
    """A park registry file: the owner's correction of one park (here only its time zone)."""
    row = {"park_id": park, "timezone": zone, "observed_at": at, "is_demo": True}
    write_optional(settings, "park_registry", [row], at, f"reg-{at:%d%H}")


def _bronze(settings: Settings, spark: SparkSession) -> BronzeReport:
    """Land every new raw file in bronze, with the first day as "today": nothing is sealed."""
    report = run_bronze(settings, spark, today=DAYS[0])
    assert report.failures == []
    return report


def _state(lakehouse: Lakehouse) -> silver_state.SilverState:
    state = silver_state.load_state(lakehouse)
    assert state is not None
    return state


def _checkpoints_left(lakehouse: Lakehouse) -> list[Path]:
    """Every file or folder left under silver's stream checkpoints."""
    folder = lakehouse.silver_checkpoints
    return sorted(folder.rglob("*")) if folder.exists() else []


@pytest.fixture
def refreshed(spark: SparkSession, tmp_path: Path) -> Settings:
    """Three parks polled on two days, landed in bronze, and silver's first full refresh.

    Park 3's second poll has no log yet: it arrives later, in one test.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    for day in DAYS:
        for park in PARKS:
            late_log = (park, day) == (3, DAYS[1])
            _land_poll(settings, park, _cycle(park, day), _at(day), log=not late_log)
    _catalogue(settings, _at(DAYS[0], 6), {1: "UTC", 2: None})
    _registry(settings, _at(DAYS[0], 6), 1, None)
    _bronze(settings, spark)
    run_silver(settings, spark)
    return settings


def test_a_plan_keeps_its_own_finished_steps(lakehouse_settings: Settings) -> None:
    """The plan file holds the plan's progress; finished steps out of order are refused.

    Steps run in ``STEPS`` order, so the finished ones are always the first. A plan
    file that says otherwise cannot be trusted, and ``plan_refresh`` sets a plan it
    cannot read aside. Two plans are one plan whatever progress each has seen.
    """
    lakehouse = Lakehouse(lakehouse_settings)
    read = silver_state.BronzeInput("table-id", 3, datetime(2026, 10, 23, tzinfo=UTC))
    plan = RefreshPlan(
        run_id=RUN,
        planned_at=datetime(2026, 10, 23, 1, tzinfo=UTC),
        fingerprint="f",
        since={"wait_times": read},
        bronze={"wait_times": replace(read, version=4)},
        silver=dict.fromkeys(TABLES, 0),
        timezone_parks=(),
        polls=(Poll("c1", 1, DAYS[0], None),),
    )
    progress = replace(plan, done=STEPS[:2])
    save_plan(lakehouse, progress)

    assert load_plan(lakehouse) == progress
    assert progress.same_plan(plan)
    assert not progress.same_plan(replace(plan, run_id=LATER_RUN))
    data = json.loads(lakehouse.silver_plan.read_text(encoding="utf-8"))
    assert data["done"] == ["parks", "poll_log"]
    data["done"] = ["poll_log"]
    with pytest.raises(ValueError, match="first of STEPS"):
        RefreshPlan.from_json(data)


@pytest.mark.spark
def test_two_refreshes_with_no_new_raw_files_do_nothing(
    spark: SparkSession, refreshed: Settings
) -> None:
    """With no new raw file bronze commits nothing, so a refresh starts no stream and plans nothing.

    Each bronze table is still at the version the state records. A stream from
    the next version would fail, as that version does not exist yet; a stream from
    the "latest" version would read nothing now, then skip the next commit.
    """
    lakehouse = Lakehouse(refreshed)
    recorded = lakehouse.silver_state.read_bytes()
    for run in (RUN, LATER_RUN):
        assert sum(query.rows for query in _bronze(refreshed, spark).queries) == 0
        assert plan_refresh(refreshed, spark, run_id=run) == Decision()
    assert not lakehouse.silver_plan.exists()
    assert not lakehouse.silver_checkpoints.exists()  # no stream ran
    assert lakehouse.silver_state.read_bytes() == recorded


@pytest.mark.spark
def test_new_bronze_rows_give_exactly_their_polls(spark: SparkSession, refreshed: Settings) -> None:
    """A new poll is dirty, once, and so is a poll whose log arrived late; no other poll is.

    The new poll has rows in both tables, so both streams find it. Each stream
    starts at the version after the one the state records: Delta's
    ``startingVersion`` includes the version it names, so starting at the recorded
    one would read that commit again (the second day's polls), and a fresh
    checkpoint each run, because a checkpoint that has recorded progress ignores
    ``startingVersion``. A dirty poll keeps its raw day folder (``_source_day``),
    so later reads of bronze can skip the other days, and the earliest time of the
    rows that made it dirty. Once the plan is stored, the checkpoints go.
    """
    lakehouse = Lakehouse(refreshed)
    state = _state(lakehouse)
    new = _at(DAYS[1], 13) + timedelta(microseconds=5)
    _land_poll(refreshed, 2, "c2-new", new)
    _land_poll(refreshed, 3, _cycle(3, DAYS[1]), _at(DAYS[1]), waits=False)  # the late log
    _bronze(refreshed, spark)

    decision = plan_refresh(refreshed, spark, run_id=RUN)
    plan = decision.plan
    assert plan is not None
    assert (decision.full_refresh, decision.resumed) == (None, False)
    assert plan.polls == (
        Poll("c2-new", 2, DAYS[1], new),
        Poll(_cycle(3, DAYS[1]), 3, DAYS[1], _at(DAYS[1])),
    )
    assert plan.timezone_parks == ()
    assert plan.run_id == RUN
    assert plan.since == state.bronze
    assert plan.bronze == silver_state.pin(refreshed, spark).bronze
    for name in POLL_INPUTS:
        read, latest = state.bronze[name], plan.bronze[name]
        assert read is not None and latest is not None
        assert latest.version == read.version + 1  # one bronze commit each
    assert plan.silver == state.silver
    assert plan.fingerprint == state.fingerprint
    assert load_plan(lakehouse) == plan
    assert _checkpoints_left(lakehouse) == []


@pytest.mark.spark
def test_an_optimize_of_a_bronze_day_adds_nothing(spark: SparkSession, refreshed: Settings) -> None:
    """Compaction rewrites a day's rows into one file, and the stream reads none of them.

    ``OPTIMIZE`` (which ``maintain`` runs on sealed bronze days) commits its new
    file with ``dataChange=false``, which a Delta stream skips. So only the poll
    that landed is dirty, not the three polls whose rows the compaction rewrote.
    """
    lakehouse = Lakehouse(refreshed)
    state = _state(lakehouse)
    new = _at(DAYS[0], 18)
    _land_poll(refreshed, 1, "c1-new", new)
    _bronze(refreshed, spark)  # each table's first day now has two files
    for name in POLL_INPUTS:
        table = delta_name(lakehouse.bronze(name))
        compacted = spark.sql(f"OPTIMIZE {table} WHERE _source_day = '{DAYS[0]}'").first()
        assert compacted is not None
        assert (compacted["metrics"]["numFilesRemoved"], compacted["metrics"]["numFilesAdded"]) == (
            2,
            1,
        )

    plan = plan_refresh(refreshed, spark, run_id=RUN).plan
    assert plan is not None
    assert plan.polls == (Poll("c1-new", 1, DAYS[0], new),)
    for name in POLL_INPUTS:
        read, latest = state.bronze[name], plan.bronze[name]
        assert read is not None and latest is not None
        assert latest.version == read.version + 2  # the poll's commit, then the compaction


@pytest.mark.spark
def test_a_registry_time_zone_change_marks_every_poll_of_that_park(
    spark: SparkSession, refreshed: Settings
) -> None:
    """A park whose effective time zone changes has every poll dirty; an equal zone changes nothing.

    Silver localizes a park's times in its ``parks`` zone, or in UTC without one,
    so zones compare as ``coalesce(timezone, 'UTC')`` with ``IS DISTINCT FROM``:
    park 2 going from no zone to UTC changes nothing. The registry's correction of
    park 1 changes all of its local times, and park 3, new in the catalogue, had
    been localized in UTC. The old ``parks`` is silver's at the version the plan
    starts from (time travel); the new one is built from bronze in memory and not
    written. A zone change moves every poll of a park, whatever its day.
    """
    _registry(refreshed, _at(DAYS[1], 20), 1, "Europe/Paris")
    _catalogue(refreshed, _at(DAYS[1], 20), {2: "UTC", 3: "America/New_York"})
    _bronze(refreshed, spark)

    plan = plan_refresh(refreshed, spark, run_id=RUN).plan
    assert plan is not None
    assert plan.timezone_parks == (1, 3)
    assert plan.polls == tuple(
        Poll(_cycle(park, day), park, day, _at(day)) for day in DAYS for park in (1, 3)
    )


@pytest.mark.spark
def test_a_stored_plan_is_reused_after_a_stop(spark: SparkSession, refreshed: Settings) -> None:
    """A run stopped after it began writing silver is taken up by its plan, not planned again.

    The plan's first step rebuilds ``parks``. Once it has, ``parks`` agrees with
    bronze, and a new comparison would find no time-zone change: park 1's polls
    would keep their old local times. So the next run reuses the stored plan as
    it is (its run id, versions and polls) and starts no stream; bronze rows
    landed since wait for the run after it. Without the plan, the table the
    stopped run rewrote no longer holds what the state records, and only a full
    refresh is safe.
    """
    lakehouse = Lakehouse(refreshed)
    _registry(refreshed, _at(DAYS[1], 20), 1, "Europe/Paris")
    _land_poll(refreshed, 2, "c2-new", _at(DAYS[1], 21))
    _bronze(refreshed, spark)
    first = plan_refresh(refreshed, spark, run_id=RUN)
    plan = first.plan
    assert plan is not None
    assert not first.resumed
    assert plan.timezone_parks == (1,)
    assert plan.polls == (
        Poll(_cycle(1, DAYS[0]), 1, DAYS[0], _at(DAYS[0])),
        Poll(_cycle(1, DAYS[1]), 1, DAYS[1], _at(DAYS[1])),
        Poll("c2-new", 2, DAYS[1], _at(DAYS[1], 21)),
    )

    # A child stopped after the plan's first step: parks, rebuilt from the plan's bronze.
    parks = build_parks(read_bronze(spark, refreshed, versions=plan.versions))
    write_table(parks, lakehouse.silver("parks"))
    _land_poll(refreshed, 2, "c2-later", _at(DAYS[1], 22))
    _bronze(refreshed, spark)

    assert plan_refresh(refreshed, spark, run_id=LATER_RUN) == Decision(plan=plan, resumed=True)

    lakehouse.silver_plan.unlink()
    assert plan_refresh(refreshed, spark, run_id=LATER_RUN) == Decision(
        full_refresh="silver parks is at version 1, not the recorded 0"
    )


@pytest.mark.spark
def test_a_plan_ends_with_its_run_or_with_a_full_refresh(
    spark: SparkSession, refreshed: Settings
) -> None:
    """A stored plan is taken up only while the state is still the one it started from.

    A run's last step records the bronze versions its plan read in the state, then
    removes the plan. A run stopped between the two leaves a finished plan, which
    the next run sets aside. A full refresh rebuilds every table from all of
    bronze, which makes the versions a stored plan starts from stale, so it
    removes the plan before it writes a table.
    """
    lakehouse = Lakehouse(refreshed)
    _land_poll(refreshed, 2, "c2-new", _at(DAYS[1], 21))
    _bronze(refreshed, spark)
    plan = plan_refresh(refreshed, spark, run_id=RUN).plan
    assert plan is not None
    # The state as the run's last step records it (that step comes in a later task).
    silver_state.save_state(lakehouse, replace(_state(lakehouse), bronze=plan.bronze))
    assert plan_refresh(refreshed, spark, run_id=LATER_RUN) == Decision()
    assert not lakehouse.silver_plan.exists()

    _land_poll(refreshed, 2, "c2-later", _at(DAYS[1], 22))
    _bronze(refreshed, spark)
    assert plan_refresh(refreshed, spark, run_id=LATER_RUN).plan is not None
    assert lakehouse.silver_plan.exists()
    run_silver(refreshed, spark)
    assert not lakehouse.silver_plan.exists()
    assert plan_refresh(refreshed, spark, run_id=LAST_RUN) == Decision()


@pytest.mark.spark
def test_a_bronze_reset_forces_a_full_refresh(
    spark: SparkSession, refreshed: Settings, tmp_path: Path
) -> None:
    """A bronze table created anew is another table: its versions mean nothing to the state.

    Written again in place, with a new Delta table id, it stops a stored plan from
    being resumed, and the state from being trusted. ``lakehouse reset`` removes
    the plan with the state and the stream checkpoints, and bronze lands the raw
    files again.
    """
    lakehouse = Lakehouse(refreshed)
    _land_poll(refreshed, 2, "c2-new", _at(DAYS[1], 21))
    _bronze(refreshed, spark)
    assert plan_refresh(refreshed, spark, run_id=RUN).plan is not None

    logs = lakehouse.bronze("collection_log")
    aside = tmp_path / "logs-aside"
    shutil.move(logs, aside)
    copy = spark.read.format("delta").load(aside.as_posix())
    copy.write.format("delta").partitionBy("_source_day").save(logs.as_posix())
    assert plan_refresh(refreshed, spark, run_id=LATER_RUN) == Decision(
        full_refresh="bronze collection_log is not the table silver read (its Delta table id changed)"
    )

    report = maintenance.reset(lakehouse, "bronze", ["collection_log"])
    assert report.errors == []
    assert not lakehouse.silver_plan.exists()
    assert not lakehouse.silver_state.exists()
    _bronze(refreshed, spark)
    decision = plan_refresh(refreshed, spark, run_id=LATER_RUN)
    assert decision.plan is None
    assert decision.full_refresh is not None
    assert decision.full_refresh.startswith("no silver state")


# --- Part 2: the merges, and the proof that they equal a full refresh -----------------------
#
# apply_plan follows a stored plan a step at a time (refresh.STEPS) and must end with
# exactly the tables a full refresh would build: the 3c spec's acceptance gate. These
# tests land bronze rows by writing bronze's Delta tables directly, with the columns
# bronze's queries add (bronze._with_metadata), one commit per table as a bronze run
# makes them: silver reads only bronze's tables, never the raw files.

# Bronze's own columns after the raw contract's, with their types (as Spark's JSON names them).
BRONZE_COLUMNS = (
    ("_source_file", "string"),
    ("_source_row", "long"),
    ("_source_modified_at", "timestamp"),
    ("_ingested_at", "timestamp"),
    (PARTITION_COLUMN, "date"),
)
# What a bronze change lands: per bronze table, each raw file's day folder and rows.
Files = dict[str, list[tuple[date, list[dict[str, Any]]]]]
# Polls run every 5 minutes from before midnight UTC, so they fall on two UTC days.
START = datetime(2026, 9, 1, 23, 35, tzinfo=UTC)
T0 = datetime(2026, 9, 1, 23, 50, tzinfo=UTC)
EVERY = timedelta(minutes=5)
EDITED = START - timedelta(hours=1)  # when the catalogue and registry first list the parks
ZONES = ("UTC", "Europe/Paris", "America/New_York", "Asia/Kolkata", None)
# Seeds the property test once failed on, kept so that each stays fixed, and how many
# seeds it tries besides them, from 0 (RQ_REFRESH_SEEDS). A change costs 25 to 50
# seconds on this PC (nearly all of it Delta's fixed cost per commit on Windows, more
# when the PC is busy), so the suite runs two seeds of four to seven changes, about 11
# changes and 5 to 9 minutes; RQ_REFRESH_SEEDS=10 runs ten.
FAILED_SEEDS: tuple[int, ...] = ()
NEW_SEEDS = int(os.environ.get("RQ_REFRESH_SEEDS", "2"))
# The bronze changes a seed makes, at least and at most.
CHANGES = (4, 7)
# How a change that landed as two bronze runs, with OPTIMIZE and VACUUM between, is listed.
MAINTAINED = "two bronze runs, OPTIMIZE and VACUUM between"


class Bronze:
    """Lands rows in bronze's Delta tables, one commit per table, as a bronze run does.

    Each file gets a name under its day folder, which bronze keeps as
    ``_source_file``, and each row its position in the file as ``_source_row``:
    silver's last tie-breakers. With ``names``, a name starts with a random number,
    so a later file can sort before an earlier one.
    """

    def __init__(
        self, spark: SparkSession, settings: Settings, names: random.Random | None = None
    ) -> None:
        self.spark = spark
        self.lakehouse = Lakehouse(settings)
        self.names = names
        self.files = 0

    def land(self, files: Files) -> None:
        landed_at = datetime.now(UTC)
        for table, contents in files.items():
            source = SOURCES[table]
            schema = arrow_to_spark(source.schema)
            for column, kind in BRONZE_COLUMNS:
                schema = schema.add(column, kind)
            rows = []
            for day, file_rows in contents:
                self.files += 1
                first = self.files if self.names is None else self.names.randrange(10**6)
                name = f"{source.dataset}/dt={day:%Y-%m-%d}/{first:06d}_{self.files:04d}.parquet"
                for position, row in enumerate(file_rows):
                    values = {
                        **row,
                        "_source_file": name,
                        "_source_row": position,
                        "_source_modified_at": landed_at,
                        "_ingested_at": landed_at,
                        PARTITION_COLUMN: day,
                    }
                    rows.append(tuple(values.get(column) for column in schema.names))
            if not rows:  # bronze lands no empty file
                continue
            frame = self.spark.createDataFrame(rows, schema)
            path = self.lakehouse.bronze(table).as_posix()
            frame.write.format("delta").mode("append").partitionBy(PARTITION_COLUMN).save(path)

    def maintain(self) -> None:
        """What ``lakehouse maintain`` does to bronze between two bronze runs: compact, vacuum.

        ``OPTIMIZE`` rewrites each day's files as one (``dataChange=false``), and
        ``VACUUM`` logs a start and an end commit and, within its 7-day retention,
        deletes nothing: commits a refresh's streams must read past.
        """
        for table in POLL_INPUTS:
            name = delta_name(self.lakehouse.bronze(table))
            self.spark.sql(f"OPTIMIZE {name}").collect()
            self.spark.sql(f"VACUUM {name}").collect()


def combine(*parts: Files) -> Files:
    """Several sets of files as one bronze change."""
    combined: Files = {}
    for part in parts:
        for table, contents in part.items():
            combined.setdefault(table, []).extend(contents)
    return combined


def wait_row(
    cycle: str | None,
    park: int,
    ride: int,
    at: datetime,
    *,
    name: str | None = "Ride",
    source: datetime | None = None,
    land_id: int | None = 1,
    land_name: str | None = "Land",
    wait: int | None = 10,
    is_open: bool | None = True,
) -> dict[str, Any]:
    """One ride's row in a poll's wait times file."""
    return {
        "cycle_id": cycle,
        "park_id": park,
        "ride_id": ride,
        "ride_name": name,
        "land_id": land_id,
        "land_name": land_name,
        "observed_at": at,
        "source_updated_at": source,
        "wait_minutes": wait,
        "is_open": is_open,
        "is_demo": False,
        "payload_json": "{}",
    }


def log_row(
    cycle: str | None, park: int, at: datetime | None, rides: int, *, error: str | None = None
) -> dict[str, Any]:
    """A poll's log row: it succeeded with ``rides`` listings, or failed with ``error``."""
    return {
        "cycle_id": cycle,
        "park_id": park,
        "observed_at": at,
        "http_status": 200 if error is None else 500,
        "ride_count": rides,
        "duration_ms": 12.5,
        "error": error,
        "is_demo": False,
    }


def poll_files(cycle: str, park: int, at: datetime, names: Mapping[int, str | None]) -> Files:
    """A complete poll: one row per ride, each ride's reading published 30 seconds before."""
    rows = [
        wait_row(cycle, park, ride, at, name=name, source=at - timedelta(seconds=30))
        for ride, name in names.items()
    ]
    return {
        "wait_times": [(at.date(), rows)],
        "collection_log": [(at.date(), [log_row(cycle, park, at, len(rows))])],
    }


def catalogue_files(at: datetime, zones: Mapping[int, str | None]) -> Files:
    """A park catalogue file: each park with its time zone."""
    rows = [
        {"park_id": park, "name": f"Park {park}", "timezone": zone, "observed_at": at}
        for park, zone in zones.items()
    ]
    return {"parks": [(at.date(), rows)]}


def registry_files(at: datetime, zones: Mapping[int, str | None]) -> Files:
    """A park registry file: the owner's time-zone correction of each park (None: none)."""
    rows = [
        {"park_id": park, "timezone": zone, "observed_at": at, "is_demo": False}
        for park, zone in zones.items()
    ]
    return {"park_registry": [(at.date(), rows)]}


def compare(silver: Path, full: Path) -> dict[str, Any]:
    """How the six tables under ``silver`` differ from those under ``full``; empty: not at all.

    DuckDB reads both with its delta extension, and ``EXCEPT ALL`` both ways is a
    difference of multisets: a row held twice on one side and once on the other is
    left over once. For each table that differs: how many rows each side holds that
    the other does not, and up to five of them.
    """
    found: dict[str, Any] = {}
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        duckdb_delta.load(db)
        for table in TABLES:
            ours, theirs = (silver / table).as_posix(), (full / table).as_posix()
            described = db.execute("DESCRIBE SELECT * FROM delta_scan(?)", [theirs]).fetchall()
            columns = ", ".join(f'"{row[0]}"' for row in described)
            rows = f"SELECT {columns} FROM delta_scan(?)"
            query = f"{rows} EXCEPT ALL {rows}"
            only_ours = db.execute(query, [ours, theirs]).fetchall()
            only_theirs = db.execute(query, [theirs, ours]).fetchall()
            if only_ours or only_theirs:
                found[table] = {
                    "rows": (len(only_ours), len(only_theirs)),
                    "only_incremental": only_ours[:5],
                    "only_full": only_theirs[:5],
                }
    return found


def differences(spark: SparkSession, settings: Settings, scratch: Path) -> dict[str, Any]:
    """How the lakehouse's silver differs from a full refresh of its bronze, built in ``scratch``."""
    run_silver(settings, spark, root=scratch)
    return compare(Lakehouse(settings).root / "silver", scratch)


def refresh(settings: Settings, spark: SparkSession, run_id: str) -> list[StepResult]:
    """One incremental refresh after a bronze change: its plan, then every step of it."""
    decision = plan_refresh(settings, spark, run_id=run_id)
    assert decision.full_refresh is None, decision.full_refresh
    assert decision.plan is not None
    report = apply_plan(settings, spark, decision.plan)
    assert report.released
    assert not Lakehouse(settings).silver_plan.exists()
    return report.steps


@dataclass
class Listing:
    """How a park lists one ride in its polls now."""

    name: str | None
    land_id: int | None
    land_name: str | None


@dataclass
class Polled:
    """A poll the world has landed: the rows of its wait times files, and its log."""

    cycle: str | None
    park: int
    at: datetime
    rows: list[dict[str, Any]]
    listed: int  # the listings its payload had, which its log counts
    log: dict[str, Any] | None = None  # its latest log row, once one has landed


class World:
    """A small random history of polls, and the kinds of bronze change the 3c spec lists.

    Two or three parks list three of five ride ids each, so some ride ids are
    shared, and are polled every 5 minutes across midnight UTC. A ride's reading
    is often received again by the next poll (the same source time, or none), and
    parks polled at one time can receive one reading of a shared ride id. Each
    change lands at least one file; a change of a ride's name or land lands a new
    poll that shows it. Besides the 3c spec's list, three rarer inputs silver
    must handle exactly too: a log row without a time, a poll that lists no ride
    (complete, so every ride's version ends there), and a poll without a cycle id
    (every such poll of a park is one group of rows, as in dbt). And two from the
    3c-A review's probes: a park polled from the start that the catalogue lists
    only later (half the worlds start with one), which moves its zone away from
    UTC, and a poll landing late from days before the park's first, that received
    each ride's current reading (stuck since), which moves those readings' first
    receipt days back, across day partitions.
    """

    KINDS = (
        "new_poll",
        "late_poll",
        "equal_time_poll",
        "unlogged_poll",
        "late_log",
        "flip",
        "missing_ride",
        "late_ride",
        "replay",
        "double_listing",
        "extra_ride",
        "zone",
        "catalogue",
        "rename",
        "disappear",
        "reappear",
        "null_name",
        "land_flip",
        "untimed_log",
        "empty_poll",
        "no_cycle",
        "new_park",
        "stuck_late_poll",
    )

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.parks = (1, 2, 3)[: self.rng.choice((2, 3))]
        self.listings = {
            park: {ride: self._listing(ride) for ride in sorted(self.rng.sample(range(1, 6), 3))}
            for park in self.parks
        }
        self.polls: list[Polled] = []
        self.withheld: list[tuple[Polled, dict[str, Any]]] = []  # rows a poll's file lacked
        self.sources: dict[tuple[int, int], datetime | None] = {}  # each ride's last reading
        self.cycles = 0
        self.edits = 0  # catalogue and registry files so far
        self.uncatalogued: list[int] = []  # parks polled that no catalogue file has listed

    def start(self) -> Files:
        """The first history: the catalogue, the registry, and four to six polls per park.

        In half the worlds the catalogue leaves the last park out: silver localizes it
        in UTC until a catalogue file lists it (``new_park``).
        """
        zones = {park: self.rng.choice(ZONES) for park in self.parks}
        if self.rng.random() < 0.5:
            self.uncatalogued.append(self.parks[-1])
            del zones[self.parks[-1]]
        # The registry exists from the start: bronze creating it later is a new table,
        # which forces a full refresh.
        files = combine(
            catalogue_files(self._edit_time(), zones),
            registry_files(self._edit_time(), {self.parks[0]: None}),
        )
        for park in self.parks:
            for index in range(self.rng.randint(4, 6)):
                files = combine(files, self._poll(park, START + index * EVERY))
        return files

    def change(self, kind: str) -> Files:
        """The files one change of ``kind`` lands."""
        changes: dict[str, Callable[[], Files]] = {
            "new_poll": self._new_poll,
            "late_poll": self._late_poll,
            "equal_time_poll": self._equal_time_poll,
            "unlogged_poll": self._unlogged_poll,
            "late_log": self._late_log,
            "flip": self._flip,
            "missing_ride": self._missing_ride,
            "late_ride": self._late_ride,
            "replay": self._replay,
            "double_listing": self._double_listing,
            "extra_ride": self._extra_ride,
            "zone": self._zone_change,
            "catalogue": self._catalogue_change,
            "rename": self._rename,
            "disappear": self._disappear,
            "reappear": self._reappear,
            "null_name": self._null_name,
            "land_flip": self._land_flip,
            "untimed_log": self._untimed_log,
            "empty_poll": self._empty_poll,
            "no_cycle": self._no_cycle,
            "new_park": self._new_park,
            "stuck_late_poll": self._stuck_late_poll,
        }
        assert tuple(changes) == self.KINDS
        return changes[kind]()

    def _poll(
        self,
        park: int,
        at: datetime,
        *,
        log: bool = True,
        held: int = 0,
        timed: bool = True,
        rides: bool = True,
        cycle: bool = True,
        stuck: bool = False,
    ) -> Files:
        """A poll listing the park's rides as they are now; ``held`` rows land later.

        Its log row has no time unless ``timed``; it lists no ride unless ``rides``;
        it has no cycle id unless ``cycle``. With ``stuck``, each ride shows its last
        reading again, whatever the poll's time.
        """
        self.cycles += 1
        # Polls at one time are numbered by cycle id: a random letter orders them.
        named = f"{self.rng.choice('abcdef')}{self.cycles:03d}" if cycle else None
        listings = sorted(self.listings[park].items()) if rides else []
        rows = [
            wait_row(
                named,
                park,
                ride,
                at,
                name=listing.name,
                land_id=listing.land_id,
                land_name=listing.land_name,
                source=self.sources.get((park, ride)) if stuck else self._source(park, ride, at),
                wait=self.rng.choice((5, 10, 15, 20, None)),
                is_open=self.rng.choice((True, True, True, False, None)),
            )
            for ride, listing in listings
        ]
        held = max(0, min(held, len(rows) - 1))
        poll = Polled(named, park, at, rows[: len(rows) - held], listed=len(rows))
        self.withheld += [(poll, row) for row in rows[len(rows) - held :]]
        self.polls.append(poll)
        files: Files = {"wait_times": [(at.date(), list(poll.rows))]} if poll.rows else {}
        return combine(files, self._log(poll, at if timed else None)) if log else files

    def _log(self, poll: Polled, at: datetime | None, *, error: str | None = None) -> Files:
        poll.log = log_row(poll.cycle, poll.park, at, poll.listed, error=error)
        return {"collection_log": [(poll.at.date(), [poll.log])]}

    def _with_rows(self) -> Polled:
        """A poll that has landed at least one wait times row."""
        return self.rng.choice([poll for poll in self.polls if poll.rows])

    def _source(self, park: int, ride: int, at: datetime) -> datetime | None:
        """A ride's source time: its last reading again, none, or a minute or two ago."""
        draw = self.rng.random()
        if draw < 0.4 and (park, ride) in self.sources:
            source = self.sources[(park, ride)]
        elif draw < 0.5:
            source = None
        else:
            source = at - timedelta(minutes=self.rng.choice((1, 2)))
        self.sources[(park, ride)] = source
        return source

    def _new_poll(self) -> Files:
        park = self._park()
        return self._poll(park, self._next(park))

    def _late_poll(self) -> Files:
        """A poll before the park's latest: the numbers of the polls after it move."""
        park = self._park()
        later = self.rng.choice(self._times(park))
        return self._poll(park, later - timedelta(minutes=self.rng.choice((1, 2, 3))))

    def _equal_time_poll(self) -> Files:
        """A second poll at one of the park's poll times: the two are numbered by cycle id."""
        park = self._park()
        return self._poll(park, self.rng.choice(self._times(park)))

    def _unlogged_poll(self) -> Files:
        """A new poll whose wait times land without its log (late_log lands it)."""
        park = self._park()
        return self._poll(park, self._next(park), log=False)

    def _late_log(self) -> Files:
        """The log of a poll whose wait times landed without it."""
        waiting = [poll for poll in self.polls if poll.log is None]
        if not waiting:
            return self._unlogged_poll()
        poll = self.rng.choice(waiting)
        return self._log(poll, poll.at)

    def _flip(self) -> Files:
        """A later log row: a complete poll fails, or a failed one is complete again.

        Seven minutes later moves a poll logged just before midnight to the next day.
        """
        logged = [poll for poll in self.polls if poll.log is not None]
        poll = self.rng.choice(logged)
        assert poll.log is not None
        logged_at = poll.log["observed_at"] or poll.at  # an untimed log row loses to any other
        later = logged_at + timedelta(minutes=self.rng.choice((1, 7)))
        return self._log(poll, later, error="timeout" if poll.log["error"] is None else None)

    def _missing_ride(self) -> Files:
        """A new poll whose file lacks one ride its log counts: incomplete, until late_ride."""
        park = self._park()
        return self._poll(park, self._next(park), held=1)

    def _late_ride(self) -> Files:
        """A row a poll's file lacked lands on its own, which completes the poll."""
        if not self.withheld:
            return self._missing_ride()
        poll, row = self.withheld.pop(self.rng.randrange(len(self.withheld)))
        poll.rows.append(row)
        return {"wait_times": [(poll.at.date(), [row])]}

    def _replay(self) -> Files:
        """A poll's wait times file lands again, and sometimes its log: the same rows."""
        poll = self._with_rows()
        files: Files = {"wait_times": [(poll.at.date(), list(poll.rows))]}
        if poll.log is not None and self.rng.random() < 0.5:
            files["collection_log"] = [(poll.at.date(), [poll.log])]
        return files

    def _double_listing(self) -> Files:
        """A poll lists one of its rides again, in another land: one time and name, a tie."""
        poll = self._with_rows()
        row = {**self.rng.choice(poll.rows), "land_id": 9, "land_name": "Elsewhere"}
        poll.rows.append(row)
        return {"wait_times": [(poll.at.date(), [row])]}

    def _extra_ride(self) -> Files:
        """A poll gets a row for a ride it did not list, which its log does not count."""
        poll = self._with_rows()
        listed = {row["ride_id"] for row in poll.rows}
        ride = self.rng.choice([ride for ride in range(1, 20) if ride not in listed])
        row = wait_row(
            poll.cycle, poll.park, ride, poll.at, name=f"Ride {ride}", source=poll.at - EVERY
        )
        poll.rows.append(row)
        return {"wait_times": [(poll.at.date(), [row])]}

    def _untimed_log(self) -> Files:
        """A new poll whose log row has no time: it sorts after every timed poll of its park."""
        park = self._park()
        return self._poll(park, self._next(park), timed=False)

    def _empty_poll(self) -> Files:
        """A new poll listing no ride, logged as complete: every ride of the park missed it."""
        park = self._park()
        return self._poll(park, self._next(park), rides=False)

    def _no_cycle(self) -> Files:
        """A new poll without a cycle id: one group with any other such poll of its park."""
        park = self._park()
        return self._poll(park, self._next(park), cycle=False)

    def _zone_change(self) -> Files:
        """The owner corrects a park's time zone in the registry (None: no correction)."""
        return registry_files(self._edit_time(), {self._park(): self.rng.choice(ZONES)})

    def _catalogue_change(self) -> Files:
        """The catalogue lists a park with another time zone, or the same one."""
        park = self._park()
        if park in self.uncatalogued:
            self.uncatalogued.remove(park)
        return catalogue_files(self._edit_time(), {park: self.rng.choice(ZONES)})

    def _new_park(self) -> Files:
        """The catalogue lists a park for the first time, one polled since the start."""
        if not self.uncatalogued:
            return self._catalogue_change()
        park = self.uncatalogued.pop()
        return catalogue_files(self._edit_time(), {park: self.rng.choice(ZONES)})

    def _stuck_late_poll(self) -> Files:
        """A poll from one to three days before the park's first, landing late.

        Its rides show their current readings (stuck all that time), so each of
        those readings is first received days earlier: its first receipt, and its
        ``wait_readings`` day partition, move.
        """
        park = self._park()
        at = min(self._times(park)) - timedelta(days=self.rng.choice((1, 2, 3)))
        return self._poll(park, at, stuck=True)

    def _rename(self) -> Files:
        park, listing = self._listed()
        listing.name = f"Renamed {self.cycles}"
        return self._poll(park, self._next(park))

    def _disappear(self) -> Files:
        """A ride the park stops listing: its version ends, and a retired row follows."""
        park = self._park()
        if len(self.listings[park]) > 1:
            del self.listings[park][self.rng.choice(sorted(self.listings[park]))]
        return self._poll(park, self._next(park))

    def _reappear(self) -> Files:
        park = self._park()
        absent = [ride for ride in range(1, 6) if ride not in self.listings[park]]
        if absent:
            ride = self.rng.choice(absent)
            self.listings[park][ride] = self._listing(ride)
        return self._poll(park, self._next(park))

    def _null_name(self) -> Files:
        """A ride listed without a name, which starts no version (or named again)."""
        park, listing = self._listed()
        listing.name = None if listing.name is not None else "Named again"
        return self._poll(park, self._next(park))

    def _land_flip(self) -> Files:
        """A ride's land name between NULL and '', or its land id between NULL and -1."""
        park, listing = self._listed()
        if self.rng.random() < 0.5:
            listing.land_name = "" if listing.land_name is None else None
        else:
            listing.land_id = -1 if listing.land_id is None else None
        return self._poll(park, self._next(park))

    def _listing(self, ride: int) -> Listing:
        return Listing(f"Ride {ride}", ride % 3, f"Land {ride % 3}")

    def _park(self) -> int:
        return self.rng.choice(self.parks)

    def _listed(self) -> tuple[int, Listing]:
        park = self._park()
        return park, self.listings[park][self.rng.choice(sorted(self.listings[park]))]

    def _times(self, park: int) -> list[datetime]:
        return sorted(poll.at for poll in self.polls if poll.park == park)

    def _next(self, park: int) -> datetime:
        return max(self._times(park)) + EVERY

    def _edit_time(self) -> datetime:
        self.edits += 1
        return EDITED + timedelta(minutes=self.edits)


@pytest.mark.spark
@pytest.mark.integration
@pytest.mark.parametrize("seed", [*FAILED_SEEDS, *range(NEW_SEEDS)])
def test_every_incremental_refresh_equals_a_full_refresh(
    spark: SparkSession, tmp_path: Path, seed: int
) -> None:
    """The acceptance gate: after every bronze change, all six tables equal a full refresh.

    A seeded world lands its first polls and silver's first full refresh, then four
    to seven bronze changes (``CHANGES``), each of one to three kinds from the 3c
    spec's list, as a bronze run lands several kinds of file at once. A change of several kinds
    sometimes lands as two bronze runs instead, with ``maintain``'s ``OPTIMIZE``
    and ``VACUUM`` of bronze between them (``MAINTAINED`` in the list of
    changes), as the 3c-A review's probe did. After each change, an incremental
    refresh (a plan, then every step) must leave exactly the rows a full refresh
    of the same bronze builds: ``EXCEPT ALL`` both ways is empty in every table. A
    seed that ever fails goes to ``FAILED_SEEDS``.
    """
    world = World(seed)
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    bronze = Bronze(spark, settings, names=world.rng)
    bronze.land(world.start())
    run_silver(settings, spark)
    changes: list[list[str]] = []
    for number in range(world.rng.randint(*CHANGES)):
        kinds = world.rng.sample(World.KINDS, world.rng.randint(1, 3))
        changes.append(kinds)
        files = [world.change(kind) for kind in kinds]
        if len(files) > 1 and world.rng.random() < 0.5:
            bronze.land(files[0])
            bronze.maintain()
            bronze.land(combine(*files[1:]))
            kinds.append(MAINTAINED)
        else:
            bronze.land(combine(*files))
        refresh(settings, spark, f"run{number:02d}")
        assert differences(spark, settings, tmp_path / "full") == {}, (seed, changes)


def _stop_scenario(spark: SparkSession, settings: Settings) -> None:
    """Two parks polled across midnight and refreshed; then a time-zone and a version change.

    Park 1 is in UTC and park 2 in Paris, and both list ride 2, so a reading of it
    reaches both parks. After the full refresh the registry moves park 1 to New
    York, which changes the local times of all its polls, and a late poll of park 2
    misses ride 3, which splits that ride's version in two with a retired row
    between: readings the change never touches get another ride_key.
    """
    bronze = Bronze(spark, settings)
    times = [T0 + index * EVERY for index in range(4)]
    bronze.land(
        combine(
            catalogue_files(EDITED, {1: "UTC", 2: "Europe/Paris"}),
            registry_files(EDITED, {1: None}),
            *(poll_files(f"p{n}", 1, at, {1: "One", 2: "Two"}) for n, at in enumerate(times)),
            *(poll_files(f"q{n}", 2, at, {2: "Two", 3: "Three"}) for n, at in enumerate(times)),
        )
    )
    run_silver(settings, spark)
    late = T0 + timedelta(minutes=7)  # between park 2's second and third polls
    bronze.land(
        combine(
            registry_files(times[-1], {1: "America/New_York"}),
            poll_files("q-late", 2, late, {2: "Two"}),
        )
    )


@pytest.mark.spark
@pytest.mark.integration
def test_a_refresh_stopped_after_any_step_is_finished_by_the_next_run(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A guard can stop a refresh after any step; the next run takes up its plan and finishes.

    Each step reads its "old" side by time travel to the versions the plan
    recorded, so a stop after ``parks``, say, cannot hide the time-zone change, nor
    a stop after ``ride_versions`` the restated versions. The run is stopped after
    each step in turn (on a copy of one lakehouse, with the same changes pending):
    it records nothing but the plan's progress, the steps it finished, and the next
    run resumes it after them (every other stop) or, with that progress lost,
    redoes them all, since each step is idempotent. Every time, silver ends as a
    full refresh builds it, the state records the plan's bronze and the release
    the new versions.
    """
    from pyspark.sql import functions as F

    base = Settings(_env_file=None, data_dir=tmp_path / "base")
    _stop_scenario(spark, base)
    before = _state(Lakehouse(base))
    release = Lakehouse(base).silver_release.read_bytes()
    full = tmp_path / "full"
    run_silver(base, spark, root=full)
    restated = spark.read.format("delta").load((full / "ride_versions").as_posix())
    assert restated.where((F.col("park_id") == 2) & (F.col("ride_id") == 3)).count() == 3

    for index, step in enumerate(STEPS[:-1]):
        settings = Settings(_env_file=None, data_dir=tmp_path / f"stop-{index}")
        shutil.copytree(base.data_dir, settings.data_dir)
        lakehouse = Lakehouse(settings)
        plan = plan_refresh(settings, spark, run_id=RUN).plan
        assert plan is not None
        assert plan.timezone_parks == (1,)

        stopped = apply_plan(
            settings, spark, plan, between_units=lambda result, step=step: result.step == step
        )
        assert [result.step for result in stopped.steps] == list(STEPS[: index + 1])
        assert not stopped.released
        assert _state(lakehouse) == before
        assert lakehouse.silver_release.read_bytes() == release
        progress = replace(plan, done=STEPS[: index + 1])
        assert load_plan(lakehouse) == progress

        resumed = plan_refresh(settings, spark, run_id=LATER_RUN)
        assert resumed == Decision(plan=progress, resumed=True)
        if index % 2:  # the progress lost: as stored before its first step
            save_plan(lakehouse, plan)
        done = () if index % 2 else progress.done
        finished = apply_plan(settings, spark, plan)
        assert finished.released
        assert [result.step for result in finished.steps] == [s for s in STEPS if s not in done]
        assert compare(lakehouse.root / "silver", full) == {}, step
        state = _state(lakehouse)
        assert (state.bronze, state.full_refresh_at) == (plan.bronze, before.full_refresh_at)
        assert silver_state.read_release(lakehouse) == state.silver
        assert not lakehouse.silver_plan.exists()


def _readings(spark: SparkSession, settings: Settings, ride: int, source: datetime) -> int:
    """The rows silver's wait_readings holds for one reading: one per ride version holding it."""
    from pyspark.sql import functions as F

    rows = spark.read.format("delta").load(Lakehouse(settings).silver("wait_readings").as_posix())
    key = (F.col("ride_id") == ride) & (F.col("source_identity_at") == F.lit(source))
    return rows.where(key & ~F.col("source_timestamp_missing")).count()


@pytest.mark.spark
@pytest.mark.integration
def test_a_reading_held_by_one_version_then_two_then_one(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A reading in no dirty poll changes rows when the versions around it change.

    Ride 7 is named A in three polls, then NULL. A NULL name starts no version (SQL's
    ``<>`` is NULL), so the NULL poll is a group of its own in A's version, and the
    reading at 00:05 (minute 15) lies in it alone: one row. A poll named A at minute
    20 makes A's group current again, so the reading lies in both groups: two rows.
    A late poll at minute 12 named B starts a new version before it: one row again.
    The reading's own poll is never dirty; the version difference (B) finds it.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    bronze = Bronze(spark, settings)
    first = [("a0", 0, "A"), ("a1", 5, "A"), ("a2", 10, "A"), ("a3", 15, None)]
    bronze.land(
        combine(
            catalogue_files(EDITED, {1: "UTC"}),
            registry_files(EDITED, {1: None}),
            *(
                poll_files(cycle, 1, T0 + timedelta(minutes=minute), {7: name})
                for cycle, minute, name in first
            ),
        )
    )
    run_silver(settings, spark)
    reading = T0 + timedelta(minutes=15, seconds=-30)
    rows = [_readings(spark, settings, 7, reading)]
    for number, (cycle, minute, name) in enumerate([("a4", 20, "A"), ("late", 12, "B")]):
        bronze.land(poll_files(cycle, 1, T0 + timedelta(minutes=minute), {7: name}))
        plan = plan_refresh(settings, spark, run_id=f"run{number}").plan
        assert plan is not None
        assert [poll.cycle_id for poll in plan.polls] == [cycle]
        apply_plan(settings, spark, plan)
        assert differences(spark, settings, tmp_path / "full") == {}
        rows.append(_readings(spark, settings, 7, reading))
    assert rows == [1, 2, 1]


@pytest.mark.spark
@pytest.mark.integration
def test_a_reading_whose_only_poll_fails_disappears(spark: SparkSession, tmp_path: Path) -> None:
    """A later log row that fails a poll removes the readings only that poll received."""
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    bronze = Bronze(spark, settings)
    first, second = T0, T0 + EVERY
    bronze.land(
        combine(
            catalogue_files(EDITED, {2: "Asia/Kolkata"}),
            registry_files(EDITED, {2: None}),
            poll_files("b0", 2, first, {9: "Nine"}),
            poll_files("b1", 2, second, {9: "Nine"}),
        )
    )
    run_silver(settings, spark)
    reading = second - timedelta(seconds=30)
    assert _readings(spark, settings, 9, reading) == 1

    failed = log_row("b1", 2, second + timedelta(seconds=1), 1, error="timeout")
    bronze.land({"collection_log": [(second.date(), [failed])]})
    steps = {result.step: result for result in refresh(settings, spark, RUN)}

    assert _readings(spark, settings, 9, reading) == 0
    assert (steps["wait_readings"].rows_deleted, steps["wait_readings"].rows_written) == (1, 0)
    assert differences(spark, settings, tmp_path / "full") == {}


def _files_by_day(spark: SparkSession, path: Path, column: str) -> dict[str, set[str]]:
    """A partitioned table's data files, by the day folder each is in."""
    by_day: dict[str, set[str]] = {}
    for file in spark.read.format("delta").load(path.as_posix()).inputFiles():
        folder = next(part for part in file.split("/") if part.startswith(f"{column}="))
        by_day.setdefault(folder.split("=", 1)[1], set()).add(file)
    return by_day


@pytest.mark.spark
@pytest.mark.integration
def test_a_refresh_rewrites_only_the_days_it_touches(spark: SparkSession, tmp_path: Path) -> None:
    """A merge names the days it may change, so the other days keep their files.

    Park 3 is polled on three days. A new poll on the last day is dirty, and so are
    its readings, all new. Each merge names the days its rows are in (partition
    predicates), so it reads and rewrites only that day's folder; compaction then
    rewrites that folder's files as one. The run's steps say what each changed.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    bronze = Bronze(spark, settings)
    days = [datetime(2026, 9, day, 12, tzinfo=UTC) for day in (1, 2, 3)]
    polls = [
        poll_files(f"d{n}{m}", 3, day + m * EVERY, {1: "One", 2: "Two"})
        for n, day in enumerate(days)
        for m in range(2)
    ]
    bronze.land(
        combine(catalogue_files(EDITED, {3: "UTC"}), registry_files(EDITED, {3: None}), *polls)
    )
    run_silver(settings, spark)
    lakehouse = Lakehouse(settings)
    before = {
        table: _files_by_day(spark, lakehouse.silver(table), column)
        for table, column in PARTITIONS.items()
    }

    bronze.land(poll_files("new", 3, days[-1] + 2 * EVERY, {1: "One", 2: "Two"}))
    steps = {result.step: result for result in refresh(settings, spark, RUN)}

    last = f"{days[-1]:%Y-%m-%d}"
    for table, column in PARTITIONS.items():
        after = _files_by_day(spark, lakehouse.silver(table), column)
        assert set(after) == set(before[table]), table
        for day, files in after.items():
            if day == last:
                assert len(files) == 1 and files.isdisjoint(before[table][day]), table
            else:
                assert files == before[table][day], (table, day)
    # A replaced table's old rows all go; Delta counts only the files.
    counted = {
        step: (result.mode, result.rows_deleted, result.rows_written)
        for step, result in steps.items()
    }
    assert counted == {
        "parks": ("replace", None, 1),
        "poll_log": ("merge", 0, 1),
        "wait_polls": ("merge", 0, 2),
        "complete_polls": ("replace", None, 7),
        "ride_versions": ("replace", None, 2),
        "wait_readings": ("merge", 0, 2),
        "optimize": ("optimize", 0, 0),
        "release": ("release", 0, 0),
    }
    assert steps["optimize"].files_added == 3  # one file for the last day of each table
    # Every commit says which fingerprint wrote it (Delta's userMetadata).
    fingerprint = _state(lakehouse).fingerprint
    for table in TABLES:
        assert silver_state.written_under(spark, lakehouse.silver(table)) == fingerprint, table
    assert differences(spark, settings, tmp_path / "full") == {}


@pytest.mark.spark
@pytest.mark.integration
def test_days_the_compaction_budget_left_are_compacted_first_by_the_next_refresh(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A day a refresh had no time to compact is compacted by the next one, written to or not.

    The first refresh's budget is spent before compaction starts, so the day its
    merges added files to is left: listed as ``uncompacted`` in its report and kept
    in the state. The next refresh writes only to another day, and compacts the day
    left first (the 3c-A review's finding 5: before, only a later refresh that
    wrote to that day compacted it). Each day then holds one file.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    lakehouse = Lakehouse(settings)
    bronze = Bronze(spark, settings)
    days = [datetime(2026, 9, day, 12, tzinfo=UTC) for day in (1, 2)]
    bronze.land(
        combine(
            catalogue_files(EDITED, {3: "UTC"}),
            registry_files(EDITED, {3: None}),
            *(poll_files(f"d{n}", 3, day, {1: "One"}) for n, day in enumerate(days)),
        )
    )
    run_silver(settings, spark)
    first, last = (f"{day:%Y-%m-%d}" for day in days)

    bronze.land(poll_files("later", 3, days[1] + EVERY, {1: "One"}))
    plan = plan_refresh(settings, spark, run_id=RUN).plan
    assert plan is not None
    report = apply_plan(settings, spark, plan, optimize_seconds=-1)
    left = {table: [last] for table in PARTITIONS}
    assert (report.compacted, report.uncompacted) == ({}, left)
    assert _state(lakehouse).uncompacted == left
    for table, column in PARTITIONS.items():
        assert len(_files_by_day(spark, lakehouse.silver(table), column)[last]) > 1, table

    bronze.land(poll_files("earlier", 3, days[0] + EVERY, {1: "One"}))
    plan = plan_refresh(settings, spark, run_id=LATER_RUN).plan
    assert plan is not None
    report = apply_plan(settings, spark, plan)
    assert report.compacted == {table: [last, first] for table in PARTITIONS}
    assert (report.uncompacted, _state(lakehouse).uncompacted) == ({}, {})
    for table, column in PARTITIONS.items():
        files = _files_by_day(spark, lakehouse.silver(table), column)
        assert {day: len(names) for day, names in files.items()} == {first: 1, last: 1}, table
    assert differences(spark, settings, tmp_path / "full") == {}


@pytest.mark.spark
@pytest.mark.integration
def test_a_change_that_dirties_no_poll_only_rebuilds_parks(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A catalogue file that moves no time zone dirties no poll: only ``parks`` is rebuilt.

    The plan still records the bronze versions it read, so the next refresh starts
    after them, and the merges have nothing to do.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    bronze = Bronze(spark, settings)
    bronze.land(
        combine(
            catalogue_files(EDITED, {1: None}),
            registry_files(EDITED, {1: None}),
            poll_files("c0", 1, T0, {1: "One"}),
        )
    )
    run_silver(settings, spark)
    bronze.land(catalogue_files(T0, {1: "UTC"}))  # no zone, then UTC: the same zone

    plan = plan_refresh(settings, spark, run_id=RUN).plan
    assert plan is not None
    assert (plan.polls, plan.timezone_parks) == ((), ())
    report = apply_plan(settings, spark, plan)

    assert {result.step: result.mode for result in report.steps} == {
        **dict.fromkeys(STEPS, "none"),
        "parks": "replace",
        "release": "release",
    }
    assert _state(Lakehouse(settings)).bronze == plan.bronze
    assert differences(spark, settings, tmp_path / "full") == {}


@pytest.mark.spark
@pytest.mark.integration
def test_a_release_behind_the_state_is_published_again(spark: SparkSession, tmp_path: Path) -> None:
    """A run stopped between recording the state and publishing the release is caught up.

    The state then names newer versions than the release. The next refresh
    publishes the state's versions first, even when it has nothing else to do.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    lakehouse = Lakehouse(settings)
    bronze = Bronze(spark, settings)
    bronze.land(
        combine(
            catalogue_files(EDITED, {1: "UTC"}),
            registry_files(EDITED, {1: None}),
            poll_files("e0", 1, T0, {1: "One"}),
        )
    )
    run_silver(settings, spark)
    stale = silver_state.read_release(lakehouse)
    bronze.land(poll_files("e1", 1, T0 + EVERY, {1: "One"}))
    refresh(settings, spark, RUN)
    state = _state(lakehouse)
    assert stale is not None and stale != state.silver
    silver_state.write_release(lakehouse, stale, T0)  # as the stopped run left it

    assert plan_refresh(settings, spark, run_id=LATER_RUN) == Decision()
    assert silver_state.read_release(lakehouse) == state.silver
