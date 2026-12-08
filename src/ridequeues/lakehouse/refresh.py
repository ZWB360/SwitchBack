"""Silver's incremental refresh: what bronze added, the plan a run stores, and the merges.

Part 3c keeps silver current without rebuilding it: a refresh recomputes only
the silver rows that bronze's new rows can change, and must end with exactly the
tables a full refresh would build (3c spec Section 2). A refresh has two halves.
The first (``plan_refresh``) works out what changed and writes that down as the
run's *plan* before any silver table is written; the second (``apply_plan``)
follows the plan a step at a time.

What changed is a set of *dirty polls*: polls (one collection cycle of one park)
whose silver rows must be recomputed. A poll is dirty when

- bronze has new ``wait_times`` or ``collection_log`` rows of it, or
- its park is a *time-zone park*: one whose effective time zone,
  ``coalesce(timezone, 'UTC')``, differs between the ``parks`` silver holds and
  the one bronze would build now. Silver localizes a poll's times in its park's
  zone, so every local time of such a park changes, on every day.

**Finding new bronze rows.** ``_state/silver.json`` records, for each bronze
table, the version silver last read (``silver_state``). Every Delta commit makes
a new version, so the new rows are those of the commits after it, and a table
still at that version has none: nothing is read. Otherwise a Delta *stream*
reads them. Spark's Structured Streaming can treat a Delta table as a source
whose input is its commits, and the option ``startingVersion`` names the first
commit to read, that one included. So the stream starts at the recorded version
+ 1: from the recorded one it would read that commit again, and from ``latest``
it would skip every commit made before it starts. A stream keeps its progress in
a *checkpoint* folder, and one that has recorded progress ignores
``startingVersion``, so each run streams on a new one
(``_ckpt/s/<table>/<run_id>``), removed once read. ``trigger(availableNow=True)``
reads every commit there is, then stops; ``foreachBatch`` hands each
*micro-batch* (the slice of input Spark processes at a time) to Python, which
keeps each poll's ``cycle_id`` and ``park_id``, the raw day folder its rows sit
in (bronze's ``_source_day``, so later reads can skip the other days), and their
earliest ``observed_at``.

Compaction (``OPTIMIZE``) rewrites a day's rows into fewer files and commits
them with ``dataChange=false``, which a stream skips, so it adds no dirty poll.
Bronze only ever appends; a stream fails on a commit that removed rows, so such
a change stops the refresh rather than being missed. Reading more polls than
changed costs time but never correctness: a dirty poll's rows are recomputed
from bronze, and come out as a full refresh would build them.

**The plan.** A refresh writes its tables in steps, and a run can be stopped
between any two (part 3b's guards), so nothing may be computed from a table the
run has already rewritten: once ``parks`` is rebuilt, say, no comparison can
find the time-zone change any more. So before the first silver write one file,
``_state/silver_plan.json``, written in one step, records the plan: the bronze
versions the run reads (Delta's ``versionAsOf``, *time travel*: a table as one
commit left it, so commits made after the plan wait for the next run), the
dirty polls, the time-zone parks, and each silver table's version as the run
starts, where its "old" side is read. A run that finds a plan an earlier run did
not finish takes it up as it is (``plan_refresh``). The run's last step records
the state, then removes the plan; a full refresh (``silver.run_silver``) and
``lakehouse reset`` remove it too.

**The merges.** ``apply_plan`` rewrites each table in ``STEPS`` order, with the
silver builders a full refresh uses, run on just the rows that can change:

- ``parks``: rebuilt from all of bronze (it is tiny).
- ``poll_log`` and ``wait_polls``: the dirty polls' rows, recomputed from every
  bronze row of those polls, replace their old rows (a *delete-then-insert
  merge*, ``_Work._merge``).
- ``complete_polls``: the dirty polls tested again, the other polls' rows kept,
  then every park's polls numbered again; the table is replaced.
- ``ride_versions``: rebuilt from the new tables (the 3c spec puts that at 1.2
  to 1.5 minutes at ``local[2]`` for about 50 million rows, from synthetic data).
- ``wait_readings``: the *dirty readings* ``D = A ∪ B`` recomputed and merged.
  ``A`` is every reading a dirty poll's bronze rows carry. ``B`` holds the old
  readings in a stretch of time where a ride's versions changed
  (``changed_intervals``). The spec's proof: a reading outside ``A`` has no row
  in a dirty poll, so all of its columns but ``ride_key`` are unchanged, and its
  ``ride_key`` can change only where a version that could hold it changed: in
  ``B``. A new reading is always in ``A``.
- ``optimize``: Delta's ``OPTIMIZE`` compacts the days an earlier run's budget
  left (kept in the state), then those the merges added files to, within a time
  budget; the days left now go to the state for the next run.
- ``release``: the state records the plan's bronze versions and every table's
  version, the release publishes them, and the plan goes.

Every "old" side (``complete_polls``, ``ride_versions`` and ``wait_readings`` as
the run found them) is read by time travel to the version the plan recorded, and
every step can run again with the same result, so a run stopped between any two
steps is finished by the next one, which takes up the plan. The plan keeps its
own progress (``RefreshPlan.done``, written after each step), and whoever takes
it up skips exactly the steps it lists: never a step another plan finished.

**The command.** ``lakehouse refresh`` (``cli.py``) lands bronze's new files, then
follows ``plan_refresh``'s decision: ``apply_plan``, a full refresh
(``silver.run_silver``), or nothing; ``--full`` rebuilds silver whatever the state
says. Isolated, the plan (``PLAN_UNIT``) and each step are units of the run, which
part 3b's guards can stop between (``supervisor.plan``). ``lakehouse check
--against-full`` (the end of this module) compares silver's tables with a scratch
full refresh of the same bronze versions: the acceptance gate's comparison, kept
for the live tables.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import sys
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from functools import reduce
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

from ridequeues.config import Settings
from ridequeues.lakehouse import duckdb_delta, silver_state
from ridequeues.lakehouse.bronze import PARTITION_COLUMN
from ridequeues.lakehouse.equivalence import DATE, Comparison, Rows, _side, _text
from ridequeues.lakehouse.equivalence import TABLES as COMPARISONS
from ridequeues.lakehouse.layout import Lakehouse, RunRecord, _absolute, write_json
from ridequeues.lakehouse.livecheck import (
    _FLAGGED,
    _MATCHED,
    DUCKDB_THREADS,
    EVERYTHING,
    SUMMARY_PARTITIONS,
    CheckScope,
    _count,
    _hashed,
    _leftovers,
    _plain,
    _rows_json,
    _scoped,
    delta_source,
    duckdb_memory,
)
from ridequeues.lakehouse.silver import (
    BRONZE_INPUTS,
    FALLBACK_ZONE,
    PARTITIONS,
    POLL,
    POLL_LOG_COLUMNS,
    READING,
    RECEIPT_DAY,
    TABLES,
    bronze_columns,
    build_parks,
    build_poll_log,
    build_ride_versions,
    build_wait_polls,
    build_wait_readings,
    complete,
    number_polls,
    read_bronze,
    run_silver,
    semi_join,
    with_reading,
    write_table,
)
from ridequeues.lakehouse.silver_state import (
    UNREAD_LIMIT,
    BronzeInput,
    Pin,
    SilverState,
    _bronze_input,
    _latest,
)
from ridequeues.lakehouse.sources import SOURCES, arrow_to_spark
from ridequeues.lakehouse.supervisor import Unit

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, Row, SparkSession

    from ridequeues.lakehouse.silver import TableResult

LOGGER = logging.getLogger(__name__)

# The bronze tables a poll's own rows come from: a new row in either makes it dirty.
POLL_INPUTS = ("wait_times", "collection_log")
# The steps of an incremental refresh, in the order apply_plan takes them (3c spec
# Section 2): each silver table, then compaction, then the release. Each is a unit
# of an isolated run, so part 3b's guards can stop a run between any two.
STEPS = (*TABLES, "optimize", "release")
# An isolated refresh's units after bronze's (supervisor.plan): first the plan, where
# plan_refresh decides what the refresh does (and streams bronze's new commits), then
# each step.
PLAN_UNIT = "plan"
UNITS = (PLAN_UNIT, *STEPS)
# Compaction's share of a refresh: no OPTIMIZE starts once this many seconds have passed.
OPTIMIZE_SECONDS = 120.0
# The most days one OPTIMIZE compacts; the budget is looked at before each.
OPTIMIZE_DAYS = 30
# The column a merge's source rows carry: "delete" for a key, "insert" for a row.
OPERATION = "_op"
# The ride_versions columns that place a reading in a version: the 3c spec's NR rows.
INTERVAL = ("park_id", "ride_id", "ride_key", "valid_from", "valid_to")
# A poll key as Spark types it, for the plan's polls.
POLL_SCHEMA = "cycle_id string, park_id bigint"
# The plan file's layout; a run does not take up a plan in another one. Format 2
# added the steps the plan has seen finished (RefreshPlan.done).
PLAN_FORMAT = 2
# A run id names a checkpoint folder: RunRecord makes ids like 20261023T120000Z-1a2b3c4d.
_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Poll:
    """A dirty poll: one collection cycle of one park, whose silver rows a refresh recomputes."""

    cycle_id: str | None
    park_id: int | None
    source_day: date  # bronze's _source_day: the raw day folder its rows came from
    # The earliest observed_at of the rows that made it dirty, in UTC; None when no
    # such row has one (a log row can lack its time).
    observed_at: datetime | None

    def to_json(self) -> list[Any]:
        observed = None if self.observed_at is None else self.observed_at.isoformat()
        return [self.cycle_id, self.park_id, self.source_day.isoformat(), observed]

    @classmethod
    def from_json(cls, data: Sequence[Any]) -> Poll:
        cycle_id, park_id, day, observed = data
        return cls(
            None if cycle_id is None else str(cycle_id),
            None if park_id is None else int(park_id),
            date.fromisoformat(day),
            None if observed is None else datetime.fromisoformat(observed),
        )


@dataclass(frozen=True)
class RefreshPlan:
    """``_state/silver_plan.json``: what one incremental refresh reads, recomputes and starts from."""

    run_id: str  # the run that made it
    planned_at: datetime  # in UTC
    fingerprint: str  # silver_state's fingerprint when it was made
    # Bronze as the state recorded it: the dirty polls come from the commits after it.
    since: dict[str, BronzeInput | None]
    # Bronze as the refresh reads it (versionAsOf); the state records it at the end.
    bronze: dict[str, BronzeInput | None]
    # Each silver table's version as the refresh starts: where its "old" side is read.
    # A table compacted since the last refresh is further on than the state records,
    # with the same rows (silver_state.KEEPS_ROWS).
    silver: dict[str, int]
    timezone_parks: tuple[int, ...]
    polls: tuple[Poll, ...]  # by source_day, park_id, cycle_id
    # The steps of this plan that have finished, in STEPS order: the plan's own
    # progress, which apply_plan records after each step, so whichever child or run
    # takes the plan up skips exactly these (never another plan's).
    done: tuple[str, ...] = ()
    # The days the optimize step's budget left, per table (``_day_name``s), kept
    # with the progress until the release records them in the state.
    uncompacted: dict[str, tuple[str, ...]] = field(default_factory=dict)

    @property
    def versions(self) -> dict[str, int]:
        """The version to read each bronze table at (``silver.read_bronze``)."""
        return {name: read.version for name, read in self.bronze.items() if read is not None}

    def same_plan(self, other: RefreshPlan) -> bool:
        """Whether two plans are one plan, whatever progress each has seen recorded."""
        return replace(self, done=(), uncompacted={}) == replace(other, done=(), uncompacted={})

    def to_json(self) -> dict[str, Any]:
        return {
            "format": PLAN_FORMAT,
            "run_id": self.run_id,
            "planned_at": self.planned_at.isoformat(),
            "fingerprint": self.fingerprint,
            "since": _bronze_json(self.since),
            "bronze": _bronze_json(self.bronze),
            "silver": dict(self.silver),
            "timezone_parks": list(self.timezone_parks),
            "done": list(self.done),
            "uncompacted": {table: list(days) for table, days in self.uncompacted.items()},
            # One [cycle_id, park_id, source_day, observed_at] list per poll.
            "polls": [poll.to_json() for poll in self.polls],
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> RefreshPlan:
        if data.get("format") != PLAN_FORMAT:
            raise ValueError(f"the plan's format is {data.get('format')!r}, not {PLAN_FORMAT}")
        done = tuple(str(step) for step in data["done"])
        if done != STEPS[: len(done)]:  # steps run in order, so the finished ones lead
            raise ValueError(f"the plan's finished steps {list(done)} are not the first of STEPS")
        return cls(
            run_id=str(data["run_id"]),
            planned_at=datetime.fromisoformat(data["planned_at"]),
            fingerprint=str(data["fingerprint"]),
            since=_bronze_from_json(data["since"]),
            bronze=_bronze_from_json(data["bronze"]),
            silver={table: int(version) for table, version in data["silver"].items()},
            timezone_parks=tuple(int(park) for park in data["timezone_parks"]),
            polls=tuple(Poll.from_json(poll) for poll in data["polls"]),
            done=done,
            uncompacted={
                str(table): tuple(str(day) for day in days)
                for table, days in data.get("uncompacted", {}).items()
            },
        )


@dataclass(frozen=True)
class Decision:
    """What a refresh does: nothing, an incremental update by ``plan``, or a full refresh."""

    plan: RefreshPlan | None = None
    full_refresh: str | None = None  # why silver must be rebuilt from all of bronze
    resumed: bool = False  # ``plan`` is one an earlier run stored and did not finish


@dataclass(frozen=True)
class StepResult:
    """What one step of ``apply_plan`` did, for the run record."""

    step: str  # one of STEPS
    # "replace" (the table written anew), "merge" (rows deleted and inserted),
    # "optimize", "release", or "none" (nothing to do)
    mode: str
    seconds: float = 0.0  # the whole step's, from its first read to its commit
    version: int | None = None  # the version the step's commit made; None: no commit
    rows_written: int = 0  # the rows a merge inserted, or every row of a replaced table
    rows_deleted: int | None = 0  # a merge's; None for a replace, whose old rows all go
    rows_copied: int = 0  # the unchanged rows a merge copied out of the files it rewrote
    files_added: int = 0
    files_removed: int = 0

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RefreshReport:
    """What ``apply_plan`` did, step by step; the command turns it into the run record."""

    steps: list[StepResult] = field(default_factory=list)
    # The days OPTIMIZE compacted in each table, and those the time budget left.
    compacted: dict[str, list[str]] = field(default_factory=dict)
    uncompacted: dict[str, list[str]] = field(default_factory=dict)
    released: bool = False  # the state and the release recorded the run's end

    def counts(self) -> dict[str, Any]:
        """The run record's ``counts``: each step's rows and files, and the days compacted."""
        return {
            "steps": {result.step: result.to_json() for result in self.steps},
            "compacted": self.compacted,
            "uncompacted": self.uncompacted,
            "released": self.released,
        }


def plan_refresh(
    settings: Settings, spark: SparkSession, *, run_id: str, now: datetime | None = None
) -> Decision:
    """Decide what this refresh does and, for an incremental one, store its plan.

    In this order, after publishing the state's versions as the release if a
    run stopped between recording the one and publishing the other
    (``silver_state.republish_release``):

    1. A plan an earlier run stored and did not finish is taken up as it is
       (``resumed``), unless something it relies on changed since
       (``_why_not_resume``). Then it is set aside, and the steps below decide:
       a table its run already rewrote makes that a full refresh.
    2. When silver's state cannot be trusted (``silver_state.needs_full_refresh``):
       a full refresh, with the reason.
    3. When no bronze table silver reads has a commit after the state's versions:
       nothing to do.
    4. Otherwise a new plan, stored before this returns, so before the caller
       writes any silver table.

    ``run_id`` names this run's stream checkpoints; ``now`` is the present by
    default. The caller holds the writer lock (``layout.writer_lock``).
    """
    if not _RUN_ID.fullmatch(run_id):
        raise ValueError(f"{run_id!r} cannot name a checkpoint folder")
    lakehouse = Lakehouse(settings)
    present = datetime.now(UTC) if now is None else now
    if silver_state.republish_release(lakehouse, present):
        LOGGER.info("Silver refresh %s: published the release the state records again", run_id)
    stored = _stored_plan(lakehouse)
    if stored is not None:
        reason = _why_not_resume(settings, spark, stored, present)
        if reason is None:
            LOGGER.info(
                "Silver refresh %s: taking up the plan of run %s (%s)",
                run_id,
                stored.run_id,
                _summary(stored),
            )
            return Decision(plan=stored, resumed=True)
        LOGGER.info(
            "Silver refresh %s: setting aside the plan of run %s, as %s",
            run_id,
            stored.run_id,
            reason,
        )
    reason = silver_state.needs_full_refresh(settings, spark, now=present)
    if reason is not None:
        LOGGER.info("Silver refresh %s: a full refresh is needed: %s", run_id, reason)
        return Decision(full_refresh=reason)
    state = silver_state.load_state(lakehouse)
    if state is None:  # needs_full_refresh has just read it
        raise RuntimeError(f"{lakehouse.silver_state} disappeared while the refresh was planned")
    pinned = silver_state.pin(settings, spark)
    if pinned.bronze == state.bronze:
        discard_plan(lakehouse)  # one a finished run left behind, if any
        LOGGER.info("Silver refresh %s: bronze has no commit since the last refresh", run_id)
        return Decision()
    plan = _make_plan(settings, spark, state, pinned, run_id=run_id, planned_at=present)
    save_plan(lakehouse, plan)
    LOGGER.info("Silver refresh %s: plan stored (%s)", run_id, _summary(plan))
    return Decision(plan=plan)


def new_polls(
    spark: SparkSession, lakehouse: Lakehouse, table: str, *, after: int, run_id: str
) -> list[Poll]:
    """The polls of the rows a bronze table's commits after version ``after`` added.

    A Delta stream from version ``after + 1`` on a checkpoint no stream has used:
    everything under ``_ckpt/s/<table>`` is removed first, older runs' checkpoints
    and this run's alike. A child stopped while it streamed leaves this run's,
    and a stream on it would skip the micro-batches whose polls died with that
    child. The checkpoints are removed again once the stream has stopped. A poll
    whose rows came in several micro-batches is listed once per batch
    (``_merge`` joins them).
    """
    folder = lakehouse.silver_checkpoints / table
    checkpoint = folder / run_id
    shutil.rmtree(folder, ignore_errors=True)
    if checkpoint.exists():  # a stream on it would skip what it read before
        raise RuntimeError(
            f"Could not remove {checkpoint}, a checkpoint an earlier child of this run left; "
            "close any program reading it and run the refresh again"
        )
    found: list[Poll] = []

    def collect(batch: DataFrame, batch_id: int) -> None:
        found.extend(_polls(batch))

    stream = (
        spark.readStream.format("delta")
        .option("startingVersion", after + 1)
        .load(_absolute(str(lakehouse.bronze(table))))
    )
    query = (
        stream.writeStream.foreachBatch(collect)
        .option("checkpointLocation", _absolute(str(checkpoint)))
        .queryName(f"silver_new_{table}")
        .trigger(availableNow=True)
        .start()
    )
    try:
        query.awaitTermination()  # raises the stream's error, if it failed
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    return found


def timezone_parks(new_parks: DataFrame, old_parks: DataFrame) -> tuple[int, ...]:
    """The parks whose effective time zone differs between two ``parks`` tables, in order.

    Silver localizes the times of a park in its zone, and those of a park with no
    zone, or missing from ``parks``, in UTC (``silver.build_wait_polls``). So a
    park's effective zone is ``coalesce(timezone, 'UTC')``, a park in one table
    only has no zone in the other, and the two compare with ``IS DISTINCT FROM``,
    SQL's ``<>`` that treats NULL as a value (Spark's ``eqNullSafe``, negated).
    A NULL ``park_id`` is left out: it matches no poll.
    """
    from pyspark.sql import functions as F

    def zone(column: str) -> Column:
        return F.coalesce(F.col(column), F.lit(FALLBACK_ZONE))

    new = new_parks.select("park_id", F.col("timezone").alias("_new_zone"))
    old = old_parks.select("park_id", F.col("timezone").alias("_old_zone"))
    # A full outer join on a column name keeps a park that either table has.
    both = new.join(old, "park_id", "full_outer")
    moved = ~zone("_new_zone").eqNullSafe(zone("_old_zone"))
    changed = both.where(F.col("park_id").isNotNull() & moved).select("park_id")
    return tuple(sorted({int(row["park_id"]) for row in changed.collect()}))


def polls_of_parks(
    spark: SparkSession, lakehouse: Lakehouse, versions: Mapping[str, int], parks: Collection[int]
) -> list[Poll]:
    """Every poll bronze holds of ``parks``, with each table read at its version in ``versions``.

    A zone change moves the local times of a park's every poll, whatever its day,
    so this read cannot skip days by ``_source_day``. It reads only the columns a
    poll needs, and Delta skips the files whose ``park_id`` range misses the parks.
    """
    from pyspark.sql import functions as F

    frames = []
    for table in POLL_INPUTS:
        if table not in versions:  # bronze has no such table yet
            continue
        rows = (
            spark.read.format("delta")
            .option("versionAsOf", versions[table])
            .load(_absolute(str(lakehouse.bronze(table))))
        )
        wanted = rows.where(F.col("park_id").isin(sorted(parks)))
        frames.append(wanted.select(*POLL, PARTITION_COLUMN, "observed_at"))
    if not frames:
        return []
    return _polls(reduce(lambda first, second: first.unionByName(second), frames))


def save_plan(lakehouse: Lakehouse, plan: RefreshPlan) -> None:
    """Store ``plan`` as ``_state/silver_plan.json``, in one step (``layout.write_json``)."""
    write_json(lakehouse.silver_plan, plan.to_json(), indent=None)


def load_plan(lakehouse: Lakehouse) -> RefreshPlan | None:
    """The stored plan, or None when there is none."""
    try:
        text = lakehouse.silver_plan.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    return RefreshPlan.from_json(json.loads(text))


def discard_plan(lakehouse: Lakehouse) -> None:
    """Remove the stored plan, if there is one."""
    lakehouse.silver_plan.unlink(missing_ok=True)


def apply_plan(
    settings: Settings,
    spark: SparkSession,
    plan: RefreshPlan,
    report: RefreshReport | None = None,
    *,
    between_units: Callable[[StepResult], bool] | None = None,
    optimize_seconds: float = OPTIMIZE_SECONDS,
) -> RefreshReport:
    """Follow the stored ``plan`` a step at a time (``STEPS``), ending with the release.

    Each step rewrites one table (the module docstring says how), and the last
    records the run's end: the state, then the release, then the plan removed.
    Each step's result is added to ``report`` (pass one to see them even when a
    step fails) and passed to ``between_units``; returning True stops the run
    before the next step, as part 3b's guards do between units. A stopped run
    leaves its plan, and the next run takes it up (``plan_refresh``).

    The plan keeps its own progress: after each step (but the release, which
    removes the plan) the stored plan records the step in ``done``, and this
    skips the steps the stored plan lists, whichever child or run finished them.
    A list kept elsewhere, such as an isolated run's journal, could name steps of
    another plan. A step stopped after its commit and before that record runs
    again: it reads only bronze at the plan's versions, the tables this plan
    writes, and old sides by time travel, so it gives the same result.

    ``optimize_seconds`` is compaction's budget. The caller holds the writer lock
    (``layout.writer_lock``).
    """
    report = RefreshReport() if report is None else report
    lakehouse = Lakehouse(settings)
    stored = load_plan(lakehouse)
    if stored is None or not stored.same_plan(plan):
        raise RuntimeError(f"Run {plan.run_id}'s plan is not the one {lakehouse.silver_plan} holds")
    state = silver_state.load_state(lakehouse)
    if state is None or state.bronze != plan.since:
        raise RuntimeError(f"Silver's state is not the one run {plan.run_id}'s plan starts from")
    left = [step for step in STEPS if step not in stored.done]
    work = _Work(settings, spark, stored, report, optimize_seconds)
    # Each commit records the fingerprint it ran under, as a full refresh's do.
    with silver_state.tagged(spark, plan.fingerprint):
        try:
            for step in left:
                result = work.run(step)
                report.steps.append(result)
                if step != "release":  # the release has removed the plan
                    work.plan = replace(work.plan, done=(*work.plan.done, step))
                    save_plan(lakehouse, work.plan)
                LOGGER.info(
                    "Silver refresh %s, %s: %s in %.1f s (%d rows written, %s deleted)",
                    plan.run_id,
                    step,
                    result.mode,
                    result.seconds,
                    result.rows_written,
                    "all" if result.rows_deleted is None else result.rows_deleted,
                )
                if between_units is not None and between_units(result):
                    break
        finally:
            work.close()
    return report


def changed_intervals(old_versions: DataFrame, new_versions: DataFrame) -> DataFrame:
    """Where a reading may now lie in other ride versions: the 3c spec's ``Changed``, as ranges.

    A reading's ``ride_key`` rows come from the non-retired versions of its first
    receipt's ride whose ``[valid_from, valid_to)`` holds the receipt's time: a
    *multiset*, as two versions can hold one reading. Only a version row one side
    has and the other lacks can change that multiset, so ``Changed`` is ``old
    EXCEPT ALL new`` with ``new EXCEPT ALL old``: ``EXCEPT ALL`` subtracts
    multisets, so a row held twice on one side and once on the other is left
    over once. Each such row gives its own range, ``[valid_from, valid_to)``.

    The refinement: a version (park, ride, ``ride_key``, ``valid_from``) with
    exactly one row on each side only moved its end, so it holds the same
    readings before the earlier of the two ends, and only ``[earlier end, later
    end)`` is marked. ``valid_to`` NULL is a version still open, an end at
    infinity, and so is ``_until`` NULL here. A version with no start, park or
    ride holds no reading, so it marks nothing.

    One row per range: ``park_id``, ``ride_id``, ``_from`` and ``_until``.
    """
    from pyspark.sql import functions as F

    def intervals(versions: DataFrame) -> DataFrame:
        return versions.where(~F.col("is_retired")).select(*INTERVAL)

    old, new = intervals(old_versions), intervals(new_versions)
    changed = (
        old.exceptAll(new)
        .withColumn("_old", F.lit(True))
        .unionByName(new.exceptAll(old).withColumn("_old", F.lit(False)))
    )
    version = INTERVAL[:-1]  # park, ride, ride_key, valid_from: one version
    # first() of a struct keeps a NULL valid_to, which max() would skip.
    sides = changed.groupBy(*version).agg(
        F.count(F.when(F.col("_old"), 1)).alias("_olds"),
        F.count(F.when(~F.col("_old"), 1)).alias("_news"),
        F.first(F.when(F.col("_old"), F.struct("valid_to")), ignorenulls=True).alias("_was"),
        F.first(F.when(~F.col("_old"), F.struct("valid_to")), ignorenulls=True).alias("_now"),
    )
    pairs = sides.where((F.col("_olds") == 1) & (F.col("_news") == 1))
    was, now = F.col("_was.valid_to"), F.col("_now.valid_to")
    # least() and greatest() skip a NULL; the two ends are never both NULL, or the
    # two rows would be equal and would have cancelled out.
    moved = pairs.select(
        "park_id",
        "ride_id",
        F.greatest(F.col("valid_from"), F.least(was, now)).alias("_from"),
        F.when(was.isNull() | now.isNull(), F.lit(None))
        .otherwise(F.greatest(was, now))
        .alias("_until"),
    )
    whole = semi_join(changed, pairs, version, anti=True).select(
        "park_id",
        "ride_id",
        F.col("valid_from").alias("_from"),
        F.col("valid_to").alias("_until"),
    )
    marked = moved.unionByName(whole)
    return marked.where(
        F.col("park_id").isNotNull() & F.col("ride_id").isNotNull() & F.col("_from").isNotNull()
    )


def dirty_rows(
    spark: SparkSession, lakehouse: Lakehouse, plan: RefreshPlan, table: str
) -> DataFrame:
    """Every row of a bronze table in the plan's dirty polls, as ``silver.read_bronze`` reads it.

    Read at the plan's version. A time-zone park's polls are read from every day;
    the others only from the raw day folders the plan lists for them
    (``_source_day``, bronze's partition column, so Delta reads no other day's
    files). That holds every row of such a poll because the collector names both
    of a poll's files by the poll's time, so they share one day folder. A poll
    with no cycle id or no park is one group of rows on any day, so it is read
    from every day, its NULLs matching NULLs.
    """
    from pyspark.sql import functions as F

    source = SOURCES[table]
    version = plan.versions.get(table)
    if version is None:  # bronze has no such table yet
        return bronze_columns(spark.createDataFrame([], arrow_to_spark(source.schema)), source)
    rows = (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(_absolute(str(lakehouse.bronze(table))))
    )
    zones = set(plan.timezone_parks)
    polls = [poll for poll in plan.polls if poll.park_id not in zones]
    keyed = [poll for poll in polls if poll.cycle_id is not None and poll.park_id is not None]
    loose = {
        (poll.cycle_id, poll.park_id) for poll in polls if None in (poll.cycle_id, poll.park_id)
    }
    parts = []
    if zones:
        parts.append(rows.where(F.col("park_id").isin(sorted(zones))))
    if keyed:
        days = sorted({poll.source_day for poll in keyed})
        keys = spark.createDataFrame(sorted({(p.cycle_id, p.park_id) for p in keyed}), POLL_SCHEMA)
        on_days = rows.where(F.col(PARTITION_COLUMN).isin(days))
        # Joining on column names: neither key is NULL here.
        parts.append(on_days.join(F.broadcast(keys), list(POLL), "left_semi"))
    if loose:
        parts.append(semi_join(rows, spark.createDataFrame(list(loose), POLL_SCHEMA), POLL))
    if not parts:
        return bronze_columns(rows.limit(0), source)
    return bronze_columns(reduce(lambda first, second: first.unionByName(second), parts), source)


class _Work:
    """One run of a plan's steps, keeping what several steps read for the run's length.

    ``persist`` asks Spark to keep a DataFrame's rows (in memory, spilling to disk)
    once the first query has computed them, so the next query reads them instead
    of reading bronze again. ``close`` lets them go.
    """

    def __init__(
        self,
        settings: Settings,
        spark: SparkSession,
        plan: RefreshPlan,
        report: RefreshReport,
        optimize_seconds: float,
    ) -> None:
        self.settings = settings
        self.spark = spark
        self.plan = plan
        self.report = report
        self.optimize_seconds = optimize_seconds
        self.lakehouse = Lakehouse(settings)
        self._kept: list[DataFrame] = []
        self._dirty: dict[str, DataFrame] = {}
        self._days: dict[str, tuple[date | None, ...]] = {}
        self._polls: DataFrame | None = None
        self._readings: DataFrame | None = None

    def run(self, step: str) -> StepResult:
        """Run one step; its result's ``seconds`` cover all of it, reads included."""
        started = time.monotonic()
        steps: dict[str, Callable[[], StepResult]] = {
            "parks": self.parks,
            "poll_log": self.poll_log,
            "wait_polls": self.wait_polls,
            "complete_polls": self.complete_polls,
            "ride_versions": self.ride_versions,
            "wait_readings": self.wait_readings,
            "optimize": self.optimize,
            "release": self.release,
        }
        assert tuple(steps) == STEPS
        result = steps[step]()
        return replace(result, seconds=round(time.monotonic() - started, 3))

    def close(self) -> None:
        for frame in self._kept:
            frame.unpersist()

    # --- the steps ---------------------------------------------------------------

    def parks(self) -> StepResult:
        """``parks``, rebuilt from all of bronze at the plan's versions: it is tiny."""
        bronze = read_bronze(self.spark, self.settings, versions=self.plan.versions)
        return self._replace("parks", build_parks(bronze))

    def poll_log(self) -> StepResult:
        """Each dirty poll's row, from all its bronze log rows, replaces its old one."""
        if not self.plan.polls:
            return _nothing("poll_log")
        rows = build_poll_log({"collection_log": self._bronze("collection_log")})
        return self._merge(
            "poll_log", POLL, self._poll_keys(), rows, self._days_of("collection_log")
        )

    def wait_polls(self) -> StepResult:
        """Each dirty poll's rows, localized in the new ``parks``' zones, replace its old ones."""
        if not self.plan.polls:
            return _nothing("wait_polls")
        bronze = {"wait_times": self._bronze("wait_times")}
        rows = build_wait_polls(bronze, self._silver("parks"), self.settings)
        return self._merge("wait_polls", POLL, self._poll_keys(), rows, self._days_of("wait_times"))

    def complete_polls(self) -> StepResult:
        """The dirty polls tested again, the others kept, then every park's polls numbered.

        A poll that is not dirty has the same log row and rides as before, so the
        same answer; the numbers can move anywhere (a late poll moves every later
        one), so the whole table, about one row per poll, is written anew.
        """
        if not self.plan.polls:
            return _nothing("complete_polls")
        polls = self._poll_keys()
        kept = semi_join(self._old("complete_polls"), polls, POLL, anti=True)
        logged = semi_join(self._silver("poll_log", self._days_of("collection_log")), polls, POLL)
        waits = semi_join(self._silver("wait_polls", self._days_of("wait_times")), polls, POLL)
        tested = kept.select(*POLL_LOG_COLUMNS).unionByName(complete(logged, waits))
        return self._replace("complete_polls", number_polls(tested))

    def ride_versions(self) -> StepResult:
        """``ride_versions``, rebuilt from the new ``wait_polls`` and ``complete_polls``."""
        if not self.plan.polls:
            return _nothing("ride_versions")
        versions = build_ride_versions(self._silver("wait_polls"), self._silver("complete_polls"))
        return self._replace("ride_versions", versions)

    def wait_readings(self) -> StepResult:
        """The dirty readings recomputed from all their receipts, and merged.

        A dirty reading's receipts are in the dirty polls or, unchanged, in its old
        receipts, which lie between its old first and last receipt
        (``observed_at`` to ``last_observed_at``). So the days of both, with the
        day of a receipt that has no time (NULL), hold every receipt it has now,
        and its old and new first receipt: they bound both the read of
        ``wait_polls`` and the merge.
        """
        from pyspark.sql import functions as F

        if not self.plan.polls:
            return _nothing("wait_readings")
        keys = self._reading_keys()
        old = semi_join(self._old("wait_readings"), keys, READING)
        receipts = F.sequence(F.to_date("observed_at"), F.to_date("last_observed_at"))
        spans = old.select(F.explode(receipts).alias("_day")).distinct().collect()
        days = {row["_day"] for row in spans} | set(self._days_of("wait_times")) | {None}
        rows = build_wait_readings(
            self._silver("wait_polls", days),
            self._silver("complete_polls"),
            self._silver("ride_versions"),
            keys=keys,
        )
        return self._merge("wait_readings", READING, keys, rows, days)

    def optimize(self) -> StepResult:
        """Compact the days an earlier run left, then those this run added files to.

        Each merge writes the rows it inserts (and those it copies out of the files
        it rewrites) as new files, so an hourly refresh would leave a day's folder
        in more and more small files. ``OPTIMIZE ... WHERE`` rewrites one day's
        small files as one, and commits with ``dataChange=false``, which the state
        treats as keeping the rows (``silver_state.KEEPS_ROWS``).

        No ``OPTIMIZE`` starts once the budget is spent. The days the last run left
        (the state's ``uncompacted``) come first, in the order they were left, then
        this run's, newest first; the days left now go into the plan's progress,
        and the release records them in the state for the next run. So every day
        left is compacted by a later refresh, whether or not it writes to it.
        """
        from delta.tables import DeltaTable

        state = silver_state.load_state(self.lakehouse)  # the state the plan starts from
        owed = {} if state is None else state.uncompacted
        deadline = time.monotonic() + self.optimize_seconds
        added = removed = 0
        touched = False
        left: dict[str, tuple[str, ...]] = {}
        for table, column in PARTITIONS.items():
            path = self.lakehouse.silver(table)
            earlier = [_day_of(name) for name in owed.get(table, ())]
            new = _added_days(path, self.plan.silver[table], column) - set(earlier)
            days = [*earlier, *sorted(new, key=_newest_first)]
            touched = touched or bool(days)
            for start in range(0, len(days), OPTIMIZE_DAYS):
                chunk = days[start : start + OPTIMIZE_DAYS]
                names = [_day_name(day) for day in chunk]
                if time.monotonic() > deadline:
                    self.report.uncompacted.setdefault(table, []).extend(names)
                    left[table] = (*left.get(table, ()), *names)
                    continue
                table_api = DeltaTable.forPath(self.spark, _absolute(str(path)))
                row = (
                    table_api.optimize().where(_days_sql(column, chunk)).executeCompaction().first()
                )
                if row is None:
                    raise RuntimeError(f"OPTIMIZE of {path} returned nothing")
                added += int(row["metrics"]["numFilesAdded"])
                removed += int(row["metrics"]["numFilesRemoved"])
                self.report.compacted.setdefault(table, []).extend(names)
        self.plan = replace(self.plan, uncompacted=left)  # saved with the step's progress
        mode = "optimize" if touched else "none"
        return StepResult("optimize", mode, files_added=added, files_removed=removed)

    def release(self) -> StepResult:
        """Record the run's end: the state (the plan's bronze, each table's version), the release.

        The state also keeps the days compaction left (the plan's ``uncompacted``,
        from the optimize step, whichever child ran it), for the next refresh.
        Then the plan goes. The fingerprint must still be the plan's: code changed
        between two children of the run, say, would make a mix, so the run stops
        with its plan, which the next run sets aside for a full refresh.
        """
        state = silver_state.load_state(self.lakehouse)
        if state is None or state.bronze != self.plan.since:
            raise RuntimeError(f"Silver's state changed while run {self.plan.run_id} refreshed")
        inputs = silver_state.fingerprint_inputs(self.settings, self.spark)
        if silver_state.fingerprint(inputs) != self.plan.fingerprint:
            raise RuntimeError(
                f"The fingerprint changed while run {self.plan.run_id} refreshed silver; "
                "the next refresh is a full one"
            )
        silver_state.record(
            self.lakehouse,
            self.spark,
            bronze=self.plan.bronze,
            inputs=inputs,
            full_refresh_at=state.full_refresh_at,
            released_at=datetime.now(UTC),
            uncompacted=self.plan.uncompacted,
        )
        discard_plan(self.lakehouse)
        self.report.released = True
        return StepResult("release", "release")

    # --- what the steps read -----------------------------------------------------

    def _keep(self, frame: DataFrame) -> DataFrame:
        from pyspark import StorageLevel

        kept = frame.persist(StorageLevel.MEMORY_AND_DISK)
        self._kept.append(kept)
        return kept

    def _bronze(self, table: str) -> DataFrame:
        """The dirty polls' rows of a bronze table (``dirty_rows``), kept for the run."""
        if table not in self._dirty:
            self._dirty[table] = self._keep(
                dirty_rows(self.spark, self.lakehouse, self.plan, table)
            )
        return self._dirty[table]

    def _days_of(self, table: str) -> tuple[date | None, ...]:
        """The UTC days of the dirty polls' rows in a bronze table; None for a row with no time.

        These hold the old rows of those polls in ``poll_log`` (or ``wait_polls``)
        and the new ones alike: bronze only adds rows, so the rows a dirty poll's
        silver rows came from, then and now, are all among them.
        """
        from pyspark.sql import functions as F

        if table not in self._days:
            days = self._bronze(table).select(F.to_date("observed_at").alias("_day")).distinct()
            self._days[table] = tuple(sorted({row["_day"] for row in days.collect()}, key=_oldest))
        return self._days[table]

    def _poll_keys(self) -> DataFrame:
        """The dirty polls, each once: ``POLL``'s columns."""
        if self._polls is None:
            waits, logs = (self._bronze(table).select(*POLL) for table in POLL_INPUTS)
            self._polls = self._keep(waits.unionByName(logs).distinct())
        return self._polls

    def _reading_keys(self) -> DataFrame:
        """The dirty readings, ``D = A ∪ B``, each once: ``READING``'s columns.

        ``A``: the reading of every bronze row of a dirty poll. ``B``: the old
        readings whose first receipt lies in a range of ``changed_intervals``,
        in the receipt's park and ride, as dbt's join of a reading to its versions.
        """
        from pyspark.sql import functions as F

        if self._readings is None:
            touched = with_reading(self._bronze("wait_times")).select(*READING)
            marks = self._keep(
                changed_intervals(self._old("ride_versions"), self._silver("ride_versions"))
            )
            bounds = marks.agg(
                F.count(F.lit(1)).alias("marks"),
                F.min(F.to_date("_from")).alias("first"),
                F.max(F.to_date("_until")).alias("last"),
                F.count(F.when(F.col("_until").isNull(), 1)).alias("open"),
            ).first()
            keys = touched
            if bounds is not None and bounds["marks"]:
                # A receipt in [_from, _until) is on _from's day or later, and on
                # _until's day or earlier: Delta reads only those days' files.
                day = F.col(RECEIPT_DAY)
                within = day >= F.lit(bounds["first"])
                if not bounds["open"]:
                    within &= day <= F.lit(bounds["last"])
                old = self._old("wait_readings").where(within).alias("_w")
                held = (
                    (F.col("_w.park_id") == F.col("_m.park_id"))
                    & (F.col("_w.ride_id") == F.col("_m.ride_id"))
                    & (F.col("_w.observed_at") >= F.col("_m._from"))
                    & (F.col("_m._until").isNull() | (F.col("_w.observed_at") < F.col("_m._until")))
                )
                moved = old.join(F.broadcast(marks).alias("_m"), held, "left_semi")
                keys = keys.unionByName(moved.select(*READING))
            self._readings = self._keep(keys.distinct())
        return self._readings

    def _old(self, table: str) -> DataFrame:
        """A silver table as the refresh found it: time travel to the plan's version."""
        return (
            self.spark.read.format("delta")
            .option("versionAsOf", self.plan.silver[table])
            .load(_absolute(str(self.lakehouse.silver(table))))
        )

    def _silver(self, table: str, days: Collection[date | None] | None = None) -> DataFrame:
        """A silver table as it is now, or only the given days of a partitioned one."""
        frame = self.spark.read.format("delta").load(_absolute(str(self.lakehouse.silver(table))))
        return frame if days is None else frame.where(_in_days(PARTITIONS[table], days))

    # --- how the steps write -----------------------------------------------------

    def _replace(self, table: str, frame: DataFrame) -> StepResult:
        """Write ``table`` anew, in one commit (``silver.write_table``)."""
        path = self.lakehouse.silver(table)
        write_table(frame, path, PARTITIONS.get(table))
        version, metrics = _last_commit(self.spark, path)
        return StepResult(
            table,
            "replace",
            version=version,
            rows_written=int(metrics["numOutputRows"]),
            rows_deleted=None,
            files_added=int(metrics["numFiles"]),
            files_removed=int(metrics.get("numRemovedFiles", 0)),
        )

    def _merge(
        self,
        table: str,
        key: Sequence[str],
        deletes: DataFrame,
        inserts: DataFrame,
        days: Collection[date | None],
    ) -> StepResult:
        """Replace the rows of each key in ``deletes`` with ``inserts``: a delete-then-insert merge.

        Delta's ``MERGE`` joins a *source* to the table (the *target*) on a
        condition and says what to do with the target rows that match and with
        the source rows that match none, in one commit. Here the source is one
        *delete* row per key with the new rows, tagged *insert*, beside them. The
        condition matches only delete rows, to every row of their key, and a NULL
        in a key matches a NULL (``<=>``): matched target rows are deleted, and
        the insert rows, which match nothing, are inserted. A key can so go from
        one row to two, or to none, which a merge that updates matched rows
        cannot do (two source rows for one target row fail it).

        The condition also names the days the key's old and new rows are in
        (``days``, literal partition predicates), so Delta reads only those days'
        files, and rewrites only the files holding a matched row.
        """
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        path = self.lakehouse.silver(table)
        target = DeltaTable.forPath(self.spark, _absolute(str(path)))
        before = _log_version(path)
        columns = target.toDF().columns
        source = (
            deletes.select(*key)
            .withColumn(OPERATION, F.lit("delete"))
            .unionByName(
                inserts.select(*columns).withColumn(OPERATION, F.lit("insert")),
                allowMissingColumns=True,
            )
        )
        same_key = " AND ".join(f"t.{column} <=> s.{column}" for column in key)
        days_sql = _days_sql(f"t.{PARTITIONS[table]}", days)
        (
            target.alias("t")
            .merge(source.alias("s"), f"s.{OPERATION} = 'delete' AND {same_key} AND {days_sql}")
            .whenMatchedDelete()
            .whenNotMatchedInsert(
                condition=f"s.{OPERATION} = 'insert'",
                values={column: f"s.{column}" for column in columns},
            )
            .execute()
        )
        if _log_version(path) == before:  # nothing to delete or insert: no commit
            return StepResult(table, "merge")
        version, metrics = _last_commit(self.spark, path)
        return StepResult(
            table,
            "merge",
            version=version,
            rows_written=int(metrics["numTargetRowsInserted"]),
            rows_deleted=int(metrics["numTargetRowsDeleted"]),
            rows_copied=int(metrics["numTargetRowsCopied"]),
            files_added=int(metrics["numTargetFilesAdded"]),
            files_removed=int(metrics["numTargetFilesRemoved"]),
        )


def _nothing(step: str) -> StepResult:
    """A step with nothing to do: no poll is dirty."""
    return StepResult(step, "none")


def _last_commit(spark: SparkSession, path: Path) -> tuple[int, dict[str, str]]:
    """A Delta table's latest version and the metrics its commit recorded."""
    from delta.tables import DeltaTable

    commit = DeltaTable.forPath(spark, _absolute(str(path))).history(1).first()
    if commit is None:
        raise RuntimeError(f"The Delta table at {path} has no commit")
    return int(commit["version"]), dict(commit["operationMetrics"] or {})


def _log_version(path: Path) -> int:
    """A Delta table's latest version, from its commit files' names (``_added_days``)."""
    log = path / "_delta_log"
    return max(
        int(name[:20]) for name in os.listdir(log) if name.endswith(".json") and name[:20].isdigit()
    )


def _added_days(path: Path, after: int, column: str) -> set[date | None]:
    """The partitions the commits after version ``after`` added data files to.

    Read from the transaction log itself: each commit is one JSON file,
    ``_delta_log/<version in 20 digits>.json``, of one action per line, and an
    ``add`` action names its file's partition values, ``null`` for NULL (Delta's
    protocol, "Add File and Remove File"). Versions have no gaps.
    """
    days: set[date | None] = set()
    version = after + 1
    while (commit := path / "_delta_log" / f"{version:020d}.json").is_file():
        for line in commit.read_text(encoding="utf-8").splitlines():
            add = json.loads(line).get("add") if line.strip() else None
            if add is not None:
                value = (add.get("partitionValues") or {}).get(column)
                days.add(None if value is None else date.fromisoformat(value))
        version += 1
    return days


def _in_days(column: str, days: Collection[date | None]) -> Column:
    """Whether a partition column is one of ``days`` (None: NULL), as a Spark condition."""
    from pyspark.sql import functions as F

    dated = sorted(day for day in days if day is not None)
    test = F.col(column).isin(dated) if dated else F.lit(False)
    return (test | F.col(column).isNull()) if None in days else test


def _days_sql(column: str, days: Collection[date | None]) -> str:
    """The same as ``_in_days`` in SQL, with literal dates: a partition predicate."""
    dated = sorted(day for day in days if day is not None)
    terms = []
    if dated:
        terms.append(f"{column} IN ({', '.join(_date_sql(day) for day in dated)})")
    if None in days:
        terms.append(f"{column} IS NULL")
    return f"({' OR '.join(terms)})" if terms else "FALSE"


def _date_sql(day: date) -> str:
    return f"DATE'{day:%Y-%m-%d}'"


def _day_name(day: date | None) -> str:
    """A partition's day as the run record names it: ISO, or ``null``."""
    return "null" if day is None else day.isoformat()


def _day_of(name: str) -> date | None:
    """The day a ``_day_name`` names."""
    return None if name == "null" else date.fromisoformat(name)


def _oldest(day: date | None) -> tuple[bool, date]:
    """Days in order, NULL last."""
    return (day is None, day or date.min)


def _newest_first(day: date | None) -> tuple[bool, int]:
    """Days newest first, NULL last: compaction's order."""
    return (day is None, -(day or date.min).toordinal())


def _make_plan(
    settings: Settings,
    spark: SparkSession,
    state: SilverState,
    pinned: Pin,
    *,
    run_id: str,
    planned_at: datetime,
) -> RefreshPlan:
    """The plan of a refresh from ``state`` to the bronze versions ``pinned`` holds."""
    lakehouse = Lakehouse(settings)
    silver = {table: _version(spark, lakehouse.silver(table)) for table in TABLES}
    found: list[Poll] = []
    for table in POLL_INPUTS:
        read, latest = state.bronze[table], pinned.bronze[table]
        # needs_full_refresh has checked that each is the table the state names.
        if read is not None and latest is not None and latest.version > read.version:
            found += new_polls(spark, lakehouse, table, after=read.version, run_id=run_id)
    new_rows = len(found)
    old_parks = (
        spark.read.format("delta")
        .option("versionAsOf", silver["parks"])
        .load(_absolute(str(lakehouse.silver("parks"))))
    )
    new_parks = build_parks(read_bronze(spark, settings, versions=pinned.versions))
    zones = timezone_parks(new_parks, old_parks)
    if zones:
        found += polls_of_parks(spark, lakehouse, pinned.versions, zones)
    LOGGER.info(
        "Silver refresh %s: %d polls from new bronze rows, %d time-zone parks",
        run_id,
        new_rows,
        len(zones),
    )
    return RefreshPlan(
        run_id=run_id,
        planned_at=planned_at,
        fingerprint=silver_state.fingerprint(pinned.inputs),
        since=dict(state.bronze),
        bronze=dict(pinned.bronze),
        silver=silver,
        timezone_parks=zones,
        polls=_merge(found),
    )


def _why_not_resume(
    settings: Settings, spark: SparkSession, plan: RefreshPlan, present: datetime
) -> str | None:
    """Why a stored plan cannot be taken up, or None when it can.

    A plan holds while the state is still the one it started from (its run has
    not recorded its end), under the same fingerprint, on the same bronze tables
    (the same Delta table ids, at its versions or later), with all six silver
    tables there, and for 6 days: VACUUM may then delete files of the versions it
    reads (``silver_state.UNREAD_LIMIT``).
    """
    lakehouse = Lakehouse(settings)
    state = silver_state.load_state(lakehouse)
    if state is None:
        return "silver has no state"
    if state.bronze == plan.bronze:
        return "its run has finished (the state records the bronze versions it read)"
    if state.bronze != plan.since:
        return "the state is not the one it started from"
    if present - plan.planned_at > UNREAD_LIMIT:
        return f"it is over {UNREAD_LIMIT.days} days old, so VACUUM may have deleted files it reads"
    if silver_state.fingerprint(silver_state.fingerprint_inputs(settings, spark)) != (
        plan.fingerprint
    ):
        return "the fingerprint changed"
    for name in BRONZE_INPUTS:
        if not _same_table(plan.bronze.get(name), _bronze_input(spark, lakehouse.bronze(name))):
            return f"bronze {name} is not the table it read"
    for table in TABLES:
        if _latest(spark, lakehouse.silver(table)) is None:
            return f"silver {table} is missing"
    return None


def _same_table(read: BronzeInput | None, current: BronzeInput | None) -> bool:
    """Whether a bronze table is still the one a plan read: same id, at its version or later."""
    if read is None or current is None:
        return read is None and current is None
    return read.table_id == current.table_id and current.version >= read.version


def _stored_plan(lakehouse: Lakehouse) -> RefreshPlan | None:
    """The stored plan, or None: there is none, or this code cannot read it (it is set aside)."""
    try:
        return load_plan(lakehouse)
    except (ValueError, KeyError, TypeError) as error:
        LOGGER.warning(
            "Silver refresh: setting aside %s, which cannot be read (%s)",
            lakehouse.silver_plan,
            error,
        )
        return None


def _polls(rows: DataFrame) -> list[Poll]:
    """The polls of some bronze rows, per raw day folder, with their rows' earliest time."""
    from pyspark.sql import functions as F

    polls = rows.groupBy(*POLL, PARTITION_COLUMN).agg(
        # Microseconds since 1970, in UTC: PySpark collects a timestamp as a local
        # time without a zone.
        F.unix_micros(F.min("observed_at")).alias("_earliest")
    )
    return [_poll(row) for row in polls.collect()]


def _poll(row: Row) -> Poll:
    earliest = row["_earliest"]
    return Poll(
        row["cycle_id"],
        None if row["park_id"] is None else int(row["park_id"]),
        row[PARTITION_COLUMN],
        None if earliest is None else _EPOCH + timedelta(microseconds=earliest),
    )


def _merge(polls: Iterable[Poll]) -> tuple[Poll, ...]:
    """One entry per poll and raw day, with the earliest time any had, in the plan's order."""
    earliest: dict[tuple[str | None, int | None, date], datetime | None] = {}
    for poll in polls:
        key = (poll.cycle_id, poll.park_id, poll.source_day)
        earliest[key] = _earlier(earliest.get(key, poll.observed_at), poll.observed_at)
    merged = [
        Poll(cycle_id, park_id, day, observed_at)
        for (cycle_id, park_id, day), observed_at in earliest.items()
    ]
    return tuple(sorted(merged, key=_poll_order))


def _earlier(first: datetime | None, second: datetime | None) -> datetime | None:
    """The earlier of two times; as in SQL's ``min``, a missing one counts only when both are."""
    if first is None:
        return second
    if second is None:
        return first
    return min(first, second)


def _poll_order(poll: Poll) -> tuple[date, bool, int, bool, str]:
    """The plan's order: by raw day, park and cycle, NULLs last."""
    return (
        poll.source_day,
        poll.park_id is None,
        poll.park_id or 0,
        poll.cycle_id is None,
        poll.cycle_id or "",
    )


def _version(spark: SparkSession, path: Path) -> int:
    """A silver table's latest version; needs_full_refresh has checked that it exists."""
    latest = _latest(spark, path)
    if latest is None:
        raise RuntimeError(f"The silver table at {path} disappeared while the refresh was planned")
    return latest.version


def _summary(plan: RefreshPlan) -> str:
    return f"{len(plan.polls)} dirty polls, {len(plan.timezone_parks)} time-zone parks"


def _bronze_json(bronze: Mapping[str, BronzeInput | None]) -> dict[str, Any]:
    return {name: None if read is None else read.to_json() for name, read in bronze.items()}


def _bronze_from_json(data: Mapping[str, Any]) -> dict[str, BronzeInput | None]:
    return {
        name: None if read is None else BronzeInput.from_json(read) for name, read in data.items()
    }


def describe(decision: Decision) -> dict[str, Any]:
    """A decision as ``lakehouse refresh`` records it: what it chose, why, and the plan's size.

    ``mode`` is ``incremental`` (a plan to follow), ``full`` (silver rebuilt from
    all of bronze, for ``reason``) or ``none`` (nothing to do).
    """
    plan = decision.plan
    if decision.full_refresh is not None:
        mode = "full"
    elif plan is not None:
        mode = "incremental"
    else:
        mode = "none"
    return {
        "mode": mode,
        "reason": decision.full_refresh,
        "resumed": decision.resumed,
        "plan": None
        if plan is None
        else {
            "run_id": plan.run_id,
            "planned_at": plan.planned_at.isoformat(),
            "polls": len(plan.polls),
            "timezone_parks": list(plan.timezone_parks),
            "done": list(plan.done),  # its steps an earlier child or run finished
        },
    }


# --- check --against-full ------------------------------------------------------------
#
# ``lakehouse check --against-full`` (3c spec Section 2, "Maintenance and checks")
# builds silver anew from bronze, a *scratch* full refresh in a folder of its own,
# and compares it with silver's tables, which incremental refreshes keep: they must
# hold exactly the same rows. The scratch reads bronze at the versions silver's state
# records, so both sides come from the same bronze rows whatever bronze landed since.
# The comparison is part 3b's live check's (``livecheck.compare_table``): per
# partition, each side's row count and the sum of its rows' hashes, in DuckDB, then
# ``EXCEPT ALL`` both ways on the partitions that differ, for samples. Both sides are
# silver here, so every column is compared, partition column included, exactly.

# The check's own folder, beside the lakehouse. Short: DuckDB cannot open a path over
# Windows' 260 characters where long paths are disabled, as on this PC (layout.py),
# and a scratch table's files sit five folders down.
FULL_CHECK_DIR = "lakehouse-full"
# A check's units, in order: the scratch full refresh a table at a time, then the
# comparisons. An isolated check runs the comparisons in a child that starts with them
# (supervisor.FRESH_CHILD): a JVM keeps its heap, which DuckDB would otherwise lack.
FULL_CHECK_UNITS = (
    *(Unit("silver", table) for table in TABLES),
    *(Unit("compare", table) for table in TABLES),
)


class FullCheckRefused(RuntimeError):
    """Silver's state cannot vouch for its tables, so there is nothing exact to compare."""


class FullCheckFiles:
    """The check's own folder, ``<data_dir>/lakehouse-full``; nothing else writes there.

    ::

        silver/<table>/       the scratch full refresh
        reports/<unit>.json   each finished comparison: the report is made of them
        _spill/               where DuckDB spills

    Each check empties it first; the writer lock keeps to one check at a time.
    After a check, the scratch tables and the reports stay for a look.
    """

    def __init__(self, settings: Settings) -> None:
        self.root = settings.data_dir / FULL_CHECK_DIR
        self.silver = self.root / "silver"
        self.reports = self.root / "reports"
        self.spill = self.root / "_spill"

    def clear(self) -> None:
        """Remove an earlier check's files."""
        if self.root.exists():
            shutil.rmtree(self.root)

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
class FullCheckContext:
    """What every process of one check shares: the versions silver's state records, the scope."""

    bronze: dict[str, BronzeInput | None]  # the scratch full refresh reads bronze at these
    silver: dict[str, int]  # silver's tables as the state names them: the side compared
    scope: CheckScope

    @property
    def versions(self) -> dict[str, int]:
        """The version to read each bronze table at (``silver.read_bronze``)."""
        return {name: read.version for name, read in self.bronze.items() if read is not None}

    def to_json(self) -> dict[str, Any]:
        return {
            "against": "full",
            "bronze": _bronze_json(self.bronze),
            "silver": dict(self.silver),
            "scope": self.scope.to_json(),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> FullCheckContext:
        return cls(
            bronze=_bronze_from_json(data["bronze"]),
            silver={table: int(version) for table, version in data["silver"].items()},
            scope=CheckScope.from_json(data["scope"]),
        )


def start_full_check(settings: Settings, scope: CheckScope) -> FullCheckContext:
    """Begin a check: take the versions to compare from silver's state, empty the folder.

    Reads the state file only, so an isolated check's parent, which never starts
    Spark, can do it. Raises ``FullCheckRefused`` when there is no state.
    """
    state = silver_state.load_state(Lakehouse(settings))
    if state is None:
        raise FullCheckRefused(
            "Silver has no state to check (no full refresh has finished since silver was "
            "built or reset): run `lakehouse refresh` first"
        )
    FullCheckFiles(settings).clear()
    return FullCheckContext(dict(state.bronze), dict(state.silver), scope)


def run_full_check_units(
    settings: Settings,
    context: FullCheckContext,
    units: Sequence[Unit],
    *,
    spark: Callable[[], SparkSession],
    record: RunRecord,
    done: Callable[[Unit], bool] | None = None,
) -> None:
    """Run a check's units, in ``FULL_CHECK_UNITS`` order: the scratch tables, then the comparisons.

    ``units`` are those left (all of them in a check without children). Before
    its first table, a Spark child makes sure silver's state still vouches for
    silver (``_require_trusted``). Each comparison's result goes into the
    check's folder (``FullCheckFiles``), and ``finish_full_check`` makes the
    report of them. ``spark`` starts Spark when first called: a child with only
    comparisons left never starts it. ``done`` (an isolated child's
    ``Child.done``) is called after each unit and returns True to stop before
    the next.
    """
    files = FullCheckFiles(settings)

    def finished(unit: Unit) -> bool:
        return done is not None and done(unit)

    building = [unit.table for unit in units if unit.layer == "silver"]
    if building:
        session = spark()
        _require_trusted(settings, session, context)
        stopped = False

        def after(table: TableResult) -> bool:
            nonlocal stopped
            record.timings[f"check.silver.{table.table}"] = table.seconds
            stopped = finished(Unit("silver", table.table))
            return stopped

        bronze = read_bronze(session, settings, versions=context.versions)
        written = [table for table in TABLES if table not in building]
        run_silver(
            settings, session, bronze=bronze, root=files.silver, skip=written, between_units=after
        )
        if stopped:
            return
    comparisons = [unit for unit in units if unit.layer == "compare"]
    if not comparisons:
        return
    lakehouse = Lakehouse(settings)
    with closing(_check_db(settings, files.spill)) as db:
        for unit in comparisons:
            incremental = delta_source(lakehouse.silver(unit.table))
            full = delta_source(files.silver / unit.table)
            result = compare_with_full(db, unit.table, incremental, full, context.scope)
            record.timings[f"check.compare.{unit.table}"] = result["seconds"]
            files.save(unit, result)
            if finished(unit):
                return


def compare_with_full(
    db: duckdb.DuckDBPyConnection,
    table: str,
    incremental: str,
    full: str,
    scope: CheckScope = EVERYTHING,
) -> dict[str, Any]:
    """One silver table against the scratch full refresh's, partition by partition.

    ``incremental`` and ``full`` are relations holding the two tables (such as
    ``livecheck.delta_source``). Each table is split as the live check splits it
    (``Comparison.partition``: a UTC day, or each park), within ``scope``. Per
    partition, each side gives its row count and the sum of its rows' hashes
    (``livecheck._hashed``); the partitions whose counts or sums differ go
    through ``EXCEPT ALL`` both ways, which leaves the rows one side holds more
    often than the other, a few of them kept as samples. As JSON: every
    partition compared, each side's rows, and each partition that differs.
    """
    started = time.monotonic()
    spec = _every_column(table)
    ours, theirs = (
        _scoped(spec, _side(spec, source, spec.silver_sql), scope) for source in (incremental, full)
    )
    # The live check's own queries, whose names say silver (here: the incremental
    # table) and dbt (here: the full refresh).
    db.execute(
        "CREATE OR REPLACE TEMP TABLE check_partitions AS "
        + _MATCHED.format(silver=_hashed(spec, ours), dbt=_hashed(spec, theirs))
    )
    flagged = _FLAGGED.format(partition="x._partition")
    for name, first, second in (
        ("check_only_in_silver", ours, theirs),
        ("check_only_in_dbt", theirs, ours),
    ):
        db.execute(
            f"CREATE OR REPLACE TEMP TABLE {name} AS "
            f"SELECT * FROM ({first}) x WHERE {flagged} "
            f"EXCEPT ALL SELECT * FROM ({second}) x WHERE {flagged}"
        )
    partitions = db.execute(
        "SELECT _partition FROM temp.check_partitions ORDER BY _partition NULLS FIRST"
    ).fetchall()
    totals = db.execute(
        "SELECT coalesce(sum(silver_rows), 0), coalesce(sum(dbt_rows), 0) "
        "FROM temp.check_partitions"
    ).fetchone()
    incremental_rows, full_rows = (0, 0) if totals is None else (int(totals[0]), int(totals[1]))
    only_incremental = _leftovers(db, "temp.check_only_in_silver", spec)
    only_full = _leftovers(db, "temp.check_only_in_dbt", spec)
    differences = []
    for partition, in_incremental, in_full in db.execute(
        "SELECT _partition, silver_rows, dbt_rows FROM temp.check_partitions "
        "WHERE _flagged ORDER BY _partition NULLS FIRST"
    ).fetchall():
        mine, other = only_incremental.get(partition), only_full.get(partition)
        if mine is None and other is None:
            continue  # rows that compare equal but hash apart, such as 0.0 and -0.0
        differences.append(
            {
                "partition": _plain(partition),
                "incremental_rows": in_incremental,
                "full_rows": in_full,
                "only_in_incremental": _rows_json(mine or Rows(0, ())),
                "only_in_full": _rows_json(other or Rows(0, ())),
            }
        )
    return {
        "partitions": [_plain(row[0]) for row in partitions],
        "incremental_rows": incremental_rows,
        "full_rows": full_rows,
        "differences": differences,
        "seconds": round(time.monotonic() - started, 3),
    }


def finish_full_check(
    settings: Settings,
    context: FullCheckContext,
    record: RunRecord,
    *,
    stopped: str | None = None,
) -> str:
    """End a check: its report into the run record (``counts.check``); return its summary.

    The report is made of the comparisons' results in the check's folder. A
    check that compared every table and found a difference records an error, so
    the command exits with 1.
    """
    files = FullCheckFiles(settings)
    tables = {table: files.load(Unit("compare", table)) for table in TABLES}
    complete = all(table is not None for table in tables.values())
    differing = sum(len(table["differences"]) for table in tables.values() if table is not None)
    report = {
        "ok": complete and differing == 0,
        "complete": complete,
        "against": "full",
        "bronze": {
            name: None if read is None else read.version for name, read in context.bronze.items()
        },
        "silver": dict(context.silver),
        "release": silver_state.read_release(Lakehouse(settings)),
        "scope": context.scope.to_json(),
        "folder": str(files.root),
        "differing_partitions": differing,
        "tables": tables,
    }
    record.counts["check"] = report
    if complete and differing:
        record.errors.append(
            {
                "step": "check",
                "error": "Silver's incremental tables differ from a full refresh in "
                f"{_count(differing, 'partition')} (counts.check)",
            }
        )
    shutil.rmtree(files.spill, ignore_errors=True)
    return full_check_summary(report, stopped=stopped)


def run_full_check(
    settings: Settings,
    spark: Callable[[], SparkSession],
    record: RunRecord,
    scope: CheckScope,
) -> None:
    """A whole check in this process (a demo dataset without ``--isolated``).

    Prints the summary to stderr; the report goes into ``record``.
    """
    context = start_full_check(settings, scope)
    try:
        run_full_check_units(settings, context, FULL_CHECK_UNITS, spark=spark, record=record)
    finally:
        print(finish_full_check(settings, context, record), file=sys.stderr, flush=True)


def supervise_full_check(
    settings: Settings,
    record: RunRecord,
    scope: CheckScope,
    *,
    max_minutes: int | None,
    live: bool,
) -> str | None:
    """An isolated check's parent: it reads silver's state and plans; children do the rest.

    The parent reads the state file only, never Spark. A Spark child builds the
    scratch full refresh, then hands over to a child that compares in DuckDB
    (``supervisor.FRESH_CHILD``); the children take the versions and the scope
    from the run's journal (``FullCheckContext``). The guards stop and restart
    children as for any isolated run. Prints the plan and the summary to stderr;
    returns why the run stopped early, as ``supervisor.supervise`` does.
    """
    from ridequeues.lakehouse import supervisor

    deadline = None if max_minutes is None else record.started_at + timedelta(minutes=max_minutes)
    context = start_full_check(settings, scope)
    units = list(FULL_CHECK_UNITS)
    isolation = supervisor.describe(settings, units, None, deadline)
    record.isolation = isolation
    stopped: str | None = None
    try:
        print(full_check_plan(settings, context, isolation), file=sys.stderr, flush=True)
        journal = supervisor.Journal.of(Lakehouse(settings), record.run_id)
        journal.start(units, reopen=(), deadline=deadline, check=context.to_json())
        record.save()
        command = supervisor.child_command(
            settings, "check", record.run_id, live=live, against="full"
        )
        stopped = supervisor.supervise(settings, record, journal, command)
    finally:
        print(
            finish_full_check(settings, context, record, stopped=stopped),
            file=sys.stderr,
            flush=True,
        )
    return stopped


def full_check_plan(
    settings: Settings, context: FullCheckContext, isolation: Mapping[str, Any]
) -> str:
    """What an isolated check against a full refresh prints before it starts a child."""
    bronze = ", ".join(
        f"{name} {'(none)' if read is None else read.version}"
        for name, read in context.bronze.items()
    )
    lines = [
        f"Isolated lakehouse check against a full refresh: memory cap "
        f"{isolation['memory_limit']}, RAM reserve {isolation['ram_reserve']}, CPU priority "
        f"{isolation['cpu']}",
        f"  A Spark child: silver built anew from bronze at the versions silver's state "
        f"records ({bronze}), into {FullCheckFiles(settings).silver}",
        f"  Then a DuckDB child: each table compared with silver's own, partition by "
        f"partition, {_scope_text(context.scope)}",
    ]
    if isolation["deadline"] is not None:
        lines.append(f"  No unit starts after {isolation['deadline']} (--max-minutes).")
    return "\n".join(lines)


def full_check_summary(report: Mapping[str, Any], *, stopped: str | None = None) -> str:
    """A check's report in a few lines, for the console."""
    lines = ["Lakehouse check of silver against a full refresh of bronze at the state's versions"]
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
            lines.append(
                f"    {partition}: {_count(difference['only_in_incremental']['count'], 'row')} "
                f"only in silver, {difference['only_in_full']['count']} only in the full refresh"
            )
        if len(differing) > SUMMARY_PARTITIONS:
            lines.append("    ... (the report in the run record lists every one)")
    if report["ok"]:
        lines.append("Silver matches a full refresh.")
    elif stopped is not None:
        lines.append(f"The check stopped ({stopped}) before it compared every table.")
    elif report["complete"]:
        partitions = _count(report["differing_partitions"], "partition")
        lines.append(f"Silver differs from a full refresh in {partitions}.")
    else:
        lines.append("The check did not finish: the run record's errors say why.")
    return "\n".join(lines)


def _require_trusted(settings: Settings, spark: SparkSession, context: FullCheckContext) -> None:
    """Refuse silver that its state cannot vouch for, or whose state moved since the check began.

    The check reads silver's tables at their latest versions, so each must be at
    the state's version or past it by commits that keep its rows (compaction,
    VACUUM: ``silver_state.needs_full_refresh``), and bronze must still be the
    tables the state names, at versions still on disk. A refresh stopped part
    way moved some tables: run it to its end first.
    """
    reason = silver_state.needs_full_refresh(settings, spark)
    if reason is not None:
        raise FullCheckRefused(
            f"Silver cannot be checked against a full refresh: {reason}. Run "
            "`lakehouse refresh` first, then check again"
        )
    state = silver_state.load_state(Lakehouse(settings))
    if state is None or state.bronze != context.bronze or state.silver != context.silver:
        raise FullCheckRefused("Silver's state changed after the check began: check again")


def _every_column(table: str) -> Comparison:
    """The live check's comparison of ``table`` (keys, partition) over every silver column.

    Silver's columns are those its dbt comparison names, then the day a
    partitioned table is split by. Silver breaks every tie (3c spec Section 2,
    "Deterministic ties"), so no tied group is let off, and no column is renamed.
    """
    spec = COMPARISONS[table]
    columns = dict(spec.columns)
    if table in PARTITIONS:
        columns[PARTITIONS[table]] = DATE
    return replace(spec, columns=columns, ties=None, renamed={}, omitted=())


def _check_db(settings: Settings, spill: Path) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB for the comparisons, set up as the live check sets up its own."""
    db = duckdb.connect()
    try:
        db.execute("SET TimeZone = 'UTC'")  # timestamps come back as UTC instants
        # No progress bar on standard output, which holds the run record alone.
        db.execute("SET enable_progress_bar = false")
        db.execute(f"SET threads = {DUCKDB_THREADS}")
        db.execute(f"SET memory_limit = '{duckdb_memory(settings)}'")
        spill.mkdir(parents=True, exist_ok=True)
        db.execute(f"SET temp_directory = {_text(spill)}")
        duckdb_delta.load(db)  # installed by `lakehouse setup`; never downloaded here
    except BaseException:
        db.close()
        raise
    return db


def _scope_text(scope: CheckScope) -> str:
    if scope.parks is None and scope.since is None:
        return "every park and day"
    parts = []
    if scope.parks is not None:
        parts.append(f"parks {', '.join(str(park) for park in scope.parks)}")
    if scope.since is not None:
        parts.append(f"days from {scope.since}")
    return " and ".join(parts) + " only (the scratch is built from everything)"
