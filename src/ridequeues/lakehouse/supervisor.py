"""Isolated lakehouse runs: a parent that plans and guards, children that do the work.

Spec Section 2. ``--isolated`` (which ``--live`` implies) splits a writing command
in two halves:

- The **parent** holds the lakehouse's writer lock for the whole run and never
  starts a Java virtual machine (JVM). It plans the run's *units*: each bronze
  day of a busy source, each small source, then each silver table (or, for part
  3c's ``refresh``, the refresh's plan and each of its steps). It prints the
  plan, then runs it in child processes inside a capped job object
  (``isolation.IsolatedChild``), one child at a time.
- A **child** is the same command started with ``--as-child``. It runs the units
  no earlier child of the run finished, in the plan's order, and after each one
  asks the guards (``guards.py``) whether to go on. When available RAM is below
  the reserve it exits with ``guards.PRESSURE_EXIT``; once ``--max-minutes`` have
  passed it stops too. Either way it stops between units, never inside one.

Between children the parent waits while memory is short. It holds no JVM, so the
memory a child held is free again (a paused JVM would keep its heap). It checks
again every 30 seconds and starts the next child once available RAM covers the
cap plus the reserve, waiting at most ``RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES`` in all.
While a child runs, the parent looks for the live service's tested dbt build
every 5 seconds and ends the job at once when one starts. It then waits for the
build to end, as it waits for memory, and the next child redoes the unit that
was cut short.

**The journal.** Units resume exactly: ``_runs/<run_id>.journal`` holds the plan
and every unit a child finished, so the next child skips those. Bronze would
resume through its checkpoints and seals alone, but silver has neither: it is a
full refresh, so without the journal a later child would rebuild every table,
and under steady memory pressure might never get to the end. A later child
builds the remaining silver tables on the ones an earlier child wrote. That is
consistent because units run in the plan's order, bronze first: once a silver
table is finished, no bronze unit is left to change bronze. The plan is fixed
when the run starts, so ``--max-days`` and the printed plan still hold after a
restart. The journal holds one JSON object per line and has one writer at a
time: the parent before the first child, then each child while it runs.

**Handing over.** The live check (``check --against-warehouse``, ``livecheck.py``)
builds silver in Spark, then compares it with the warehouse in DuckDB. PySpark
never stops its JVM, which keeps its grown heap, so DuckDB inside the same capped
job would get only what the JVM left. So a child stops before the first
comparison unit (``FRESH_CHILD``) and the parent starts a new child for the rest,
which never starts Spark.

This is not the live service's supervisor (``service.py``), which keeps the
service's own workers running.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import psutil

from ridequeues.config import Settings, bytes_from
from ridequeues.lakehouse import guards
from ridequeues.lakehouse.isolation import IsolatedChild, Limits
from ridequeues.lakehouse.layout import OWNER_FILE, Lakehouse, RunRecord

if TYPE_CHECKING:
    from ridequeues.lakehouse.bronze import QueryResult
    from ridequeues.lakehouse.refresh import StepResult
    from ridequeues.lakehouse.silver import TableResult

LOGGER = logging.getLogger(__name__)

# The commands that can run isolated: they write bronze or silver, a unit at a time.
COMMANDS = ("bronze", "silver", "run", "refresh")
# The layer of an incremental refresh's units (part 3c): its plan, then each of its steps.
REFRESH = "refresh"
POLL_SECONDS = 5.0  # how often the parent looks for a tested build while a child runs
SAMPLE_SECONDS = 1.0  # how often it samples the child's working set meanwhile
WAIT_SECONDS = 30.0  # how often it checks memory again while it waits
RUN_ID = re.compile(r"\d{8}T\d{6}Z-[0-9a-f]{8}")  # as RunRecord.start makes them
MANIFEST = Path("compacted") / "manifest.sqlite"  # compaction's manifest, under the dataset
# Raw files per dataset and day, as compaction recorded them (paths are raw-relative).
FILES_BY_DAY = """
    SELECT dataset, substr(path, instr(path, '/dt=') + 4, 10) AS day, count(*) AS files
    FROM source_files
    WHERE instr(path, '/dt=') > 0
    GROUP BY dataset, day
"""
# The layers whose units a child runs only when it started with them: the live
# check's comparisons, in DuckDB, which a child holding a JVM would starve.
FRESH_CHILD = frozenset({"compare"})
HANDOVER = "handover"  # a child's stop before such a unit; the parent starts the next child
# Why an isolated run stopped a child, or stopped before its plan was done.
STOPS = {
    "memory_pressure": "a child stopped between units: available RAM fell below the reserve",
    "tested_build": "the job was ended: the live service's tested dbt build started",
    "max_minutes": "--max-minutes passed, so no new unit started",
    "pause_limit": "no child could start within the pause limit",
}


class Unit(NamedTuple):
    """One step of an isolated run: a bronze query, or a silver table.

    A bronze query is one day of a busy source, or a small source (``day`` None).
    """

    layer: str  # "bronze" or "silver"
    table: str
    day: date | None = None

    def to_json(self) -> list[Any]:
        return [self.layer, self.table, None if self.day is None else self.day.isoformat()]

    @classmethod
    def from_json(cls, data: Sequence[Any]) -> Unit:
        layer, table, day = data
        return cls(str(layer), str(table), None if day is None else date.fromisoformat(day))


def plan(
    settings: Settings,
    command: str,
    *,
    tables: Sequence[str] | None = None,
    since: date | None = None,
    until: date | None = None,
    max_days: int | None = None,
    reopen: Iterable[date] = (),
    full: bool = False,
) -> list[Unit]:
    """The units an isolated ``command`` runs, in order: bronze's queries, then silver's.

    Silver's are its six tables, except for ``refresh`` without ``full`` (part 3c):
    the refresh's plan, then each of its steps (``refresh.STEPS``). Whether a refresh
    is incremental is known only once a child has looked at silver's state, so a
    refresh that turns out to be a full one writes its tables as units of their own
    (``Unit("silver", table)``, outside the plan) and then finishes the refresh's.
    Reads folder names and seal markers only (``bronze.plan_queries``).
    """
    from ridequeues.lakehouse.bronze import plan_queries
    from ridequeues.lakehouse.refresh import UNITS
    from ridequeues.lakehouse.silver import TABLES

    if command not in COMMANDS:
        raise ValueError(f"lakehouse {command} cannot run isolated")
    units: list[Unit] = []
    if command in ("bronze", "run", "refresh"):
        queries = plan_queries(
            settings, tables=tables, since=since, until=until, max_days=max_days, reopen=reopen
        )
        units.extend(Unit("bronze", table, day) for table, day in queries)
    if command in ("silver", "run") or (command == "refresh" and full):
        units.extend(Unit("silver", table) for table in TABLES)
    elif command == "refresh":
        units.extend(Unit(REFRESH, unit) for unit in UNITS)
    return units


def manifest_files(settings: Settings, units: Sequence[Unit]) -> dict[str, int] | None:
    """Raw files per bronze table for the planned units, as the compaction manifest counts them.

    One short read-only query (``mode=ro``). It never lists a day's files to count
    them (the live raw tree holds millions), and it keeps no read open, which
    would stop the live compaction from checkpointing its write-ahead log. The
    manifest knows only the files compaction has seen, so the newest are missing,
    and it never lists the JSON evidence, which compaction leaves alone: those
    tables get no count. None when there is no manifest, or it cannot be read.
    """
    from ridequeues.lakehouse.sources import SOURCES

    path = settings.data_dir / MANIFEST
    if not path.is_file():
        return None
    try:
        uri = path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            rows = connection.execute(FILES_BY_DAY).fetchall()
    except sqlite3.Error as error:
        LOGGER.warning("Cannot read the compaction manifest %s: %s", path, error)
        return None
    known = {(str(dataset), str(day)): int(files) for dataset, day, files in rows}
    counted: dict[str, int] = {}
    for unit in units:
        if unit.layer != "bronze" or unit.table not in SOURCES:
            continue
        dataset = SOURCES[unit.table].dataset
        if unit.day is None:
            files = sum(count for (name, _), count in known.items() if name == dataset)
        else:
            files = known.get((dataset, unit.day.isoformat()), 0)
        counted[unit.table] = counted.get(unit.table, 0) + files
    return counted


def describe(
    settings: Settings,
    units: Sequence[Unit],
    files: Mapping[str, int] | None,
    deadline: datetime | None,
) -> dict[str, Any]:
    """The run record's ``isolation`` section as the run starts: the limits and the plan."""
    return {
        "memory_limit": settings.lakehouse_memory_limit,
        "ram_reserve": settings.lakehouse_ram_reserve,
        "cpu": settings.lakehouse_cpu,
        "pause_limit_minutes": settings.lakehouse_pause_limit_minutes,
        "deadline": None if deadline is None else deadline.isoformat(),
        "plan": plan_section(units, files),
        "children": [],
        "stops": [],
        "paused_seconds": 0.0,
        "page_file_start_bytes": None,
        "page_file_end_bytes": None,
    }


def plan_section(units: Sequence[Unit], files: Mapping[str, int] | None) -> dict[str, Any]:
    """The ``isolation`` section's ``plan``: the units, bronze's days and files, silver's tables."""
    from ridequeues.lakehouse.maintenance import day_ranges

    days: dict[str, list[date]] = {}
    small: list[str] = []
    for unit in units:
        if unit.layer == "bronze" and unit.day is None:
            small.append(unit.table)
        elif unit.layer == "bronze" and unit.day is not None:
            days.setdefault(unit.table, []).append(unit.day)
    bronze: dict[str, dict[str, Any]] = {}
    for unit in units:
        if unit.layer == "bronze" and unit.table not in bronze:
            planned = "all" if unit.table in small else day_ranges(days[unit.table])
            known = None if files is None else files.get(unit.table)  # None: not counted
            bronze[unit.table] = {"days": planned, "files": known}
    section: dict[str, Any] = {
        "units": len(units),
        "bronze": bronze,
        "silver": [unit.table for unit in units if unit.layer == "silver"],
        "files_from": None if files is None else "compaction manifest",
    }
    # Part 3c's units, listed only by the commands that have them: a refresh's plan
    # and steps, and what a pilot times once silver is built.
    for layer in (REFRESH, "pilot"):
        named = [unit.table for unit in units if unit.layer == layer]
        if named:
            section[layer] = named
    return section


def plan_text(command: str, isolation: Mapping[str, Any]) -> str:
    """The plan as the parent prints it before it starts anything."""
    plan = isolation["plan"]
    lines = [
        f"Isolated lakehouse {command}: {_count(plan['units'], 'unit')}, memory cap "
        f"{isolation['memory_limit']}, RAM reserve {isolation['ram_reserve']}, "
        f"CPU priority {isolation['cpu']}",
        *bronze_lines(plan),
    ]
    if plan["silver"]:
        lines.append(f"  silver: {', '.join(plan['silver'])}")
    if plan.get(REFRESH):
        lines.append(
            f"  silver, refreshed: {', '.join(plan[REFRESH])} (a full refresh instead, when "
            "silver's state cannot be trusted)"
        )
    if plan.get("pilot"):
        lines.append(f"  then timed: {', '.join(plan['pilot'])}")
    if plan["files_from"] is not None:
        lines.append(
            "  File counts are the compaction manifest's: it has not seen the newest files."
        )
    if isolation["deadline"] is not None:
        lines.append(f"  No unit starts after {isolation['deadline']} (--max-minutes).")
    return "\n".join(lines)


def bronze_lines(plan: Mapping[str, Any], indent: str = "  ") -> list[str]:
    """A plan's bronze queries as ``plan_text`` prints them: a line per table."""
    lines = []
    for table, entry in plan["bronze"].items():
        days = entry["days"]
        when = (
            "every day"
            if days == "all"
            else f"{_count(days['count'], 'day')} ({', '.join(days['ranges'])})"
        )
        files = (
            "files not known"
            if entry["files"] is None
            else f"about {_count(entry['files'], 'file')}"
        )
        lines.append(f"{indent}bronze.{table}: {when}, {files}")
    return lines


def child_command(
    settings: Settings, command: str, run_id: str, *, live: bool, against: str = "warehouse"
) -> list[str]:
    """What a child runs: ``command`` on the same dataset, with ``--as-child``.

    Nothing else (``check`` adds ``--against-warehouse``, or with ``against="full"``
    part 3c's ``--against-full``, which names the work): everything a child needs,
    from its units and a check's pinned versions to the deadline of
    ``--max-minutes``, is in the run's journal.
    """
    return [
        sys.executable,
        "-m",
        "ridequeues.cli",
        "--data-dir",
        str(settings.data_dir.absolute()),
        "lakehouse",
        command,
        *([f"--against-{against}"] if command == "check" else []),
        "--live" if live else "--isolated",
        "--as-child",
        run_id,
    ]


@dataclass
class JournalState:
    """What an isolated run's journal holds."""

    plan: list[Unit]
    reopen: list[date]  # the days whose seals the run removes before ingesting them
    deadline: datetime | None  # after it, no unit starts (--max-minutes)
    finished: list[Unit]  # every unit a child finished, in order
    results: list[dict[str, Any]]  # each child's result, in order
    check: dict[str, Any] | None = None  # a live check's pinned version and scope


class Journal:
    """An isolated run's journal, ``_runs/<run_id>.journal``: one JSON object per line.

    The parent writes the plan first; each child adds every unit it finishes and,
    as it ends, its result. It is not ``.json``, so ``lakehouse status`` never
    takes it for a run record.
    """

    def __init__(self, path: Path) -> None:
        self.path = path

    @classmethod
    def of(cls, lakehouse: Lakehouse, run_id: str) -> Journal:
        if not RUN_ID.fullmatch(run_id):
            raise ValueError(f"{run_id!r} is not a lakehouse run id")
        return cls(lakehouse.runs / f"{run_id}.journal")

    def start(
        self,
        units: Sequence[Unit],
        *,
        reopen: Iterable[date],
        deadline: datetime | None,
        check: Mapping[str, Any] | None = None,
    ) -> None:
        """Write the plan: the journal's first line, written once by the parent.

        ``check`` is a live check's context (``livecheck.CheckContext``), which
        every child of the check reads instead of pinning a version again.
        """
        self.path.parent.mkdir(parents=True, exist_ok=True)
        header = {
            "plan": [unit.to_json() for unit in units],
            "reopen": [day.isoformat() for day in sorted(set(reopen))],
            "deadline": None if deadline is None else deadline.isoformat(),
            "check": None if check is None else dict(check),
        }
        with self.path.open("xb") as stream:
            stream.write((json.dumps(header) + "\n").encode("utf-8"))
            stream.flush()
            os.fsync(stream.fileno())

    def finished(self, unit: Unit) -> None:
        self._append({"unit": unit.to_json()})

    def result(self, data: Mapping[str, Any]) -> None:
        self._append({"result": dict(data)})

    def read(self) -> JournalState:
        lines = self.path.read_text(encoding="utf-8").splitlines()
        header = json.loads(lines[0])
        deadline = header["deadline"]
        state = JournalState(
            plan=[Unit.from_json(unit) for unit in header["plan"]],
            reopen=[date.fromisoformat(day) for day in header["reopen"]],
            deadline=None if deadline is None else datetime.fromisoformat(deadline),
            finished=[],
            results=[],
            check=header.get("check"),  # absent from journals of bronze and silver runs
        )
        for line in lines[1:]:
            try:
                entry = json.loads(line)
            except ValueError:  # cut short: its child was ended while writing it
                continue
            if "unit" in entry:
                state.finished.append(Unit.from_json(entry["unit"]))
            elif "result" in entry:
                state.results.append(entry["result"])
        return state

    def _append(self, entry: Mapping[str, Any]) -> None:
        line = (json.dumps(entry, default=str) + "\n").encode("utf-8")
        with self.path.open("r+b") as stream:
            end = stream.seek(0, os.SEEK_END)
            if end:
                stream.seek(end - 1)
                if stream.read(1) != b"\n":  # a line a child that was ended left unfinished
                    line = b"\n" + line
            stream.seek(0, os.SEEK_END)
            stream.write(line)
            stream.flush()
            os.fsync(stream.fileno())


def supervise(
    settings: Settings, record: RunRecord, journal: Journal, command: Sequence[str]
) -> str | None:
    """Run the journal's plan in isolated children, one at a time, filling ``record``.

    Returns why the run stopped before its plan was done (``"max_minutes"`` or
    ``"pause_limit"``), or None when it got to the end, whether or not a unit
    failed (the record's errors say). A child that hands over (``HANDOVER``) is
    followed by the next, and no stop is recorded. Each child's exit code,
    outcome, units and peak memory, and each guard stop, go into
    ``record.isolation``; the counts, timings and errors each child reports as it
    ends go into the record's own.
    A child the parent ended for a tested build reports nothing (``reported``
    is false): the units it finished are in the journal, and their rows in the
    tables, but not in the record's counts.
    """
    from ridequeues.lakehouse.spark import classify

    isolation = record.isolation
    if isolation is None:
        raise ValueError("An isolated run's record needs its isolation section (describe)")
    cap = bytes_from(settings.lakehouse_memory_limit)
    limits = Limits(memory_bytes=cap, cpu=settings.lakehouse_cpu)
    budget = settings.lakehouse_pause_limit_minutes * 60.0
    isolation["page_file_start_bytes"] = guards.page_file_used()
    try:
        state = journal.read()
        while True:
            if not _remaining(state):
                return None
            room = _wait_for_room(settings, isolation, budget, state.deadline)
            if room.stop is not None:
                _stop(isolation, room.stop, room.detail)
                return room.stop
            before = state
            entry, cut_short = _run_child(settings, command, limits, room.available)
            state = journal.read()
            results = state.results[len(before.results) :]
            for result in results:
                _merge(record, result)
            stopped = results[-1].get("stopped") if results else None
            code = entry["exit_code"]
            outcome = classify(entry["peak_job_memory_bytes"], cap, code)
            if outcome != "memory cap reached":
                if cut_short:
                    outcome = "stopped: tested dbt build"
                elif code == guards.PRESSURE_EXIT:
                    outcome = "stopped: memory pressure"
                elif code == 0 and stopped == "max_minutes":
                    outcome = "stopped: max minutes"
                elif code == 0 and stopped == HANDOVER:
                    outcome = "handed over"
            entry["outcome"] = outcome
            entry["units"] = len(state.finished) - len(before.finished)
            entry["reported"] = bool(results)
            isolation["children"].append(entry)
            LOGGER.info("Isolated child ended: exit code %s, %s", code, outcome)
            if cut_short:
                _stop(isolation, "tested_build")
            elif code == guards.PRESSURE_EXIT:
                _stop(isolation, "memory_pressure")
            elif code == 0 and stopped == "max_minutes":
                _stop(isolation, "max_minutes")
                return "max_minutes"
            elif code == 0 and stopped == HANDOVER:
                pass  # no stop: the next child takes the units that need a fresh process
            else:
                left = len(_remaining(state))
                if code != 0 and not any(result.get("errors") for result in results):
                    error = f"The child exited with code {code} ({outcome})"
                    record.errors.append({"step": "child", "exit_code": code, "error": error})
                elif code == 0 and left:
                    error = f"The child exited with code 0 but left {_count(left, 'unit')}"
                    record.errors.append({"step": "child", "exit_code": code, "error": error})
                return None
            record.save()  # so `lakehouse status` shows the run's progress
    finally:
        isolation["page_file_end_bytes"] = guards.page_file_used()


class Child:
    """The child half of an isolated run (``--as-child``): the units left, and when to stop."""

    def __init__(self, settings: Settings, journal: Journal, state: JournalState) -> None:
        self.settings = settings
        self.journal = journal
        self.plan = state.plan
        self.reopen = state.reopen
        self.deadline = state.deadline
        self.check = state.check  # a live check's context, from the parent
        self.units = 0  # the units this child finished
        # "memory_pressure", "max_minutes" or HANDOVER once it stops early
        self.stopped: str | None = None
        self._finished = set(state.finished)

    @classmethod
    def open(cls, settings: Settings, run_id: str) -> Child:
        """Join isolated run ``run_id``; its parent, an ancestor of this process, holds the lock."""
        lakehouse = Lakehouse(settings)
        journal = Journal.of(lakehouse, run_id)
        _require_parent_lock(lakehouse)
        return cls(settings, journal, journal.read())

    @property
    def remaining(self) -> list[Unit]:
        """The plan's units no child of the run has finished, in order."""
        return [unit for unit in self.plan if unit not in self._finished]

    def bronze_queries(self) -> list[tuple[str, date | None]]:
        """The remaining bronze units, as ``bronze.run_bronze`` takes them."""
        return [(unit.table, unit.day) for unit in self.remaining if unit.layer == "bronze"]

    def silver_written(self) -> set[str]:
        """The silver tables an earlier child of the run wrote."""
        return {unit.table for unit in self._finished if unit.layer == "silver"}

    def silver_left(self) -> bool:
        return any(unit.layer == "silver" for unit in self.remaining)

    def done(self, unit: Unit) -> bool:
        """Record ``unit`` as finished; True when the child must stop before the next one.

        Besides the guards, a child hands over (``HANDOVER``) before the first
        unit of a ``FRESH_CHILD`` layer that it did not start with.
        """
        self.journal.finished(unit)
        self._finished.add(unit)
        self.units += 1
        if not self.remaining:
            return False
        if self.must_stop():
            return True
        if self.remaining[0].layer in FRESH_CHILD and unit.layer not in FRESH_CHILD:
            self.stopped = HANDOVER
        return self.stopped is not None

    def must_stop(self) -> bool:
        """Whether the guards, or ``--max-minutes``, say stop now; sets ``stopped`` if so.

        ``done`` asks after each unit. A unit made of steps of its own asks between
        them too: part 3c's refresh finishes an earlier run's plan inside its
        ``plan`` unit (``cli._refresh_silver``).
        """
        if guards.pressure(self.settings):
            self.stopped = "memory_pressure"
        elif _past(self.deadline):
            self.stopped = "max_minutes"
        return self.stopped is not None

    def skipped(self, units: Iterable[Unit]) -> None:
        """Record units as finished that need no work, with no guard to look at between them.

        An isolated refresh that finds nothing to do, or that turned out to be a full
        refresh, has no work left for its plan's steps (part 3c).
        """
        for unit in units:
            self.journal.finished(unit)
            self._finished.add(unit)

    def after_query(self, query: QueryResult) -> bool:
        """``bronze.run_bronze``'s ``between_units``."""
        return self.done(Unit("bronze", query.table, query.day))

    def after_table(self, table: TableResult) -> bool:
        """``silver.run_silver``'s ``between_units``."""
        return self.done(Unit("silver", table.table))

    def after_step(self, step: StepResult) -> bool:
        """``refresh.apply_plan``'s ``between_units``."""
        return self.done(Unit(REFRESH, step.step))

    def finish(self, record: RunRecord) -> None:
        """Hand the parent this child's result, through the journal."""
        self.journal.result(
            {
                "units": self.units,
                "stopped": self.stopped,
                "counts": record.counts,
                "timings": record.timings,
                "errors": record.errors,
                "peak_rss_bytes": record.peak_rss_bytes,
            }
        )

    def exit_code(self, record: RunRecord) -> int:
        """``guards.PRESSURE_EXIT`` when memory stopped it; otherwise 1 if a unit failed, or 0."""
        if self.stopped == "memory_pressure":
            return guards.PRESSURE_EXIT
        return 1 if record.errors else 0


def wait_for_room(
    settings: Settings, isolation: dict[str, Any], deadline: datetime | None
) -> str | None:
    """Wait as the parent waits before a child, for work the parent does itself.

    Until available RAM covers the cap plus the reserve and no tested build
    runs, within what is left of the pause limit (the waits share it with the
    children's). Returns why the run must stop instead (``"max_minutes"`` or
    ``"pause_limit"``, recorded as a stop), or None.
    """
    budget = settings.lakehouse_pause_limit_minutes * 60.0
    room = _wait_for_room(settings, isolation, budget, deadline)
    if room.stop is not None:
        _stop(isolation, room.stop, room.detail)
    return room.stop


@dataclass(frozen=True)
class _Room:
    """Whether a child may start: the reading that allowed it, or why none may."""

    available: int | None = None
    stop: str | None = None
    detail: str | None = None


def _wait_for_room(
    settings: Settings, isolation: dict[str, Any], budget: float, deadline: datetime | None
) -> _Room:
    """Wait until a child may start, at most until the pause limit is spent.

    None starts once the deadline of ``--max-minutes`` has passed.
    """
    needed = guards.start_threshold(settings)
    while True:
        if _past(deadline):
            return _Room(stop="max_minutes")
        building = guards.tested_build_running(settings)
        available = guards.available_memory()
        if not building and available >= needed:
            return _Room(available=available)
        spent = float(isolation["paused_seconds"])
        if spent >= budget:
            why = (
                "a tested dbt build is still running"
                if building
                else f"{available // 2**20:,} MB of RAM is available and a child needs "
                f"{needed // 2**20:,} MB (the cap plus the reserve)"
            )
            return _Room(stop="pause_limit", detail=f"{STOPS['pause_limit']}: {why}")
        step = min(WAIT_SECONDS, budget - spent)
        LOGGER.info("Isolated run waiting %.0f s: %s", step, "dbt build" if building else "memory")
        started = time.monotonic()
        time.sleep(step)
        isolation["paused_seconds"] = round(spent + time.monotonic() - started, 3)


def _run_child(
    settings: Settings, command: Sequence[str], limits: Limits, available: int | None
) -> tuple[dict[str, Any], bool]:
    """Run one child to its end, or end it when a tested build starts; return its entry."""
    entry: dict[str, Any] = {"started_at": _now().isoformat(), "available_bytes": available}
    started = time.monotonic()
    peak = 0
    cut_short = False
    with IsolatedChild.start(command, limits, stdout=_children_stdout()) as child:
        LOGGER.info("Isolated child started (its gate is process %d)", child.pid)
        checked = time.monotonic()
        while True:
            peak = max(peak, guards.working_set(child.pids()))
            try:
                code = child.wait(timeout=SAMPLE_SECONDS)
                break
            except subprocess.TimeoutExpired:
                pass
            if time.monotonic() - checked >= POLL_SECONDS:
                checked = time.monotonic()
                if guards.tested_build_running(settings):
                    LOGGER.warning("A tested dbt build started, so the isolated child is ended")
                    child.terminate()
                    cut_short = True
                    code = child.wait(timeout=30)
                    break
    entry.update(
        seconds=round(time.monotonic() - started, 3),
        exit_code=code,
        peak_job_memory_bytes=child.peak_job_memory(),
        peak_working_set_bytes=peak,
    )
    return entry, cut_short


def _children_stdout() -> int:
    """Where a child's standard output goes: this process's standard error.

    The parent's standard output holds the run record alone, and a child's tree
    can print there: HotSpot's fatal-error banner when a JVM dies at its start,
    for one. Without a standard error (a process started with none), nowhere.
    """
    try:
        os.fstat(2)
    except OSError:
        return subprocess.DEVNULL
    return 2


def _remaining(state: JournalState) -> list[Unit]:
    finished = set(state.finished)
    return [unit for unit in state.plan if unit not in finished]


def _stop(isolation: dict[str, Any], reason: str, detail: str | None = None) -> None:
    stop = {"at": _now().isoformat(), "reason": reason, "detail": detail or STOPS[reason]}
    isolation["stops"].append(stop)
    LOGGER.warning("Isolated run: %s", stop["detail"])


def _merge(record: RunRecord, result: Mapping[str, Any]) -> None:
    """Add one child's counts, timings, errors and peak memory to the run's record."""
    _add_counts(record.counts, result.get("counts") or {})
    for name, seconds in (result.get("timings") or {}).items():
        record.timings[name] = round(record.timings.get(name, 0.0) + float(seconds), 3)
    record.errors.extend(result.get("errors") or [])
    peak = result.get("peak_rss_bytes")
    if peak is not None:
        record.peak_rss_bytes = max(record.peak_rss_bytes or 0, int(peak))


def _add_counts(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    """Merge one child's counts: numbers add up, lists join, mappings merge.

    A silver table's entry (its version and rows) is replaced instead: one child
    writes each table, and a version is no count.
    """
    for key, value in source.items():
        current = target.get(key)
        if key == "silver" and isinstance(current, dict) and isinstance(value, dict):
            current.update(copy.deepcopy(value))
        elif isinstance(current, dict) and isinstance(value, dict):
            _add_counts(current, value)
        elif isinstance(current, list) and isinstance(value, list):
            current.extend(copy.deepcopy(value))
        elif _number(current) and _number(value):
            target[key] = current + value
        else:
            target[key] = copy.deepcopy(value)


def _number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _require_parent_lock(lakehouse: Lakehouse) -> None:
    """Refuse to run as a child unless the writer lock's holder is this process's ancestor.

    ``--as-child`` takes no lock, because the parent holds it for the whole run;
    started by hand it would be a second writer, which corrupts checkpoints.
    """
    try:
        holder = json.loads((lakehouse.root / OWNER_FILE).read_text(encoding="utf-8"))["pid"]
        ancestors = {process.pid for process in psutil.Process().parents()}
    except (OSError, ValueError, KeyError, TypeError, psutil.Error):
        holder, ancestors = None, set()
    if holder not in ancestors:
        raise RuntimeError(
            "--as-child is for the child an isolated run's parent starts while it holds the "
            "lakehouse's writer lock; run the command with --isolated or --live instead"
        )


def _past(deadline: datetime | None) -> bool:
    return deadline is not None and _now() >= deadline


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def _now() -> datetime:
    return datetime.now(UTC)
