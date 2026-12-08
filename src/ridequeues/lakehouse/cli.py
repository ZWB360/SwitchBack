"""The ``ridequeues lakehouse`` commands.

``ridequeues/cli.py`` only registers this parser and dispatches to :func:`run`, so
every lakehouse command lives here. Commands import Spark inside their own code,
never at module level: ``ridequeues --help`` must work without the spark extra.
The other lakehouse modules are imported inside functions too, because the main
parser is built for every ``ridequeues`` command, and pyarrow alone takes about
half a second to import.

Every command but ``setup`` refuses a dataset without ``demo.json`` (exit 1),
because the default dataset is the live one: ``RQ_DATA_DIR`` or ``data/live``
(spec decision D21). The only way past that is ``--live`` (``bronze``,
``silver``, ``run``, ``refresh``, ``pilot``, ``check --against-warehouse`` and
``check --against-full``; spec decision E11), which also needs the module 2
follow-ups (PR #6) merged into the checkout it runs from (the service must also
run them: restart it after the merge).

A command that writes (``bronze``, ``silver``, ``run``, ``refresh``, ``maintain``,
``reset``, ``check --against-warehouse``, which brings bronze up to date first,
writes its own ``lakehouse-check/`` folder and must not see bronze change under it
otherwise, ``check --against-full``, which builds a scratch silver in its own
``lakehouse-full/`` and must not see silver change under it, and ``pilot``,
whose lakehouse is its own ``lakehouse-pilot/``) first takes the lakehouse's
writer lock, without
waiting: when another command holds it, it prints who and exits with code 2.
Then it starts Spark if it needs it, saves a run record in ``_runs/`` (timings,
counts, errors, and the peak memory of the Spark process tree), prints the
record as JSON and exits with 1 if it recorded an error, 0 if not. ``status``,
plain ``check`` and ``reset --dry-run`` only read: they take no lock, write no
record, and print a JSON report.

``bronze``, ``silver``, ``run``, ``refresh``, ``pilot`` and both comparisons of
``check`` can run *isolated* (``--isolated``, which ``--live`` always implies):
this process becomes the parent, which prints the run's plan to stderr and runs
the work in capped, low-priority child processes that the guards stop and restart
(``supervisor.py``). It exits with 3 when a guard or ``--max-minutes`` stopped
the run before its plan was done; run it again to go on (a check and a pilot
start over). ``check --against-warehouse`` (``livecheck.py``) puts its report in
the run record's ``counts.check`` and a summary on stderr; it exits with 1 when
silver differs from the warehouse. ``check --against-full`` (``refresh.py``) does
the same against a scratch full refresh of bronze. ``refresh`` (part 3c) lands
bronze's new files, then brings silver up to date incrementally, or rebuilds it
(``--full``, or when silver's state cannot be trusted); ``counts.refresh`` says
which it chose and why, and what each step did. ``pilot`` (``pilot.py``) puts
what it measured in ``counts.pilot`` and a summary on stderr.

Standard output holds that JSON only, with one exception: when ``maintain``'s
``VACUUM`` deletes files, Delta, inside the JVM, prints a line such as "Deleted 3
files and directories in a total of 2 directories." before it. The run record in
``_runs/`` is always clean JSON.
"""

from __future__ import annotations

import argparse
import atexit
import contextlib
import importlib.util
import json
import logging
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from datetime import date, timedelta
from importlib import metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psutil

from ridequeues.config import Settings
from ridequeues.lakehouse import jars
from ridequeues.lakehouse.layout import (
    DEMO_MARKER,
    LAYERS,
    Lakehouse,
    LakehouseBusy,
    RunRecord,
    writer_lock,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ridequeues.lakehouse.livecheck import CheckScope
    from ridequeues.lakehouse.refresh import Decision, RefreshPlan, RefreshReport, StepResult
    from ridequeues.lakehouse.silver import SilverReport
    from ridequeues.lakehouse.supervisor import Child, Unit

LOGGER = logging.getLogger(__name__)
JAVA_TIMEOUT_SECONDS = 30
# How often a run samples the Spark process tree's memory.
SAMPLE_SECONDS = 2.0
EXIT_FAILED = 1
EXIT_BUSY = 2
EXIT_STOPPED = 3  # an isolated run stopped before its plan was done; run it again to go on
# One of the module 2 follow-ups (PR #6), which a live run needs merged here.
MODULE_2_FOLLOW_UPS = "ridequeues.atomic_files"


def add_parser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register ``lakehouse`` with its own required subcommand."""
    lakehouse = sub.add_parser("lakehouse", help="Build Delta Lake tables from raw with PySpark")
    commands = lakehouse.add_subparsers(dest="lakehouse_command", required=True)
    commands.add_parser(
        "setup",
        help="Download the pinned Delta jars and DuckDB's delta extension; print the versions",
    )
    bronze = commands.add_parser(
        "bronze", help="Land every raw file that is not in bronze yet, exactly once"
    )
    bronze.add_argument(
        "--dataset",
        action="append",
        metavar="NAME",
        help="Only this raw dataset; repeat for more (default: all nine; the two folders of JSON "
        "evidence, evidence and enrichment_evidence, land only when named)",
    )
    bronze.add_argument(
        "--since", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Skip days before this one"
    )
    bronze.add_argument(
        "--until", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Skip days after this one"
    )
    bronze.add_argument(
        "--max-days",
        type=_at_least_one,
        metavar="N",
        help="At most N days of each busy dataset, oldest first, to bound a backfill",
    )
    bronze.add_argument(
        "--reopen",
        action="append",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Remove this day's seal first, so files that landed late are ingested; repeatable",
    )
    _add_isolation_options(bronze)
    silver = commands.add_parser("silver", help="Rebuild the six silver tables from bronze")
    _add_isolation_options(silver)
    run = commands.add_parser("run", help="Bronze for every dataset, then silver")
    _add_isolation_options(run)
    refresh = commands.add_parser(
        "refresh",
        help="Bronze for every dataset, then silver brought up to date incrementally: only "
        "the rows bronze's new rows change, ending with exactly what a full refresh builds",
    )
    refresh.add_argument(
        "--full",
        action="store_true",
        help="Rebuild silver from all of bronze instead, as `run` does (a refresh does that "
        "anyway when silver's state cannot be trusted)",
    )
    _add_isolation_options(refresh)
    pilot = commands.add_parser(
        "pilot",
        help="Before a backfill: time one sealed day of each busy dataset, the small ones and "
        "silver in a scratch lakehouse (lakehouse-pilot/), and extrapolate; then time one full "
        "ride_versions build and incremental refreshes after 5 and 60 minutes of synthetic polls",
    )
    pilot.add_argument(
        "--day",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Measure this day of each busy dataset (default: each one's newest sealed day)",
    )
    _add_isolation_options(pilot)
    commands.add_parser(
        "status",
        help="Per table: version, rows, bytes, bytes VACUUM would delete; sealed days; last run",
    )
    check = commands.add_parser(
        "check",
        help="Check bronze against raw and its seals, silver's keys, and DuckDB reads; or, "
        "with --against-warehouse, silver against the published warehouse; or, with "
        "--against-full, silver against a scratch full refresh",
    )
    check.add_argument(
        "--against-warehouse",
        action="store_true",
        help="Build silver from exactly the raw files the published warehouse version loaded, "
        "then compare it with that version, partition by partition",
    )
    check.add_argument(
        "--against-full",
        action="store_true",
        help="Build silver anew from bronze at the versions silver's state records (a scratch "
        "full refresh, in lakehouse-full/), then compare silver's own tables with it, "
        "partition by partition: incremental refreshes must have left exactly the same rows",
    )
    check.add_argument(
        "--parks",
        nargs="+",
        type=_at_least_one,
        metavar="ID",
        help="With --against-warehouse or --against-full: compare only these parks' rows "
        "(silver is still built from every park)",
    )
    check.add_argument(
        "--since",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="With --against-warehouse or --against-full: compare only the partitions from "
        "this day on (silver is still built from every day)",
    )
    _add_isolation_options(check)
    commands.add_parser(
        "maintain", help="OPTIMIZE each newly sealed day once, then VACUUM (7-day retention)"
    )
    reset = commands.add_parser(
        "reset", help="Remove tables together with their checkpoints and seals"
    )
    reset.add_argument(
        "--layer",
        required=True,
        choices=LAYERS,
        help=(
            "bronze: tables with their checkpoints and seals; silver: the tables and the "
            "release. Either also removes silver's state, so the next refresh is a full one"
        ),
    )
    reset.add_argument(
        "--dataset",
        action="append",
        metavar="NAME",
        help="Only this table of the layer; repeat for more (default: every one). The two "
        "evidence folders share their bronze tables, so they reset together",
    )
    reset.add_argument("--dry-run", action="store_true", help="List what would go; change nothing")


def _add_isolation_options(parser: argparse.ArgumentParser) -> None:
    """The options of a command that can run isolated: bronze, silver, run, refresh, pilot, check."""
    parser.add_argument(
        "--live",
        action="store_true",
        help="Run on a dataset without demo.json, such as the live one: always isolated "
        "and guarded; needs the module 2 follow-ups (PR #6) merged, and the service "
        "restarted with them",
    )
    parser.add_argument(
        "--isolated",
        action="store_true",
        help="Do the work in child processes with a memory cap and low priorities, stopped "
        "and restarted by the memory and dbt-build guards",
    )
    parser.add_argument(
        "--max-minutes",
        type=_at_least_zero,
        metavar="N",
        help="With --isolated or --live: start no new unit (a bronze day, a silver table, "
        "a comparison) after N minutes",
    )
    # The parent's child: it holds no lock and reads its units from the run's journal.
    parser.add_argument("--as-child", metavar="RUN_ID", help=argparse.SUPPRESS)


def run(args: argparse.Namespace, settings: Settings) -> int:
    """Run one ``lakehouse`` subcommand and return its exit code."""
    command = args.lakehouse_command
    if command == "setup":
        return _setup(settings)
    against_warehouse = command == "check" and bool(args.against_warehouse)
    against_full = command == "check" and bool(args.against_full)
    if against_warehouse and against_full:
        raise ValueError(
            "lakehouse check compares silver with one thing at a time: give --against-warehouse "
            "or --against-full, not both"
        )
    if command == "check" and not (against_warehouse or against_full):
        _refuse_comparison_options(args)
    live = bool(getattr(args, "live", False))
    isolated = live or bool(getattr(args, "isolated", False))
    if getattr(args, "max_minutes", None) is not None and not isolated:
        raise ValueError("--max-minutes bounds an isolated run: add --isolated (or --live)")
    if live:
        _require_module_2(settings)
    else:
        _require_demo(settings)
    if command == "status":
        from ridequeues.lakehouse import maintenance

        _print(maintenance.status(settings, _spark(settings)))
        return 0
    if command == "check" and not (against_warehouse or against_full):
        from ridequeues.lakehouse import maintenance

        report = maintenance.check(settings, _spark(settings))
        _print(report.to_json())
        return 0 if report.ok else EXIT_FAILED
    if command in {"bronze", "reset"}:
        from ridequeues.lakehouse import maintenance

        # Checked before taking the lock, so a misspelt name starts nothing.
        if command == "bronze":
            args.tables = maintenance.bronze_tables(args.dataset)
        else:
            args.tables = maintenance.layer_tables(args.layer, args.dataset)
        if command == "reset" and args.dry_run:
            return _reset_dry_run(settings, args)
    if command == "pilot":
        settings = _pilot_settings(settings, args)
    work = {
        "bronze": _bronze,
        "silver": _silver,
        "run": _bronze_then_silver,
        "refresh": _refresh,
        "pilot": _pilot,
        "maintain": _maintain,
        "reset": _reset,
        "check": _against_full if against_full else _against_warehouse,
    }.get(command)
    if work is None:
        raise ValueError(f"Unknown lakehouse command: {command}")
    if getattr(args, "as_child", None) is not None:
        return _child(settings, args, work)
    if isolated:
        return _write(settings, args, _supervised)
    return _write(settings, args, work)


def _refuse_comparison_options(args: argparse.Namespace) -> None:
    """Plain ``check`` takes none of the live check's options.

    It lists every raw day folder it checks, so it never runs on live data, and
    it has no units to run in a child.
    """
    given = [
        option
        for option, value in (
            ("--parks", args.parks),
            ("--since", args.since),
            ("--live", args.live or None),
            ("--isolated", args.isolated or None),
            ("--max-minutes", args.max_minutes),
            ("--as-child", args.as_child),
        )
        if value is not None
    ]
    if given:
        raise ValueError(
            f"lakehouse check takes {', '.join(given)} only with --against-warehouse or "
            "--against-full: without them, check lists raw folders, which it never does on "
            "live data or in a child"
        )


def _require_demo(settings: Settings) -> None:
    """Refuse a dataset that is not a demo without ``--live``: it may be the live one.

    The marker is the dataset's own: ``ridequeues demo`` writes ``demo.json`` and
    the live collector refuses a dataset that has one. A setting such as
    ``RQ_IS_DEMO`` does not count, as it says nothing about the folder.
    """
    if not (settings.data_dir / DEMO_MARKER).is_file():
        folder = settings.data_dir.resolve().as_posix()
        raise ValueError(
            f"{folder} has no {DEMO_MARKER}, so it may be the live dataset (without --data-dir "
            "a command uses RQ_DATA_DIR or data/live). Pass --data-dir with a demo dataset, "
            "such as data/demo, which `ridequeues demo` creates, or run bronze, silver, run, "
            "refresh, pilot, check --against-warehouse or check --against-full with --live, "
            "which isolates and guards the run"
        )


def _require_module_2(settings: Settings) -> None:
    """Refuse ``--live`` until the module 2 follow-ups (PR #6) are in this checkout.

    A live run reads the warehouse's ``current.json`` once (the live check, spec
    Section 5), and with those follow-ups the publisher retries when a reader
    holds it instead of failing its publish. The spec asks for them deployed;
    this can tell only that they are merged into the checkout the command runs
    from (their module), not that the running service was restarted with them,
    which the operator's checklist asks for first.
    """
    if importlib.util.find_spec(MODULE_2_FOLLOW_UPS) is None:
        folder = settings.data_dir.resolve().as_posix()
        raise ValueError(
            f"--live runs need the module 2 follow-ups (PR #6) merged, and the service "
            f"restarted with them, first; this checkout has no {MODULE_2_FOLLOW_UPS}, so "
            f"nothing was run on {folder}"
        )


class PeakMemory:
    """The peak memory of a process and its descendants together, sampled in the background.

    Memory here is the resident set size (RSS; on Windows the *working set*): the
    physical memory a process holds. For Spark that is the Java virtual machine,
    whose heap is capped by ``RQ_SPARK_DRIVER_MEMORY`` but which also uses memory
    outside the heap, plus any Python worker processes it starts. A daemon
    thread samples every ``interval`` seconds, so a spike shorter than that can
    be missed; ``peak`` is the largest sample, ``samples`` how many were taken.
    """

    def __init__(self, pid: int, interval: float = SAMPLE_SECONDS) -> None:
        self.pid = pid
        self.interval = interval
        self.peak = 0
        self.samples = 0
        self._stop = threading.Event()
        # A daemon thread never keeps the process alive after the command ends.
        self._thread = threading.Thread(
            target=self._sample_until_stopped, name=f"peak-memory-{pid}", daemon=True
        )

    def __enter__(self) -> PeakMemory:
        return self.start()

    def __exit__(self, *exc_info: object) -> None:
        self.stop()

    def start(self) -> PeakMemory:
        self.sample()
        self._thread.start()
        return self

    def stop(self) -> int:
        """Stop sampling, take a last sample, and return the peak in bytes."""
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()
        self.sample()
        return self.peak

    def sample(self) -> None:
        self.peak = max(self.peak, tree_rss(self.pid))
        self.samples += 1

    def _sample_until_stopped(self) -> None:
        while not self._stop.wait(self.interval):
            self.sample()


def tree_rss(pid: int) -> int:
    """The resident memory of a process and all its descendants, in bytes; 0 once it ended."""
    try:
        root = psutil.Process(pid)
        processes = [root, *root.children(recursive=True)]
    except psutil.Error:
        return 0
    total = 0
    for process in processes:
        with contextlib.suppress(psutil.Error):  # it ended between listing and reading
            total += process.memory_info().rss
    return total


class _Run:
    """One writing command's run: its record, and Spark, started when first needed.

    In an isolated run's child, ``child`` holds the units to run and decides when
    to stop; its Spark is sized for the child's capped job.
    """

    def __init__(self, settings: Settings, record: RunRecord, child: Child | None = None) -> None:
        self.settings = settings
        self.record = record
        self.child = child
        self.stopped: str | None = None  # why an isolated run stopped before its plan was done
        self._spark: SparkSession | None = None
        self._memory: PeakMemory | None = None

    def spark(self) -> SparkSession:
        """This process's Spark session; the first call starts it and its memory sampling."""
        if self._spark is None:
            from ridequeues.lakehouse.spark import jvm_pid

            self._spark = _spark(self.settings, child=self.child is not None)
            self._memory = PeakMemory(jvm_pid(self._spark)).start()
        return self._spark

    @property
    def started(self) -> bool:
        """Whether this run has started Spark."""
        return self._spark is not None

    def close(self) -> None:
        """Stop the memory sampling and record its peak; a second call changes nothing.

        A pilot closes its run before it reports, which quotes the peak.
        """
        if self._memory is not None:
            self.record.peak_rss_bytes = self._memory.stop()
            self._memory = None


def _write(
    settings: Settings, args: argparse.Namespace, work: Callable[[_Run, argparse.Namespace], None]
) -> int:
    """Run a writing command under the writer lock, with a run record; return its exit code."""
    from ridequeues.lakehouse.bronze import _describe

    command = args.lakehouse_command
    lakehouse = Lakehouse(settings)
    try:
        with writer_lock(lakehouse, command):
            record = RunRecord.start(lakehouse, command, _arguments(args))
            record.save()  # a run that dies leaves a record that says "running"
            current = _Run(settings, record)
            outcome = "interrupted"  # unless the work returns or raises an Exception
            try:
                work(current, args)
                outcome = (
                    "failed" if record.errors else "stopped" if current.stopped else "succeeded"
                )
            except Exception as error:
                LOGGER.exception("Lakehouse %s failed", command)
                record.errors.append({"step": command, "error": _describe(error)})
                outcome = "failed"
            finally:
                current.close()
                record.finish(outcome)
                record.save()
    except LakehouseBusy as busy:
        print(busy, file=sys.stderr)
        return EXIT_BUSY
    _print(record.to_json())
    return {"succeeded": 0, "stopped": EXIT_STOPPED}.get(record.status, EXIT_FAILED)


def _supervised(run: _Run, args: argparse.Namespace) -> None:
    """An isolated run's parent: plan the units, print the plan, run it in children.

    It holds the writer lock (``_write`` took it) and never starts Spark. A live
    check's parent also pins the warehouse version and selects its inputs first
    (``livecheck.supervise_check``); a pilot's empties its scratch lakehouse
    first and reports what its children measured (``_pilot``).
    """
    from ridequeues.lakehouse import supervisor

    command = args.lakehouse_command
    if command == "check" and args.against_full:
        from ridequeues.lakehouse import refresh

        run.stopped = refresh.supervise_full_check(
            run.settings, run.record, _scope(args), max_minutes=args.max_minutes, live=args.live
        )
        return
    if command == "check":
        from ridequeues.lakehouse import livecheck

        run.stopped = livecheck.supervise_check(
            run.settings, run.record, _scope(args), max_minutes=args.max_minutes, live=args.live
        )
        return
    if command == "pilot":
        _pilot(run, args)
        return
    reopen = getattr(args, "reopen", None) or ()
    units = supervisor.plan(
        run.settings,
        command,
        tables=getattr(args, "tables", None),
        since=getattr(args, "since", None),
        until=getattr(args, "until", None),
        max_days=getattr(args, "max_days", None),
        reopen=reopen,
        full=bool(getattr(args, "full", False)),
    )
    _run_children(run, args, units, reopen=reopen)


def _run_children(
    run: _Run, args: argparse.Namespace, units: Sequence[Unit], *, reopen: Sequence[date] = ()
) -> None:
    """Print the plan of ``units``, write it to the run's journal, and run it in children."""
    from ridequeues.lakehouse import supervisor

    command = args.lakehouse_command
    record = run.record
    deadline = (
        None
        if args.max_minutes is None
        else record.started_at + timedelta(minutes=args.max_minutes)
    )
    files = supervisor.manifest_files(run.settings, units)
    record.isolation = supervisor.describe(run.settings, units, files, deadline)
    print(supervisor.plan_text(command, record.isolation), file=sys.stderr, flush=True)
    journal = supervisor.Journal.of(Lakehouse(run.settings), record.run_id)
    journal.start(units, reopen=reopen, deadline=deadline)
    record.save()
    child = supervisor.child_command(run.settings, command, record.run_id, live=args.live)
    run.stopped = supervisor.supervise(run.settings, record, journal, child)


def _child(
    settings: Settings, args: argparse.Namespace, work: Callable[[_Run, argparse.Namespace], None]
) -> int:
    """An isolated run's child (``--as-child``): its units, then its result in the journal.

    It takes no lock (the parent holds it), saves no run record and prints
    nothing to stdout: the parent's record, printed by the parent, is the run's.
    """
    from ridequeues.lakehouse.supervisor import Child

    command = args.lakehouse_command
    child = Child.open(settings, args.as_child)
    record = RunRecord.start(Lakehouse(settings), command, {})  # what it did, for the parent
    current = _Run(settings, record, child=child)
    try:
        work(current, args)
    except Exception as error:
        from ridequeues.lakehouse.bronze import _describe

        LOGGER.exception("Lakehouse %s child failed", command)
        record.errors.append({"step": command, "error": _describe(error)})
    finally:
        current.close()
        child.finish(record)
    return child.exit_code(record)


def _bronze(run: _Run, args: argparse.Namespace) -> None:
    _ingest(
        run,
        args.tables,
        since=args.since,
        until=args.until,
        max_days=args.max_days,
        reopen=args.reopen or (),
    )


def _bronze_then_silver(run: _Run, args: argparse.Namespace) -> None:
    """Bronze for every dataset, then silver.

    Silver runs even when a bronze day failed: it is rebuilt from what bronze
    holds, as a bronze run goes on past a failing day. The record lists the
    failure, and the command exits with 1. An isolated child that stopped during
    bronze leaves silver to a later child.
    """
    from ridequeues.lakehouse.sources import SOURCES

    _ingest(run, list(SOURCES))
    if run.child is None or run.child.stopped is None:
        _silver(run, args)


def _ingest(
    run: _Run,
    tables: Sequence[str],
    *,
    since: date | None = None,
    until: date | None = None,
    max_days: int | None = None,
    reopen: Sequence[date] = (),
) -> None:
    """Run bronze; an isolated child runs its plan's unfinished queries instead.

    A child has its plan's queries and days to reopen from the journal, so the
    options here do not apply to it.
    """
    from ridequeues.lakehouse.bronze import record_bronze, run_bronze

    child = run.child
    if child is None:
        report = run_bronze(
            run.settings,
            run.spark(),
            tables=tables,
            since=since,
            until=until,
            max_days=max_days,
            reopen=reopen,
        )
    else:
        queries = child.bronze_queries()
        if not queries:  # none planned, or an earlier child finished them
            return
        tables = list(dict.fromkeys(table for table, _ in queries))
        report = run_bronze(
            run.settings,
            run.spark(),
            queries=queries,
            reopen=child.reopen,
            between_units=child.after_query,
        )
    record_bronze(run.record, report, tables)


def _silver(run: _Run, args: argparse.Namespace) -> None:
    """Rebuild silver; an isolated child builds the tables no earlier child wrote."""
    from ridequeues.lakehouse.silver import SilverReport, run_silver

    child = run.child
    if child is not None and not child.silver_left():
        return
    report = SilverReport()
    try:
        if child is None:
            run_silver(run.settings, run.spark(), report)
        else:
            run_silver(
                run.settings,
                run.spark(),
                report,
                skip=child.silver_written(),
                between_units=child.after_table,
            )
    finally:  # a failed run still records the tables it replaced
        _record_silver(run.record, report)


def _record_silver(record: RunRecord, report: SilverReport) -> None:
    record.counts["silver"] = {
        result.table: {"version": result.version, "rows": result.rows} for result in report.tables
    }
    for result in report.tables:
        record.timings[f"silver.{result.table}"] = result.seconds


def _refresh(run: _Run, args: argparse.Namespace) -> None:
    """``refresh``: bronze for every dataset, then silver brought up to date (part 3c).

    Silver is refreshed incrementally (``_refresh_silver``), or with ``--full``
    rebuilt from all of bronze, as ``run`` does. As in ``run``, silver goes on
    when a bronze day failed, and an isolated child that stopped during bronze
    leaves silver to a later child. A child, whose command line has no
    ``--full``, knows it from its run's plan: silver's six tables
    (``supervisor.plan``) instead of the refresh's units.
    """
    from ridequeues.lakehouse.refresh import Decision, describe
    from ridequeues.lakehouse.sources import SOURCES

    _ingest(run, list(SOURCES))
    child = run.child
    if child is not None and child.stopped is not None:
        return
    full = args.full if child is None else any(unit.layer == "silver" for unit in child.plan)
    if not full:
        _refresh_silver(run, args)
    elif child is None or child.silver_left():
        _decided(run.record, describe(Decision(full_refresh="--full")))
        _full_silver(run)


def _refresh_silver(run: _Run, args: argparse.Namespace) -> None:
    """Silver brought up to date incrementally, or rebuilt when its state cannot be trusted.

    ``refresh.plan_refresh`` decides: it takes up a plan an earlier run stored and
    did not finish, rebuilds silver from all of bronze when its state cannot be
    trusted, finds nothing to do, or stores a new plan; ``refresh.apply_plan``
    then follows the plan a step at a time. Each decision goes into
    ``counts.refresh.decisions``.

    In an isolated child the plan and each step are units of the run. A later
    child decides again, which takes up the same stored plan. The plan keeps its
    own finished steps (``refresh.RefreshPlan.done``), and ``apply_plan`` skips
    exactly those: the journal only tells the parent which units are left, and
    its steps can be another plan's. The plan's finished steps the journal lacks
    are marked finished there first. A full refresh writes its tables as units
    of their own (``Unit("silver", table)``): one stopped part way is finished by
    a later child on the tables it wrote, while a refresh that turns full after
    an earlier child's incremental steps (its plan set aside: the code changed,
    say) rebuilds every table. Once silver is up to date, the refresh's units
    left are marked finished.

    A plan another run stored (one a guard stopped) is finished first, inside
    this run's ``plan`` unit (``_finish_earlier``), and then the refresh decides
    again, so the bronze this run has just landed is refreshed too rather than
    left to the next run (the 3c-A review's finding 3; the pilot does the same).
    The record then lists two decisions, and that plan's steps under
    ``counts.refresh.earlier``.
    """
    from ridequeues.lakehouse import refresh
    from ridequeues.lakehouse.supervisor import REFRESH, Unit

    child = run.child
    if child is None:
        left = list(refresh.UNITS)
    else:
        left = [unit.table for unit in child.remaining if unit.layer == REFRESH]
    if not left:
        return
    run_id = run.record.run_id if child is None else args.as_child
    decision = _decide(run, run_id)
    earlier = decision.plan
    if decision.resumed and earlier is not None and earlier.run_id != run_id:
        if not _finish_earlier(run, earlier) or (child is not None and child.stopped):
            return  # a guard stopped it: the plan unit is left for the next child
        decision = _decide(run, run_id)
    planned = Unit(REFRESH, refresh.PLAN_UNIT)
    if child is not None and refresh.PLAN_UNIT in left and child.done(planned):
        return
    if decision.plan is not None:
        if child is not None:
            done = [Unit(REFRESH, step) for step in decision.plan.done]
            child.skipped([unit for unit in done if unit in child.remaining])
        report = refresh.RefreshReport()
        try:
            refresh.apply_plan(
                run.settings,
                run.spark(),
                decision.plan,
                report,
                between_units=None if child is None else child.after_step,
            )
        finally:  # a failed run still records the steps it finished
            _record_refresh(run.record, report)
        return
    if decision.full_refresh is not None:
        _full_silver(run)
    if child is not None and child.stopped is None:
        child.skipped([unit for unit in child.remaining if unit.layer == REFRESH])


def _decide(run: _Run, run_id: str) -> Decision:
    """What the refresh does now (``refresh.plan_refresh``), timed and added to the record."""
    from ridequeues.lakehouse import refresh

    started = time.monotonic()
    decision = refresh.plan_refresh(run.settings, run.spark(), run_id=run_id)
    seconds = time.monotonic() - started
    timings = run.record.timings
    timings["refresh.plan"] = round(timings.get("refresh.plan", 0.0) + seconds, 3)
    _decided(run.record, refresh.describe(decision))
    return decision


def _finish_earlier(run: _Run, plan: RefreshPlan) -> bool:
    """Follow another run's stored plan to its end; False when a guard stopped it part way.

    It runs inside this run's ``plan`` unit, so an isolated child asks the
    guards between its steps itself (``Child.must_stop``): a child stopped there
    leaves the plan, with the steps it finished, for the next child. The steps
    go into ``counts.refresh.earlier`` and the timings ``refresh.earlier.<step>``.
    """
    from ridequeues.lakehouse import refresh

    child = run.child

    def between(result: StepResult) -> bool:
        return child is not None and result.step != refresh.STEPS[-1] and child.must_stop()

    report = refresh.RefreshReport()
    try:
        refresh.apply_plan(run.settings, run.spark(), plan, report, between_units=between)
    finally:  # a failed run still records the steps it finished
        _record_refresh(run.record, report, earlier=plan.run_id)
    return report.released


def _full_silver(run: _Run) -> None:
    """Silver rebuilt from all of bronze; in a child, the tables no earlier child of the run wrote.

    The process that writes the sixth table records silver's state and publishes
    the release (``silver.run_silver``): ``counts.refresh.released``.
    """
    from ridequeues.lakehouse.silver import TABLES, SilverReport, run_silver

    child = run.child
    report = SilverReport()
    try:
        if child is None:
            run_silver(run.settings, run.spark(), report)
        else:
            run_silver(
                run.settings,
                run.spark(),
                report,
                skip=child.silver_written(),
                between_units=child.after_table,
            )
    finally:  # a failed run still records the tables it replaced
        _record_silver(run.record, report)
    if any(result.table == TABLES[-1] for result in report.tables):
        run.record.counts.setdefault("refresh", {})["released"] = True


def _decided(record: RunRecord, decision: dict[str, Any]) -> None:
    """Add a refresh's decision (``refresh.describe``) to ``counts.refresh.decisions``.

    A list, so an isolated run's parent lists each child's (``supervisor._merge``).
    """
    record.counts.setdefault("refresh", {}).setdefault("decisions", []).append(decision)


def _record_refresh(
    record: RunRecord, report: RefreshReport, *, earlier: str | None = None
) -> None:
    """Put an incremental refresh's steps in the run record: ``counts.refresh`` and timings.

    ``steps`` holds each step's rows and files (``refresh.StepResult``), and
    ``compacted`` and ``uncompacted`` the days compaction did and left.
    ``released`` is there, true, once the run recorded silver's state and
    published the release: a parent merging its children's counts keeps it.
    The steps of an earlier run's plan, ``earlier`` its run id, go under
    ``counts.refresh.earlier`` (with that ``run_id``) and the timings
    ``refresh.earlier.<step>`` instead.
    """
    counts = record.counts.setdefault("refresh", {})
    target, prefix = counts, "refresh"
    if earlier is not None:
        target, prefix = counts.setdefault("earlier", {"run_id": earlier}), "refresh.earlier"
    found = report.counts()
    target.setdefault("steps", {}).update(found["steps"])
    for key in ("compacted", "uncompacted"):
        days = target.setdefault(key, {})
        for table, names in found[key].items():
            days.setdefault(table, []).extend(names)
    if report.released:
        counts["released"] = True
    for result in report.steps:
        record.timings[f"{prefix}.{result.step}"] = result.seconds


def _pilot_settings(settings: Settings, args: argparse.Namespace) -> Settings:
    """The pilot's settings, whose lakehouse is the scratch ``lakehouse-pilot/``.

    Outside a child it also plans the pilot here (``args.pilot_plan``), before the
    lock, so a day too new to be sealed, or a dataset with nothing to measure,
    starts nothing. A child takes its units from the run's journal instead.
    """
    from ridequeues.lakehouse import pilot

    if args.as_child is None:
        args.pilot_plan = pilot.plan(settings, day=args.day)
    return pilot.pilot_settings(settings)


def _pilot(run: _Run, args: argparse.Namespace) -> None:
    """``pilot``: one sealed day of each busy source, each small source whole, then silver.

    Then what part 3c adds (``pilot.TIMED``): one full ``ride_versions`` build,
    and an incremental refresh after 5 and after 60 minutes of synthetic polls.
    ``run.settings`` points the lakehouse at ``lakehouse-pilot/``, which the
    pilot empties first. Isolated (``--isolated`` or ``--live``), the parent runs
    the plan in children; each child runs its journal's units as a ``run``'s
    child does, then the timed ones, then adds its JVM's memory peaks. The report
    goes into the run record's ``counts.pilot``, and a summary to stderr.
    """
    from ridequeues.lakehouse import guards, pilot

    if run.child is not None:  # an isolated pilot's child
        try:
            _bronze_then_silver(run, args)
            if run.child.stopped is None:
                _timed(run)
        finally:
            _record_jvm(run)
        return
    planned: pilot.PilotPlan = args.pilot_plan
    pilot.start_over(run.settings)
    page_file: tuple[int, int] | None = None  # an isolated run's is in its isolation section
    if args.live or args.isolated:
        _run_children(run, args, planned.units)
    else:
        start = guards.page_file_used()
        _pilot_here(run, args, planned.units)
        page_file = (start, guards.page_file_used())
    run.close()  # the report quotes the peak memory
    report = pilot.report(run.settings, run.record, planned, page_file=page_file)
    run.record.counts["pilot"] = report
    print(pilot.summary(report), file=sys.stderr, flush=True)


def _pilot_here(run: _Run, args: argparse.Namespace, units: Sequence[Unit]) -> None:
    """The pilot's units in this process: its bronze queries, silver, then the timed work.

    A failing silver or timed unit is recorded rather than raised, so the report
    still has what was measured; with no silver, nothing is timed.
    """
    from ridequeues.lakehouse.bronze import _describe, record_bronze, run_bronze

    queries = [(unit.table, unit.day) for unit in units if unit.layer == "bronze"]
    report = run_bronze(run.settings, run.spark(), queries=queries)
    record_bronze(run.record, report, list(dict.fromkeys(table for table, _ in queries)))
    try:
        _silver(run, args)
    except Exception as error:
        LOGGER.exception("Lakehouse pilot: silver failed")
        run.record.errors.append({"step": "silver", "error": _describe(error)})
    else:
        try:
            _timed(run)
        except Exception as error:
            LOGGER.exception("Lakehouse pilot: the timed refresh work failed")
            run.record.errors.append({"step": "pilot", "error": _describe(error)})
    _record_jvm(run)


def _timed(run: _Run) -> None:
    """The pilot's timed units, once silver is built: each one's measurement in ``counts.timed``.

    ``pilot.TIMED``: one full ``ride_versions`` build, then an incremental
    refresh after each of ``pilot.REFRESH_MINUTES`` of synthetic polls, in the
    pilot's own lakehouse. An isolated child runs those its journal has left and
    stops between them when the guards say so.
    """
    from ridequeues.lakehouse import pilot
    from ridequeues.lakehouse.supervisor import Unit

    child = run.child
    if child is None:
        names = list(pilot.TIMED)
    else:
        names = [unit.table for unit in child.remaining if unit.layer == pilot.TIMED_LAYER]
    for name in names:
        measured = pilot.time_unit(name, run.settings, run.spark(), run_id=run.record.run_id)
        run.record.counts.setdefault("timed", {})[name] = measured
        run.record.timings[f"pilot.{name}"] = measured["seconds"]
        if child is not None and child.done(Unit(pilot.TIMED_LAYER, name)):
            return


def _record_jvm(run: _Run) -> None:
    """Add this process's JVM memory peaks to the counts: one entry a JVM, in ``counts.jvm``.

    A list, so an isolated run's parent joins its children's (``supervisor._merge``).
    Nothing when this process started no JVM.
    """
    from ridequeues.lakehouse.pilot import jvm_memory

    if not run.started:
        return
    measured = jvm_memory(run.spark())
    if measured is not None:
        run.record.counts.setdefault("jvm", []).append(measured)


def _against_warehouse(run: _Run, args: argparse.Namespace) -> None:
    """``check --against-warehouse``: the whole check here, or an isolated check's units.

    A child takes the pinned version and the scope from the run's journal, which
    its parent wrote: it never reads the warehouse's pointer itself.
    """
    from ridequeues.lakehouse import livecheck

    child = run.child
    if child is None:
        livecheck.run_check(run.settings, run.spark, run.record, _scope(args))
        return
    if child.check is None:
        raise RuntimeError("This isolated run's journal holds no live check")
    livecheck.run_units(
        run.settings,
        livecheck.CheckContext.from_json(child.check),
        child.remaining,
        spark=run.spark,
        record=run.record,
        done=child.done,
    )


def _against_full(run: _Run, args: argparse.Namespace) -> None:
    """``check --against-full``: the whole check here, or an isolated check's units.

    A child takes silver's versions and the scope from the run's journal, which
    its parent wrote from silver's state (``refresh.FullCheckContext``).
    """
    from ridequeues.lakehouse import refresh

    child = run.child
    if child is None:
        refresh.run_full_check(run.settings, run.spark, run.record, _scope(args))
        return
    if child.check is None:
        raise RuntimeError("This isolated run's journal holds no check against a full refresh")
    refresh.run_full_check_units(
        run.settings,
        refresh.FullCheckContext.from_json(child.check),
        child.remaining,
        spark=run.spark,
        record=run.record,
        done=child.done,
    )


def _scope(args: argparse.Namespace) -> CheckScope:
    """What ``--parks`` and ``--since`` choose to compare."""
    from ridequeues.lakehouse.livecheck import CheckScope

    parks = getattr(args, "parks", None)
    return CheckScope(
        parks=None if not parks else tuple(sorted(set(parks))), since=getattr(args, "since", None)
    )


def _maintain(run: _Run, args: argparse.Namespace) -> None:
    from ridequeues.lakehouse import maintenance

    report = maintenance.maintain(run.settings, run.spark())
    run.record.counts["optimized"] = report.optimized
    run.record.counts["vacuum"] = report.vacuumed
    run.record.timings.update(report.timings)
    run.record.errors.extend(report.errors)


def _reset(run: _Run, args: argparse.Namespace) -> None:
    from ridequeues.lakehouse import maintenance

    report = maintenance.reset(Lakehouse(run.settings), args.layer, args.tables)
    run.record.counts["reset"] = {
        "layer": args.layer,
        "tables": args.tables,
        "removed": [str(path) for path in report.removed],
    }
    run.record.errors.extend(report.errors)


def _reset_dry_run(settings: Settings, args: argparse.Namespace) -> int:
    from ridequeues.lakehouse import maintenance

    paths = maintenance.reset_paths(Lakehouse(settings), args.layer, args.tables)
    _print(
        {
            "layer": args.layer,
            "tables": args.tables,
            "dry_run": True,
            "paths": [str(path) for path in paths],
        }
    )
    return 0


def _spark(settings: Settings, *, child: bool = False) -> SparkSession:
    """This process's Spark session, starting the JVM if no session is running yet.

    ``child`` sizes the JVM for an isolated child's capped job (``spark.get_spark``).
    """
    from pyspark import SparkContext

    from ridequeues.lakehouse.spark import get_spark

    launching = SparkContext._gateway is None  # no JVM in this process yet
    spark = get_spark(settings, child=child)
    if launching and os.name == "nt":
        # PySpark registered its exit handler while starting the JVM, and exit
        # handlers run newest first, so this one runs just before it.
        atexit.register(_silence_stdout)
    return spark


def _silence_stdout() -> None:
    """Point stdout at the null device at exit, once the command's JSON is printed.

    On Windows a JVM cannot notice that the Python process that started it has
    ended, so PySpark ends it at exit with ``taskkill /f /t``. taskkill prints
    "SUCCESS: The process with PID ... has been terminated." to stdout for each
    process, after the JSON, so the output would no longer parse as JSON (with
    ``jq``, say). Run just before that handler, this makes taskkill inherit the
    null device; on Windows, replacing file descriptor 1 also replaces the
    standard output handle a new process inherits.
    """
    with contextlib.suppress(OSError, ValueError):
        sys.stdout.flush()
        null = os.open(os.devnull, os.O_WRONLY)
        os.dup2(null, 1)
        os.close(null)


def _arguments(args: argparse.Namespace) -> dict[str, Any]:
    """The command's own options, as JSON values, for its run record."""
    skip = {"command", "lakehouse_command", "data_dir", "as_child", "pilot_plan"}
    options = {key: value for key, value in vars(args).items() if key not in skip}
    loaded: dict[str, Any] = json.loads(json.dumps(options, default=str))
    return loaded


def _print(data: dict[str, Any]) -> None:
    print(json.dumps(data, indent=2, default=str))


def _at_least_one(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, not {value}")
    return value


def _at_least_zero(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must be at least 0, not {value}")
    return value


def _setup(settings: Settings) -> int:
    """Download the jars and DuckDB's delta extension once; show the versions in use.

    These are the lakehouse's only downloads: every other command works offline.
    """
    import duckdb

    from ridequeues.lakehouse import duckdb_delta

    paths = jars.ensure_jars(settings.spark_jars_dir, windows=sys.platform == "win32")
    extension = duckdb_delta.install()
    print(
        json.dumps(
            {
                "jars": [str(path) for path in paths],
                "java": _java_version(),
                "pyspark": _pyspark_version(),
                "duckdb": duckdb.__version__,
                "duckdb_delta": extension,
            },
            indent=2,
        )
    )
    return 0


def _java_version() -> str:
    """The first line of ``java -version`` for the Java Spark will start, or the error."""
    # Spark's launch scripts run JAVA_HOME/bin/java when JAVA_HOME is set and the
    # `java` on PATH otherwise, so probe the same one.
    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin" / "java") if java_home else shutil.which("java")
    if java is None:
        return "error: no Java found; install Java 17 and set JAVA_HOME"
    try:
        completed = subprocess.run(
            [java, "-version"],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=JAVA_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"error: could not run {java}: {error}"
    # `java -version` writes to stderr, and a "Picked up JAVA_TOOL_OPTIONS" notice
    # can come before the version line.
    lines = [line.strip() for line in completed.stderr.splitlines() if "version" in line]
    if completed.returncode != 0 or not lines:
        return f"error: {java} -version exited with code {completed.returncode}"
    return lines[0]


def _pyspark_version() -> str:
    """The installed PySpark version, read from package metadata without importing it."""
    try:
        return metadata.version("pyspark")
    except metadata.PackageNotFoundError:
        return "error: PySpark is not installed (it is in the optional spark extra)"
