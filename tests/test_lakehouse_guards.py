"""Isolated runs and their guards (spec Section 2, "Guards: stop and restart").

``--isolated`` (and ``--live``, which implies it) runs a command's work in a gated
child process inside a capped job. The parent holds the writer lock and no Java
virtual machine (JVM): it plans the run's units (each bronze day, each small
source, each silver table), prints the plan, and starts, stops and restarts
children by the guards. A child stops at a unit boundary when available RAM falls
below the reserve, and the parent starts another once there is room again; the
parent ends the job when the live service's tested dbt build starts;
``--max-minutes`` bounds the run. The run's journal lets each child skip the units
earlier ones finished, so every unit runs once.

Most tests run the real parent (``cli.main``) and real gated children with two
seams, so no JVM starts and caps stay at a few hundred megabytes: a child runs
``cli._child`` with stand-in work (a log line per unit) instead of Spark, and the
memory readings are injected, the parent's here and each child's from a scenario
file. The tested-build tests start a stand-in build process, show the guard only
the processes they start, and stop only those and the job they started. The last
two tests run bronze's and silver's unit hooks on Spark.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

import psutil
import pytest

from ridequeues import cli
from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_collection_log, write_parks, write_wait_times
from ridequeues.lakehouse import guards, supervisor
from ridequeues.lakehouse.cli import EXIT_STOPPED
from ridequeues.lakehouse.isolation import IsolatedChild
from ridequeues.lakehouse.layout import OWNER_FILE, Lakehouse, writer_lock

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ridequeues.lakehouse.bronze import QueryResult
    from ridequeues.lakehouse.silver import TableResult

# Only the last two tests start Spark, but every test carries the marker so the
# spark-windows CI job (`pytest -m spark`) runs them on Windows.
pytestmark = pytest.mark.spark

PLENTY = 2**40  # bytes of available RAM: room for any cap and reserve
SHORT = 0  # bytes of available RAM: below any reserve
DAYS = [date(2026, 9, 1) + timedelta(days=n) for n in range(4)]
ATOMIC_FILES = "ridequeues.atomic_files"  # one of the module 2 follow-ups (PR #6)

# A stand-in child: cli._child with work that logs each unit instead of running
# Spark. Its memory readings come from the scenario file, one per unit boundary,
# shared by every child of the run.
CHILD = """
import argparse, json, os, sys, time
from pathlib import Path
from ridequeues.config import Settings
from ridequeues.lakehouse import cli, guards
from ridequeues.lakehouse.layout import Lakehouse, write_json

data_dir, run_id, path = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
scenario = json.loads(path.read_text())

def available():
    state = json.loads(path.read_text())
    value = state["available"].pop(0) if state["available"] else 2**40
    path.write_text(json.dumps(state))
    return value

guards.available_memory = available

def work(run, args):
    if scenario["noise"]:  # as a JVM that dies at its start prints its banner
        print("noise from a child", flush=True)
    for unit in run.child.remaining:
        with path.with_name("units.log").open("a") as log:
            log.write(json.dumps(unit.to_json()) + "\\n")
        if scenario["hold"]:  # a long unit, which only the parent can end
            path.with_name("holding").write_text(str(os.getpid()))
            time.sleep(120)
        if scenario["seal"]:  # as bronze seals an old day
            write_json(Lakehouse(run.settings).seal(unit.table, unit.day), {"files": 0})
        if run.child.done(unit):
            return

settings = Settings(_env_file=None, data_dir=data_dir)
args = argparse.Namespace(lakehouse_command="bronze", as_child=run_id)
sys.exit(cli._child(settings, args, work))
"""


@pytest.fixture
def settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """A demo dataset with four empty wait-times day folders: four bronze units.

    The CLI runs from a folder without a .env file, with a 300 MB cap, and the
    parent polls and waits in fractions of a second instead of 5 and 30 seconds.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RQ_LAKEHOUSE_MEMORY_LIMIT", "300m")
    monkeypatch.setattr(supervisor, "POLL_SECONDS", 0.1)
    monkeypatch.setattr(supervisor, "SAMPLE_SECONDS", 0.1)
    monkeypatch.setattr(supervisor, "WAIT_SECONDS", 0.05)
    data = tmp_path / "data"
    for day in DAYS:
        (data / "raw" / "wait_times" / "park_id=1" / f"dt={day}").mkdir(parents=True)
    (data / "demo.json").write_text("{}", encoding="utf-8")
    return Settings(_env_file=None, data_dir=data)


def _main(settings: Settings, *args: str) -> int:
    return cli.main(["--data-dir", str(settings.data_dir), "lakehouse", *args])


def _run(
    settings: Settings, capsys: pytest.CaptureFixture[str], *args: str
) -> tuple[int, dict[str, Any]]:
    """Run one lakehouse command; return its exit code and the run record it printed."""
    code = _main(settings, *args)
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    return code, printed


def _parent_reads(monkeypatch: pytest.MonkeyPatch, *available: int) -> None:
    """Inject the parent's available-RAM readings, in order; the last one repeats.

    No tested dbt build runs (the tested-build test reads the real process list).
    """
    readings = list(available)

    def read() -> int:
        return readings.pop(0) if len(readings) > 1 else readings[0]

    monkeypatch.setattr(guards, "available_memory", read)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: False)


def _children(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    available: tuple[int, ...] = (),
    seal: bool = False,
    hold: bool = False,
    noise: bool = False,
) -> Path:
    """Make the parent start stand-in children; return the log of the units they ran.

    ``available`` holds the children's readings, one per unit boundary. With
    ``noise`` each child first prints a line to its standard output.
    """
    scenario = tmp_path / "scenario.json"
    scenario.write_text(
        json.dumps({"available": list(available), "seal": seal, "hold": hold, "noise": noise})
    )

    def command(settings: Settings, name: str, run_id: str, *, live: bool) -> list[str]:
        return [sys.executable, "-c", CHILD, str(settings.data_dir), run_id, str(scenario)]

    monkeypatch.setattr(supervisor, "child_command", command)
    return tmp_path / "units.log"


def _units(log: Path) -> list[list[Any]]:
    if not log.exists():
        return []
    return [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]


def _bronze_units(days: list[date]) -> list[list[Any]]:
    return [["bronze", "wait_times", str(day)] for day in days]


def _reasons(record: dict[str, Any]) -> list[str]:
    return [stop["reason"] for stop in record["isolation"]["stops"]]


def _refuse_children(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*args: object, **kwargs: object) -> IsolatedChild:
        raise AssertionError("No child may start")

    monkeypatch.setattr(IsolatedChild, "start", refuse)


def _not_a_demo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A dataset without demo.json, as the live one is; the CLI runs without a .env file."""
    monkeypatch.chdir(tmp_path)
    live = tmp_path / "data" / "live"
    (live / "raw").mkdir(parents=True)
    return live


def _deploy_module_2(monkeypatch: pytest.MonkeyPatch, deployed: bool) -> None:
    """Make the module 2 follow-ups importable, or not, whatever this checkout holds."""
    module = None
    if deployed:
        module = ModuleType(ATOMIC_FILES)
        module.__spec__ = ModuleSpec(ATOMIC_FILES, None)
    # A None entry makes importlib.util.find_spec report the module as missing.
    monkeypatch.setitem(sys.modules, ATOMIC_FILES, module)


def _wait_for(path: Path, timeout: float = 60) -> Path:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if time.monotonic() > deadline:
            raise AssertionError(f"{path} never appeared")
        time.sleep(0.05)
    return path


def _ended(pid: int, created: float) -> bool:
    try:
        return psutil.Process(pid).create_time() != created  # the id was reused
    except psutil.NoSuchProcess:
        return True


def test_a_child_stopped_by_memory_pressure_restarts_and_every_unit_runs_once(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Room for the first child; once it stops, memory is short twice, then back.
    _parent_reads(monkeypatch, PLENTY, SHORT, SHORT, PLENTY)
    # The first child finds memory short after its second unit.
    log = _children(monkeypatch, tmp_path, available=(PLENTY, SHORT))

    code, record = _run(settings, capsys, "bronze", "--isolated")

    assert (code, record["status"], record["errors"]) == (0, "succeeded", [])
    assert _units(log) == _bronze_units(DAYS)  # each unit once, in the plan's order
    isolation = record["isolation"]
    children = [
        (child["exit_code"], child["outcome"], child["units"], child["reported"])
        for child in isolation["children"]
    ]
    assert children == [
        (guards.PRESSURE_EXIT, "stopped: memory pressure", 2, True),
        (0, "succeeded", 2, True),
    ]
    assert _reasons(record) == ["memory_pressure"]
    assert isolation["paused_seconds"] > 0  # the parent waited for memory, holding no JVM
    for child in isolation["children"]:
        assert child["available_bytes"] == PLENTY  # what the parent read before starting it
        assert child["peak_working_set_bytes"] > 0
        if os.name == "nt":
            assert child["peak_job_memory_bytes"] > 0
    assert isinstance(isolation["page_file_start_bytes"], int)
    assert isinstance(isolation["page_file_end_bytes"], int)
    plan = isolation["plan"]
    assert plan["units"] == len(DAYS)
    assert plan["bronze"]["wait_times"]["days"] == {
        "count": 4,
        "ranges": [f"{DAYS[0]} to {DAYS[-1]}"],
    }
    assert plan["bronze"]["wait_times"]["files"] is None  # no compaction manifest here


def test_the_pause_limit_stops_the_run_and_a_rerun_finishes_it(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES", "0")  # give up at the first wait
    _parent_reads(monkeypatch, PLENTY, SHORT)
    log = _children(monkeypatch, tmp_path, available=(PLENTY, SHORT), seal=True)

    code, record = _run(settings, capsys, "bronze", "--isolated")

    assert (code, record["status"], record["errors"]) == (EXIT_STOPPED, "stopped", [])
    assert _reasons(record) == ["memory_pressure", "pause_limit"]
    assert _units(log) == _bronze_units(DAYS[:2])
    assert not (Lakehouse(settings).root / OWNER_FILE).exists()  # the lock is released

    # A rerun plans only the days the first left unsealed, and finishes them.
    _parent_reads(monkeypatch, PLENTY)
    code, record = _run(settings, capsys, "bronze", "--isolated")

    assert (code, record["status"]) == (0, "succeeded")
    assert record["isolation"]["plan"]["bronze"]["wait_times"]["days"] == {
        "count": 2,
        "ranges": [f"{DAYS[2]} to {DAYS[3]}"],
    }
    assert _units(log) == _bronze_units(DAYS)


@pytest.mark.parametrize("whose", ["this demo's", "the live service's"])
def test_a_tested_build_makes_the_parent_end_the_job(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    whose: str,
) -> None:
    """The run is on a demo; the tested build is the demo's own, or the live service's.

    The live service builds another dataset, one without demo.json, so its dbt
    variables say ``is_demo`` false (spec Section 2: the parent yields to the live
    warehouse's tested build whatever dataset it runs on). The guard reads the
    stand-in's real command line through psutil, but sees only the processes
    this test starts: the PC's own tested build may be running.
    """
    started_here: set[int] = set()
    every_process = psutil.process_iter

    def processes(*args: Any, **kwargs: Any) -> Iterator[psutil.Process]:
        return (each for each in every_process(*args, **kwargs) if each.pid in started_here)

    monkeypatch.setattr(guards.psutil, "process_iter", processes)
    monkeypatch.setenv("RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES", "0")
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    _children(monkeypatch, tmp_path, hold=True)
    # A tested build, as warehouse._run_dbt starts it: the demo's own, or the live one's.
    dataset, is_demo = (
        (settings.data_dir, True) if whose == "this demo's" else (tmp_path / "live", False)
    )
    target = dataset.resolve() / "warehouse" / "reports" / "20261022T120000_0123abcd" / "target"
    variables = json.dumps({"raw_dir": (dataset / "raw").as_posix(), "is_demo": is_demo})
    stand_in = f"import time; time.sleep(120)  # {guards.DBT_RUNNER}"
    exit_codes: list[int] = []
    parent = threading.Thread(
        target=lambda: exit_codes.append(_main(settings, "bronze", "--isolated")), daemon=True
    )
    build: subprocess.Popen[bytes] | None = None
    started = time.monotonic()
    parent.start()
    try:
        holding = int(_wait_for(tmp_path / "holding").read_text(encoding="utf-8"))
        created = psutil.Process(holding).create_time()
        build = subprocess.Popen(
            [
                sys.executable,
                "-c",
                stand_in,
                "build",
                "--target-path",
                str(target),
                "--vars",
                variables,
            ]
        )
        started_here.add(build.pid)
        parent.join(timeout=60)
        assert not parent.is_alive()
    finally:
        if build is not None:
            build.kill()
            build.wait(timeout=10)
        parent.join(timeout=60)

    assert time.monotonic() - started < 60  # the job ended long before its unit would have
    assert exit_codes == [EXIT_STOPPED]
    record = json.loads(capsys.readouterr().out)
    [child] = record["isolation"]["children"]
    assert (child["outcome"], child["units"], child["reported"]) == (
        "stopped: tested dbt build",
        0,
        False,
    )
    # The build was still running when the parent would have started the next child.
    assert _reasons(record) == ["tested_build", "pause_limit"]
    assert _ended(holding, created)


def test_a_childs_standard_output_goes_to_the_parents_standard_error(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    """The parent's standard output holds the run record alone, whatever a child prints.

    A child's JVM that dies at its start prints HotSpot's banner on the child's
    standard output (walkthrough J10 f), which children shared with the parent.
    """
    _parent_reads(monkeypatch, PLENTY)
    _children(monkeypatch, tmp_path, noise=True)

    code = _main(settings, "bronze", "--isolated")

    out, err = capfd.readouterr()
    record = json.loads(out)  # one JSON document, nothing before it
    assert (code, record["status"]) == (0, "succeeded")
    assert "noise from a child" in err


def test_max_minutes_0_plans_and_starts_nothing(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _refuse_children(monkeypatch)
    _parent_reads(monkeypatch, PLENTY)

    code = _main(settings, "bronze", "--isolated", "--max-minutes", "0")

    printed = capsys.readouterr()
    record = json.loads(printed.out)
    assert (code, record["status"]) == (EXIT_STOPPED, "stopped")
    assert record["isolation"]["children"] == []
    assert _reasons(record) == ["max_minutes"]
    # The plan went to stderr first: stdout holds the run record only.
    assert f"bronze.wait_times: 4 days ({DAYS[0]} to {DAYS[-1]})" in printed.err


def test_max_minutes_needs_an_isolated_run(
    settings: Settings, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    assert _main(settings, "bronze", "--max-minutes", "5") == 1
    assert "--isolated" in caplog.text
    assert capsys.readouterr().out == ""
    assert not Lakehouse(settings).root.exists()


@pytest.mark.parametrize("command", ["bronze", "silver", "run"])
def test_live_refuses_without_the_module_2_follow_ups(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    command: str,
) -> None:
    live = _not_a_demo(tmp_path, monkeypatch)
    _deploy_module_2(monkeypatch, deployed=False)

    assert cli.main(["--data-dir", str(live), "lakehouse", command, "--live"]) == 1

    assert "PR #6" in caplog.text
    assert capsys.readouterr().out == ""
    assert not (live / "lakehouse").exists()  # refused before the lock, a record or a child


@pytest.mark.parametrize(
    "arguments",
    [
        ["bronze", "--isolated"],
        ["silver", "--isolated"],
        ["run", "--isolated", "--max-minutes", "5"],
    ],
)
def test_a_dataset_without_demo_json_still_needs_live(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    arguments: list[str],
) -> None:
    """D21 stands: isolation alone is not the opt-in to a dataset that may be the live one."""
    live = _not_a_demo(tmp_path, monkeypatch)
    _deploy_module_2(monkeypatch, deployed=True)

    assert cli.main(["--data-dir", str(live), "lakehouse", *arguments]) == 1

    assert "demo.json" in caplog.text
    assert "--live" in caplog.text
    assert capsys.readouterr().out == ""
    assert not (live / "lakehouse").exists()


def test_live_runs_a_dataset_without_demo_json_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    live = _not_a_demo(tmp_path, monkeypatch)
    (live / "raw" / "wait_times" / "park_id=1" / f"dt={DAYS[0]}").mkdir(parents=True)
    _deploy_module_2(monkeypatch, deployed=True)
    _refuse_children(monkeypatch)
    _parent_reads(monkeypatch, PLENTY)

    code = cli.main(
        ["--data-dir", str(live), "lakehouse", "bronze", "--live", "--max-minutes", "0"]
    )

    record = json.loads(capsys.readouterr().out)
    assert (code, record["status"]) == (EXIT_STOPPED, "stopped")
    assert record["args"]["live"] is True
    assert record["isolation"]["memory_limit"] == "4500m"  # the default cap
    assert _reasons(record) == ["max_minutes"]


def test_a_child_runs_only_under_its_parents_lock(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    """``--as-child`` is the parent's: run by hand it would be a second, unlocked writer."""
    run_id = "20261022T120000Z-0123abcd"

    assert _main(settings, "bronze", "--isolated", "--as-child", run_id) == 1
    assert "--as-child" in caplog.text

    # Held by this process, which is not its own parent.
    caplog.clear()
    with writer_lock(Lakehouse(settings), "bronze"):
        assert _main(settings, "bronze", "--isolated", "--as-child", run_id) == 1
    assert "--as-child" in caplog.text


def test_memory_guards_compare_available_ram_with_the_cap_and_reserve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = Settings(_env_file=None, lakehouse_memory_limit="1g", lakehouse_ram_reserve="512m")
    assert guards.start_threshold(settings) == 1536 * 2**20
    monkeypatch.setattr(guards, "available_memory", lambda: 512 * 2**20)
    assert not guards.pressure(settings)
    monkeypatch.setattr(guards, "available_memory", lambda: 512 * 2**20 - 1)
    assert guards.pressure(settings)


def test_a_child_asks_the_guards_inside_a_unit_without_finishing_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``must_stop`` is ``done``'s guard check alone, for steps inside one unit.

    Part 3c's refresh finishes an earlier run's plan inside its ``plan`` unit and
    asks between that plan's steps. Asking records nothing, so a child stopped there
    leaves the unit to the next child.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", lakehouse_ram_reserve="1g")
    run_id = "20261023T120000Z-0123abcd"
    journal = supervisor.Journal.of(Lakehouse(settings), run_id)
    unit = supervisor.Unit("refresh", "plan")
    journal.start([unit], reopen=(), deadline=None)

    child = supervisor.Child(settings, journal, journal.read())
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    assert (child.must_stop(), child.stopped) == (False, None)
    monkeypatch.setattr(guards, "available_memory", lambda: 0)
    assert (child.must_stop(), child.stopped) == (True, "memory_pressure")
    assert child.remaining == [unit]
    assert supervisor.Journal.of(Lakehouse(settings), run_id).read().finished == []

    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    past = datetime.now(UTC) - timedelta(minutes=1)
    later = supervisor.Journal.of(Lakehouse(settings), "20261023T120000Z-4567abcd")
    later.start([unit], reopen=(), deadline=past)
    late = supervisor.Child(settings, later, later.read())
    assert (late.must_stop(), late.stopped) == (True, "max_minutes")


def test_a_run_yields_to_its_own_tested_build_and_to_any_but_another_demos(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The guard keys on warehouse._run_dbt's own command lines, captured, not copied.

    A run yields to its own dataset's tested build, and to that of every dataset
    that is not a demo, which may be the live service's: a run on a demo beside
    the service must yield to the service's build too (spec Section 2). Another
    demo's build (a worktree's) does not count, and no fast build does.
    """
    from ridequeues import warehouse

    commands: list[list[str]] = []

    def capture(command: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        commands.append(list(command))
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(warehouse.subprocess, "run", capture)

    def builds(settings: Settings) -> list[list[str]]:
        """The tested build's command line, then the fast build's two (seed, run)."""
        commands.clear()
        # build_warehouse's report folder: <warehouse, resolved>/reports/<version>.
        report = settings.warehouse_dir.resolve() / "reports" / "20261022T120000_0123abcd"
        candidate = tmp_path / "candidate.duckdb"
        warehouse._run_dbt(candidate, settings, report, run_tests=True)
        warehouse._run_dbt(candidate, settings, report, run_tests=False)
        return list(commands)

    demo = Settings(_env_file=None, data_dir=tmp_path / "demo", is_demo=True)
    worktree = Settings(_env_file=None, data_dir=tmp_path / "worktree", is_demo=True)
    live = Settings(_env_file=None, data_dir=tmp_path / "live")  # as the live service's: no demo

    build, seed, run = builds(demo)
    assert guards.is_tested_build(build, demo)
    assert not guards.is_tested_build(seed, demo)  # the fast builds: the memory guard's
    assert not guards.is_tested_build(run, demo)
    assert not guards.is_tested_build(build, worktree)  # another demo's build
    build, seed, run = builds(live)
    for settings in (live, demo, worktree):
        assert guards.is_tested_build(build, settings), settings.data_dir
        assert not guards.is_tested_build(seed, settings)
        assert not guards.is_tested_build(run, settings)


def test_the_plan_has_every_silver_table_that_status_and_reset_know() -> None:
    """A plan's silver units are silver.TABLES, in build order; maintenance knows the same."""
    from ridequeues.lakehouse import equivalence, silver

    assert tuple(equivalence.TABLES) == silver.TABLES


# --- the units' hooks in bronze and silver, on Spark ---------------------------------


def _at(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 12, tzinfo=UTC)


def _land_poll(settings: Settings, day: date, park_id: int = 1) -> None:
    """One poll of a park with two rides: its wait times and its log row."""
    cycle = f"c{day:%Y%m%d}"
    rows = [
        {
            "cycle_id": cycle,
            "park_id": park_id,
            "ride_id": ride,
            "ride_name": f"Ride {ride}",
            "land_id": 1,
            "land_name": "Land",
            "observed_at": _at(day),
            "source_updated_at": _at(day) - timedelta(minutes=1),
            "wait_minutes": 5 * ride,
            "is_open": True,
            "is_demo": True,
            "payload_json": "{}",
        }
        for ride in (1, 2)
    ]
    write_wait_times(rows, settings, park_id, _at(day), cycle)
    log = {
        "cycle_id": cycle,
        "park_id": park_id,
        "observed_at": _at(day),
        "http_status": 200,
        "ride_count": 2,
        "duration_ms": 12.5,
        "error": None,
        "is_demo": True,
    }
    write_collection_log([log], settings, park_id, _at(day), cycle)


def test_bronze_runs_the_planned_queries_and_stops_between_them(
    spark: SparkSession, tmp_path: Path
) -> None:
    from ridequeues.lakehouse.bronze import plan_queries, run_bronze

    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    for day in DAYS[:3]:
        _land_poll(settings, day)
    later = DAYS[2] + timedelta(days=5)  # every day is old enough to seal
    first, second, third = (("wait_times", day) for day in DAYS[:3])
    assert plan_queries(settings, tables=["wait_times"]) == [first, second, third]

    # A child runs its plan's unfinished queries, in its order, and stops when told.
    ended: list[QueryResult] = []

    def stop_after_one(query: QueryResult) -> bool:
        ended.append(query)
        return True

    report = run_bronze(
        settings, spark, queries=[third, first], between_units=stop_after_one, today=later
    )
    assert [(query.table, query.day) for query in report.queries] == [third]
    assert [(query.table, query.day) for query in ended] == [third]
    assert report.sealed == [third]
    days = spark.read.format("delta").load(Lakehouse(settings).bronze("wait_times").as_posix())
    assert {row["_source_day"] for row in days.select("_source_day").distinct().collect()} == {
        DAYS[2]
    }

    # A reopened day counts as open in a plan, but a child reopens only the days it runs.
    assert plan_queries(settings, tables=["wait_times"], reopen=[DAYS[2]]) == [first, second, third]
    report = run_bronze(settings, spark, queries=[first], reopen=[DAYS[2]], today=later)
    assert report.reopened == []
    assert Lakehouse(settings).seal("wait_times", DAYS[2]).exists()


def test_silver_resumes_after_the_tables_an_earlier_child_wrote(
    spark: SparkSession, tmp_path: Path
) -> None:
    from delta.tables import DeltaTable

    from ridequeues.lakehouse.bronze import run_bronze
    from ridequeues.lakehouse.silver import TABLES, run_silver

    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    for day in DAYS[:2]:
        _land_poll(settings, day)
    parks = [{"park_id": 1, "name": "Park 1", "timezone": "UTC", "observed_at": _at(DAYS[0])}]
    write_parks(parks, settings, _at(DAYS[0]), f"c{DAYS[0]:%Y%m%d}")
    assert run_bronze(settings, spark, today=DAYS[0]).failures == []
    lakehouse = Lakehouse(settings)

    def versions() -> dict[str, int]:
        return {
            table: DeltaTable.forPath(spark, lakehouse.silver(table).as_posix())
            .history(1)
            .first()["version"]
            for table in TABLES
            if lakehouse.silver(table).exists()
        }

    # The first child stops after two tables...
    ended: list[TableResult] = []

    def stop_after_poll_log(table: TableResult) -> bool:
        ended.append(table)
        return table.table == "poll_log"

    report = run_silver(settings, spark, between_units=stop_after_poll_log)
    assert [result.table for result in report.tables] == ["parks", "poll_log"]
    assert [result.table for result in ended] == ["parks", "poll_log"]
    assert versions() == {"parks": 0, "poll_log": 0}

    # ...and the next builds the other four on them, without rewriting them.
    report = run_silver(settings, spark, skip={"parks", "poll_log"})
    assert [result.table for result in report.tables] == list(TABLES[2:])
    assert versions() == dict.fromkeys(TABLES, 0)
    assert report.rows("wait_readings") == 4  # two rides, polled on each of two days
