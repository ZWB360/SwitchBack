"""The ``ridequeues lakehouse`` commands, run through ``cli.main`` as a user runs them.

Each test lands a small raw dataset with the collector's own writers and runs the
commands against its own data directory. A command that writes takes the writer
lock, prints its run record as JSON, and exits with 0, with 1 when something
failed (the record says what), or with 2 when another command holds the lock.
``status`` and ``check`` only read, so they take no lock and print a report.

Part 3c adds ``refresh`` (bronze, then silver brought up to date incrementally)
and ``check --against-full`` (silver's tables against a scratch full refresh).
An isolated refresh's children are run in this process too: each one a
``supervisor.Child`` of the run's journal, which the test stops after a unit as
the memory guard would.

Spark commands call ``get_spark``, which returns the session the ``spark``
fixture started: one Java virtual machine for the whole pytest run. The tests
that need no Spark (the lock, the refusal of a dataset that is not a demo,
``reset``'s file moves, DuckDB's extension loading, a stale writer, the memory
sampler) carry no ``spark`` marker, so they also run where PySpark is not installed.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import psutil
import pyarrow.parquet as pq
import pytest

from ridequeues import cli
from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_collection_log, write_parks, write_wait_times
from ridequeues.lakehouse import guards, refresh, silver_state, supervisor
from ridequeues.lakehouse.bronze import run_bronze
from ridequeues.lakehouse.cli import EXIT_STOPPED, PeakMemory, _refresh, _Run
from ridequeues.lakehouse.equivalence import TABLES
from ridequeues.lakehouse.layout import (
    OWNER_FILE,
    Lakehouse,
    RunRecord,
    to_raw_relative,
    write_json,
    writer_lock,
)
from ridequeues.lakehouse.maintenance import CheckReport, _check_duckdb, delta_name, status
from ridequeues.lakehouse.refresh import STEPS
from ridequeues.lakehouse.silver import BRONZE_INPUTS, write_table
from ridequeues.lakehouse.supervisor import Unit

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

NEW = datetime.now(UTC).date()  # today: bronze leaves it open
OLD = NEW - timedelta(days=5)  # old enough for the first bronze run to seal it
PARKS = (160, 51)
RIDES = 2
WAITS = ("wait_times",)
# A file a failed write left in a table eight days ago: VACUUM's to delete.
STRAY = "part-00000-stray.c000.snappy.parquet"
STRAY_BYTES = 123
PLENTY = 2**40  # bytes of available RAM: room for any cap and reserve
# An isolated refresh's units after bronze's: its plan, then each step (refresh.STEPS).
REFRESH_UNITS = [Unit("refresh", step) for step in ("plan", *STEPS)]
# A child that stand-in children of an isolated check against a full refresh run:
# each logs its units with its process id; none starts Spark.
CHECK_CHILD = """
import argparse, json, os, sys
from pathlib import Path
from ridequeues.config import Settings
from ridequeues.lakehouse import cli, guards

data_dir, run_id, log = Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3])
guards.available_memory = lambda: 2**40  # never short of memory

def work(run, args):
    for unit in run.child.remaining:
        with log.open("a") as stream:
            stream.write(json.dumps([os.getpid(), *unit.to_json()]) + "\\n")
        if run.child.done(unit):
            return

settings = Settings(_env_file=None, data_dir=data_dir, lakehouse_memory_limit="300m")
args = argparse.Namespace(lakehouse_command="check", as_child=run_id)
sys.exit(cli._child(settings, args, work))
"""


@pytest.fixture
def settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """The test's own demo dataset; the CLI runs from a folder without a .env file.

    Part 3a's commands refuse a dataset without ``demo.json``, which may be the live
    one, so this one has the marker ``ridequeues demo`` writes.
    """
    monkeypatch.chdir(tmp_path)
    data = tmp_path / "data"
    data.mkdir()
    (data / "demo.json").write_text("{}", encoding="utf-8")
    return Settings(_env_file=None, data_dir=data)


def _main(settings: Settings, *args: str) -> int:
    return cli.main(["--data-dir", str(settings.data_dir), "lakehouse", *args])


def _run(
    capsys: pytest.CaptureFixture[str], settings: Settings, *args: str
) -> tuple[int, dict[str, Any]]:
    """Run one lakehouse command; return its exit code and the JSON it printed."""
    code = _main(settings, *args)
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    return code, printed


def _at(day: date, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, 12, minute, tzinfo=UTC)


def _cycle(day: date, minute: int = 0) -> str:
    """A collection cycle's id: unique per poll, as the collector's are."""
    return f"c{day:%Y%m%d}{minute:02d}"


def _land_waits(settings: Settings, park_id: int, day: date, *, minute: int = 0) -> Path:
    """One poll's wait times file, in its park's day folder, as the collector lands it."""
    observed = _at(day, minute)
    rows = [
        {
            "cycle_id": _cycle(day, minute),
            "park_id": park_id,
            "ride_id": park_id * 1000 + ride,
            "ride_name": f"Ride {ride}",
            "land_id": 1,
            "land_name": "Land",
            "observed_at": observed,
            "source_updated_at": observed - timedelta(minutes=1),
            "wait_minutes": 5 * ride,
            "is_open": True,
            "is_demo": True,
            "payload_json": "{}",
        }
        for ride in range(RIDES)
    ]
    return write_wait_times(rows, settings, park_id, observed, _cycle(day, minute))


def _land_log(settings: Settings, park_id: int, day: date, *, minute: int = 0) -> Path:
    row = {
        "cycle_id": _cycle(day, minute),
        "park_id": park_id,
        "observed_at": _at(day, minute),
        "http_status": 200,
        "ride_count": RIDES,
        "duration_ms": 12.5,
        "error": None,
        "is_demo": True,
    }
    return write_collection_log([row], settings, park_id, _at(day, minute), _cycle(day, minute))


def _land_poll(settings: Settings, park_id: int, day: date, *, minute: int) -> None:
    """A whole poll: its wait times file and its log row."""
    _land_waits(settings, park_id, day, minute=minute)
    _land_log(settings, park_id, day, minute=minute)


def _land_dataset(settings: Settings) -> None:
    """Two parks polled once on an old day and once today, and the park catalogue."""
    for day in (OLD, NEW):
        for park_id in PARKS:
            _land_waits(settings, park_id, day)
            _land_log(settings, park_id, day)
    parks = [
        {"park_id": park_id, "name": f"Park {park_id}", "timezone": "UTC", "observed_at": _at(OLD)}
        for park_id in PARKS
    ]
    write_parks(parks, settings, _at(OLD), _cycle(OLD))


def _rows_per_file(spark: SparkSession, settings: Settings, table: str) -> dict[str, int]:
    """Bronze rows per raw file: a file ingested twice would show twice its rows."""
    path = Lakehouse(settings).bronze(table).as_posix()
    counts = spark.read.format("delta").load(path).groupBy("_source_file").count().collect()
    return {row["_source_file"]: row["count"] for row in counts}


def _raw_rows_per_file(settings: Settings, dataset: str) -> dict[str, int]:
    """Rows per raw file as written, keyed the way bronze's _source_file names them."""
    return {
        to_raw_relative(str(path), settings.raw_dir): pq.read_metadata(path).num_rows
        for path in (settings.raw_dir / dataset).rglob("dt=*/*.parquet")
    }


def _fake_bronze(lakehouse: Lakehouse, table: str) -> list[Path]:
    """Folders shaped like one bronze table's coupled pieces: table, checkpoints, seals."""
    (lakehouse.bronze(table) / "_delta_log").mkdir(parents=True)
    (lakehouse.bronze(table) / "_delta_log" / "00000000000000000000.json").write_text("{}")
    offsets = lakehouse.checkpoint(table, OLD) / "offsets"
    offsets.mkdir(parents=True)
    (offsets / "0").write_text("v1")
    write_json(lakehouse.seal(table, OLD), {"files": 1, "rows": 2, "distinct_source_files": 1})
    return [lakehouse.bronze(table), lakehouse.checkpoints(table), lakehouse.seals(table)]


def _leftovers(lakehouse: Lakehouse) -> list[Path]:
    return sorted(lakehouse.root.rglob("*.deleting-*"))


@pytest.mark.parametrize(
    "command",
    [
        ["bronze"],
        ["silver"],
        ["run"],
        ["refresh"],
        ["check", "--against-full"],
        ["maintain"],
        ["reset", "--layer", "bronze"],
    ],
)
def test_a_busy_lakehouse_exits_with_code_2(
    settings: Settings, capsys: pytest.CaptureFixture[str], command: list[str]
) -> None:
    lakehouse = Lakehouse(settings)
    with writer_lock(lakehouse, "bronze"):
        assert _main(settings, *command) == 2
    printed = capsys.readouterr()
    # Who holds the lock, from its owner file, and nothing else: no run record.
    assert str(os.getpid()) in printed.err
    assert '"command": "bronze"' in printed.err
    assert printed.out == ""
    assert not lakehouse.runs.exists()


@pytest.mark.parametrize(
    "command",
    [
        ["bronze"],
        ["silver"],
        ["run"],
        ["refresh"],
        ["refresh", "--full", "--isolated"],
        ["status"],
        ["check"],
        ["check", "--against-full"],
        ["maintain"],
        ["reset", "--layer", "bronze"],
        ["reset", "--layer", "silver", "--dry-run"],
    ],
)
def test_a_dataset_that_is_not_a_demo_is_refused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    command: list[str],
) -> None:
    """Part 3a never touches live data, and the default dataset is data/live."""
    monkeypatch.chdir(tmp_path)  # no .env file here
    monkeypatch.delenv("RQ_DATA_DIR", raising=False)
    live = tmp_path / "data" / "live"  # the default, relative to the working directory
    (live / "raw").mkdir(parents=True)

    # Without --data-dir, and with it: no demo.json, so it may be the live dataset.
    for arguments in (["lakehouse", *command], ["--data-dir", str(live), "lakehouse", *command]):
        caplog.clear()
        assert cli.main(arguments) == 1
        assert "demo.json" in caplog.text
        assert live.resolve().as_posix() in caplog.text
    # Refused before anything started: no JSON, no lock, no run record, no Spark.
    assert capsys.readouterr().out == ""
    assert not (live / "lakehouse").exists()


def test_reset_moves_the_coupled_pieces_aside_then_removes_them(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    lakehouse = Lakehouse(settings)
    pieces = _fake_bronze(lakehouse, "wait_times")
    others = _fake_bronze(lakehouse, "collection_log")
    # An earlier reset that moved the table aside but could not finish removing it.
    leftover = lakehouse.bronze("wait_times").with_name("wait_times.deleting-20261001T000000Z")
    (leftover / "_delta_log").mkdir(parents=True)
    optimized = {"wait_times": {str(OLD): "a"}, "collection_log": {str(OLD): "b"}}
    write_json(lakehouse.optimized, optimized)
    expected = sorted(str(path) for path in [*pieces, leftover])

    with writer_lock(lakehouse, "maintain"):
        assert _main(settings, "reset", "--layer", "bronze", "--dataset", "wait_times") == 2
    capsys.readouterr()
    assert all(path.exists() for path in [*pieces, leftover])
    # A silver reset knows only silver tables.
    assert _main(settings, "reset", "--layer", "silver", "--dataset", "wait_times") == 1

    code, listing = _run(
        capsys, settings, "reset", "--layer", "bronze", "--dataset", "wait_times", "--dry-run"
    )
    assert code == 0
    assert listing["dry_run"] is True
    assert sorted(listing["paths"]) == expected
    assert all(path.exists() for path in [*pieces, leftover])
    assert not lakehouse.runs.exists()  # a dry run writes nothing

    code, record = _run(capsys, settings, "reset", "--layer", "bronze", "--dataset", "wait_times")
    assert code == 0
    assert record["status"] == "succeeded"
    assert sorted(record["counts"]["reset"]["removed"]) == expected
    assert not any(path.exists() for path in [*pieces, leftover])
    assert _leftovers(lakehouse) == []
    assert all(path.exists() for path in others)
    # maintain forgets the reset table's days, so it optimizes them again once resealed.
    assert json.loads(lakehouse.optimized.read_text(encoding="utf-8")) == {
        "collection_log": {str(OLD): "b"}
    }
    saved = RunRecord.load(lakehouse.runs / f"{record['run_id']}.json")
    assert (saved.command, saved.status, saved.peak_rss_bytes) == ("reset", "succeeded", None)


@pytest.mark.skipif(os.name != "nt", reason="POSIX renames a folder while a file in it is open")
def test_reset_fails_cleanly_while_a_reader_holds_a_file(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    lakehouse = Lakehouse(settings)
    pieces = _fake_bronze(lakehouse, "wait_times")
    # The table moves aside first; the open checkpoint file then stops the second move.
    held = lakehouse.checkpoint("wait_times", OLD) / "offsets" / "0"
    with held.open("rb"):
        code, record = _run(
            capsys, settings, "reset", "--layer", "bronze", "--dataset", "wait_times"
        )
    assert code == 1
    assert record["status"] == "failed"
    assert "nothing was removed" in record["errors"][0]["error"]
    assert all(path.exists() for path in pieces)
    assert _leftovers(lakehouse) == []


def test_check_only_loads_duckdbs_delta_extension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Jobs never download: with no extension installed, check says to run setup."""
    empty = tmp_path / "extensions"  # a DuckDB extension folder with nothing in it
    connect = duckdb.connect

    def without_extensions(*args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        # A repository that does not exist: an INSTALL fails at once, offline.
        config = {
            "extension_directory": str(empty),
            "custom_extension_repository": str(tmp_path / "no-repository"),
        }
        return connect(config=config)

    monkeypatch.setattr(duckdb, "connect", without_extensions)
    lakehouse = Lakehouse(Settings(_env_file=None, data_dir=tmp_path / "data"))
    (lakehouse.silver("parks") / "_delta_log").mkdir(parents=True)  # a table to read
    report = CheckReport()
    _check_duckdb(lakehouse, report)
    assert [(problem.table, problem.problem) for problem in report.problems] == [
        ("duckdb", "duckdb_unavailable")
    ]
    assert "run `ridequeues lakehouse setup`" in report.problems[0].detail
    assert not any(empty.rglob("*"))  # nothing was downloaded


def test_status_marks_a_writer_that_is_gone_as_stale(tmp_path: Path) -> None:
    """A hard kill (closed window, taskkill /f) leaves the owner file and a running record."""
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    lakehouse = Lakehouse(settings)
    RunRecord.start(lakehouse, "bronze", {}).save()  # the run says "running"
    owner = lakehouse.root / OWNER_FILE

    def status_with(pid: int, started_at: datetime) -> dict[str, Any]:
        holder = {"pid": pid, "command": "bronze", "started_at": started_at.isoformat()}
        owner.write_text(json.dumps(holder), encoding="utf-8")
        return status(settings, None)  # type: ignore[arg-type]  # no table: no Spark needed

    # The holder runs: this process, which started before it "took the lock".
    report = status_with(os.getpid(), datetime.now(UTC))
    assert report["writer"]["stale"] is False
    assert "stale" not in report["last_run"]

    # The holder is gone.
    ended = subprocess.Popen([sys.executable, "-c", "pass"])
    ended.wait()
    report = status_with(ended.pid, datetime.now(UTC))
    assert (report["writer"]["pid"], report["writer"]["stale"]) == (ended.pid, True)
    assert (report["last_run"]["status"], report["last_run"]["stale"]) == ("running", True)

    # A process that started after the lock was taken only reuses the dead holder's pid.
    report = status_with(os.getpid(), datetime(2000, 1, 1, tzinfo=UTC))
    assert report["writer"]["stale"] is True

    # No owner file: nobody holds the lock, so a run still "running" was killed.
    owner.unlink()
    report = status(settings, None)  # type: ignore[arg-type]
    assert report["writer"] is None
    assert report["last_run"]["stale"] is True


def test_peak_memory_counts_the_process_tree() -> None:
    script = "print('ready', flush=True); import time; time.sleep(60)"
    child = subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "ready"
        with PeakMemory(os.getpid(), interval=0.01) as memory:
            time.sleep(0.2)
        assert memory.samples >= 3
        # This process and the child it started: more than this process alone.
        assert memory.peak > psutil.Process().memory_info().rss

        # The process can end while it is sampled (a JVM that crashed): no error.
        with PeakMemory(child.pid, interval=0.01) as ending:
            time.sleep(0.05)
            child.kill()
            child.wait()
            time.sleep(0.05)
        assert ending.peak > 0
    finally:
        child.kill()
        child.wait()


@pytest.mark.parametrize("silenced", [False, True])
def test_stdout_keeps_only_the_json_when_spark_is_stopped_at_exit(
    tmp_path: Path, silenced: bool
) -> None:
    """On Windows PySpark ends its JVM at exit with taskkill, which writes to stdout.

    The child script stands in for a command run: an exit handler registered
    first (as PySpark's is, when the JVM starts) runs a process that prints, and
    the command's JSON goes to stdout. With the CLI's handler registered after
    it, the printing process inherits the null device instead of stdout.
    """
    script = tmp_path / "command.py"
    script.write_text(
        "import atexit, json, subprocess, sys\n"
        "from ridequeues.lakehouse.cli import _silence_stdout\n"
        "noise = [sys.executable, '-c', \"print('SUCCESS: The process has been terminated.')\"]\n"
        "atexit.register(subprocess.run, noise)\n"
        f"if {silenced}:\n"
        "    atexit.register(_silence_stdout)\n"
        "print(json.dumps({'ok': True}))\n",
        encoding="utf-8",
    )
    done = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=True, cwd=tmp_path
    )
    if silenced:
        assert json.loads(done.stdout) == {"ok": True}
    else:
        assert "SUCCESS" in done.stdout


@pytest.mark.spark
@pytest.mark.integration
def test_each_command_on_a_small_dataset(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)
    waits = len(PARKS) * 2 * RIDES  # two parks, two days

    code, record = _run(capsys, settings, "bronze")
    assert code == 0
    assert (record["command"], record["status"], record["errors"]) == ("bronze", "succeeded", [])
    bronze = record["counts"]["bronze"]
    assert bronze["wait_times"]["rows"] == waits
    assert bronze["collection_log"]["rows"] == len(PARKS) * 2
    assert bronze["parks"]["rows"] == len(PARKS)
    assert bronze["park_registry"]["queries"] == 0  # no file of it has landed
    assert bronze["wait_times"]["sealed"] == [str(OLD)]
    assert record["peak_rss_bytes"] > 0  # the Spark JVM's memory
    saved = RunRecord.load(lakehouse.runs / f"{record['run_id']}.json")
    assert (saved.command, saved.status) == ("bronze", "succeeded")

    code, record = _run(capsys, settings, "silver")
    assert code == 0
    assert list(record["counts"]["silver"]) == list(TABLES)
    assert record["counts"]["silver"]["wait_readings"] == {"version": 0, "rows": waits}

    code, record = _run(capsys, settings, "run")
    assert code == 0
    # Exactly once: bronze finds nothing new; silver is rebuilt as version 1.
    assert all(counts["rows"] == 0 for counts in record["counts"]["bronze"].values())
    assert {table: counts["version"] for table, counts in record["counts"]["silver"].items()} == (
        dict.fromkeys(TABLES, 1)
    )

    code, status = _run(capsys, settings, "status")
    assert code == 0
    wait_times = status["bronze"]["wait_times"]
    assert wait_times["exists"] is True
    assert (wait_times["version"], wait_times["rows"]) == (1, waits)  # one commit per day
    assert wait_times["bytes"] > 0
    assert wait_times["disk_bytes"] > wait_times["bytes"]  # plus the transaction log
    assert (wait_times["vacuum_files"], wait_times["vacuum_bytes"]) == (0, 0)
    assert wait_times["sealed_days"] == {"count": 1, "ranges": [str(OLD)]}
    assert status["bronze"]["park_registry"] == {"exists": False}
    assert status["silver"]["wait_readings"]["rows"] == waits
    assert status["silver"]["parks"]["version"] == 1
    assert status["last_run"]["command"] == "run"
    assert status["writer"] is None

    code, report = _run(capsys, settings, "check")
    assert code == 0
    assert report["problems"] == []
    assert report["tables"]["bronze.wait_times"] == {"rows": waits, "duckdb_rows": waits}

    code, record = _run(capsys, settings, "maintain")
    assert code == 0
    assert {table: list(days) for table, days in record["counts"]["optimized"].items()} == {
        "wait_times": [str(OLD)],
        "collection_log": [str(OLD)],
    }
    assert set(record["counts"]["vacuum"]) == {
        *(f"bronze.{table}" for table in ("wait_times", "collection_log", "parks")),
        *(f"silver.{table}" for table in TABLES),
    }

    code, listing = _run(capsys, settings, "reset", "--layer", "silver", "--dry-run")
    assert code == 0
    # The tables, and part 3c's state and release, which describe them.
    tables = [lakehouse.silver(table) for table in TABLES]
    pieces = [*tables, lakehouse.silver_state, lakehouse.silver_release]
    assert sorted(listing["paths"]) == sorted(str(path) for path in pieces)
    assert all(path.exists() for path in pieces)


@pytest.mark.spark
def test_a_failing_day_makes_bronze_exit_1(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    _land_waits(settings, 160, NEW)
    bad = _land_waits(settings, 160, OLD)
    (bad.parent / "120500000000_c05_corrupt.parquet").write_bytes(b"not a parquet file " * 40)

    code, record = _run(capsys, settings, "bronze", "--dataset", "wait_times")
    assert code == 1
    assert record["status"] == "failed"
    assert [(error["table"], error["day"]) for error in record["errors"]] == [
        ("wait_times", str(OLD))
    ]
    assert "120500000000_c05_corrupt.parquet" in record["errors"][0]["error"]
    assert record["counts"]["bronze"]["wait_times"]["rows"] == RIDES  # today's file still landed
    saved = RunRecord.load(Lakehouse(settings).runs / f"{record['run_id']}.json")
    assert (saved.status, saved.errors) == ("failed", record["errors"])


@pytest.mark.spark
def test_reset_then_bronze_ingests_everything_once_again(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    for day in (OLD, NEW):
        for park_id in PARKS:
            _land_waits(settings, park_id, day)
            _land_log(settings, park_id, day)
    lakehouse = Lakehouse(settings)
    assert (
        _run(capsys, settings, "bronze", "--dataset", "wait_times", "--dataset", "collection_log")[
            0
        ]
        == 0
    )
    assert _rows_per_file(spark, settings, "wait_times") == _raw_rows_per_file(
        settings, "wait_times"
    )
    logs = _rows_per_file(spark, settings, "collection_log")

    code, record = _run(capsys, settings, "reset", "--layer", "bronze", "--dataset", "wait_times")
    assert code == 0
    assert record["counts"]["reset"]["layer"] == "bronze"
    for gone in (
        lakehouse.bronze("wait_times"),
        lakehouse.checkpoints("wait_times"),
        lakehouse.seals("wait_times"),
    ):
        assert not gone.exists(), gone
    assert lakehouse.seal("collection_log", OLD).exists()  # the other table is untouched

    # Table, checkpoints and seals went together, so every file lands again, once.
    code, record = _run(capsys, settings, "bronze", "--dataset", "wait_times")
    assert code == 0
    assert record["counts"]["bronze"]["wait_times"]["sealed"] == [str(OLD)]
    assert _rows_per_file(spark, settings, "wait_times") == _raw_rows_per_file(
        settings, "wait_times"
    )
    assert _rows_per_file(spark, settings, "collection_log") == logs


@pytest.mark.spark
def test_check_finds_each_problem_of_bronze_and_silver(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    landed = {
        (day, park_id): _land_waits(settings, park_id, day)
        for day in (OLD, NEW)
        for park_id in PARKS
    }
    lakehouse = Lakehouse(settings)
    assert _run(capsys, settings, "bronze", "--dataset", "wait_times")[0] == 0
    table = lakehouse.bronze("wait_times").as_posix()

    # An open day's raw file leaves after bronze took its rows.
    landed[(NEW, 160)].unlink()
    # A file in an open day that is not Parquet at all.
    corrupt = landed[(NEW, 51)].parent / "120500000000_c05_corrupt.parquet"
    corrupt.write_bytes(b"not a parquet file " * 40)
    # A checkpoint left behind without its table: bronze would skip what it remembers.
    (lakehouse.checkpoint("parks", None) / "offsets").mkdir(parents=True)

    # The sealed day's checkpoint is deleted: a --reopen would ingest its files again.
    shutil.rmtree(lakehouse.checkpoint("wait_times", OLD))
    # One file's rows leave the sealed day, so the table no longer matches its seal.
    removed = to_raw_relative(str(landed[(OLD, 160)]), settings.raw_dir)
    spark.sql(f"DELETE FROM delta.`{table}` WHERE _source_file = '{removed}'")
    # A late file in the sealed day, which bronze skips until --reopen.
    _land_waits(settings, 160, OLD, minute=30)
    # A new file in today's open day that no bronze run has ingested yet.
    late_today = _land_waits(settings, 51, NEW, minute=30)
    # A silver table with one key twice.
    duplicated = spark.sql(
        "SELECT * FROM VALUES ('c00', 160), ('c00', 160) AS t(cycle_id, park_id)"
    )
    write_table(duplicated, lakehouse.silver("poll_log"))

    code, report = _run(capsys, settings, "check")
    assert code == 1
    found = {
        (problem["table"], problem["day"], problem["problem"]) for problem in report["problems"]
    }
    assert found == {
        ("bronze.wait_times", str(OLD), "checkpoint_missing"),
        ("bronze.wait_times", str(OLD), "seal_mismatch"),
        ("bronze.wait_times", str(OLD), "raw_changed_since_seal"),
        ("bronze.wait_times", str(NEW), "not_in_bronze"),
        ("bronze.wait_times", str(NEW), "missing_from_raw"),
        ("bronze.wait_times", str(NEW), "unreadable_raw_file"),
        ("bronze.parks", None, "orphaned_state"),
        ("silver.poll_log", None, "duplicate_keys"),
    }
    details = {problem["problem"]: problem["detail"] for problem in report["problems"]}
    assert to_raw_relative(str(landed[(NEW, 160)]), settings.raw_dir) in details["missing_from_raw"]
    assert to_raw_relative(str(corrupt), settings.raw_dir) in details["unreadable_raw_file"]
    pending = next(
        problem for problem in report["problems"] if problem["problem"] == "not_in_bronze"
    )
    assert to_raw_relative(str(late_today), settings.raw_dir) in pending["detail"]
    # A hint names the dataset: without --data-dir a pasted command would target data/live.
    prefix = f"ridequeues --data-dir {settings.data_dir.resolve().as_posix()} lakehouse"
    late = next(p for p in report["problems"] if p["problem"] == "raw_changed_since_seal")
    assert f"`{prefix} bronze --dataset wait_times --reopen {OLD}`" in late["detail"]
    # DuckDB reads every table, and counts what Spark counts.
    assert report["tables"]["silver.poll_log"] == {"rows": 2, "duckdb_rows": 2}


@pytest.mark.spark
def test_check_reports_a_table_duckdb_reads_otherwise(spark: SparkSession, tmp_path: Path) -> None:
    """check reads every table again with DuckDB: one it cannot read, one it counts otherwise.

    Both are made by hand: Spark reads a table before DuckDB does in a whole check,
    so a table neither can read never reaches DuckDB there. (The spark fixture
    installed DuckDB's delta extension, as `lakehouse setup` does.)
    """
    lakehouse = Lakehouse(Settings(_env_file=None, data_dir=tmp_path / "data"))
    two = spark.sql("SELECT * FROM VALUES ('c00', 160), ('c01', 160) AS t(cycle_id, park_id)")
    write_table(two, lakehouse.silver("poll_log"))
    broken = lakehouse.silver("parks") / "_delta_log"
    broken.mkdir(parents=True)
    (broken / "00000000000000000000.json").write_text("not a Delta commit\n", encoding="utf-8")

    report = CheckReport(tables={"silver.poll_log": {"rows": 3}, "silver.parks": {"rows": 0}})
    _check_duckdb(lakehouse, report)
    assert {(problem.table, problem.problem) for problem in report.problems} == {
        ("silver.poll_log", "duckdb_mismatch"),
        ("silver.parks", "duckdb_unreadable"),
    }
    assert report.tables["silver.poll_log"] == {"rows": 3, "duckdb_rows": 2}


@pytest.mark.spark
def test_a_day_whose_checkpoint_is_gone_never_lands_twice(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    """Deleting a day's checkpoint but not the table would ingest the day again."""
    for minute in (0, 30):  # two files in today's open day
        _land_waits(settings, 160, NEW, minute=minute)
    lakehouse = Lakehouse(settings)
    assert _run(capsys, settings, "bronze", "--dataset", "wait_times")[0] == 0
    landed = _raw_rows_per_file(settings, "wait_times")
    shutil.rmtree(lakehouse.checkpoint("wait_times", NEW))

    code, record = _run(capsys, settings, "bronze", "--dataset", "wait_times")
    assert code == 1
    assert [(error["table"], error["day"]) for error in record["errors"]] == [
        ("wait_times", str(NEW))
    ]
    assert "reset --layer bronze --dataset wait_times" in record["errors"][0]["error"]
    assert _rows_per_file(spark, settings, "wait_times") == landed  # nothing landed twice

    # However rows come to land twice, check sees it: here the day's rows, appended again.
    table = lakehouse.bronze("wait_times").as_posix()
    spark.read.format("delta").load(table).write.format("delta").mode("append").save(table)
    code, report = _run(capsys, settings, "check")
    assert code == 1
    found = {
        (problem["table"], problem["day"], problem["problem"]) for problem in report["problems"]
    }
    assert found == {
        ("bronze.wait_times", str(NEW), "checkpoint_missing"),
        ("bronze.wait_times", str(NEW), "duplicate_rows"),
    }


@pytest.mark.spark
def test_maintain_optimizes_a_newly_sealed_day_once(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    lakehouse = Lakehouse(settings)
    table = lakehouse.bronze("wait_times")
    _land_waits(settings, 160, OLD)
    assert run_bronze(settings, spark, tables=WAITS, today=OLD).failures == []  # still open
    _land_waits(settings, 160, OLD, minute=30)
    report = run_bronze(settings, spark, tables=WAITS, today=NEW)  # lands it and seals the day
    assert report.sealed == [("wait_times", OLD)]
    partition = table / f"_source_day={OLD}"
    assert len(list(partition.glob("*.parquet"))) == 2  # one data file per run
    stray = partition / STRAY
    stray.write_bytes(b"x" * STRAY_BYTES)
    old = time.time() - 8 * 86_400
    os.utime(stray, (old, old))

    code, status = _run(capsys, settings, "status")
    assert code == 0
    assert status["bronze"]["wait_times"]["vacuum_files"] == 1
    assert status["bronze"]["wait_times"]["vacuum_bytes"] == STRAY_BYTES

    code, record = _run(capsys, settings, "maintain")
    assert code == 0
    assert record["counts"]["optimized"] == {
        "wait_times": {str(OLD): {"files_removed": 2, "files_added": 1}}
    }
    assert record["counts"]["vacuum"] == {"bronze.wait_times": {"files": 1, "bytes": STRAY_BYTES}}
    assert not stray.exists()
    assert list(json.loads(lakehouse.optimized.read_text(encoding="utf-8"))["wait_times"]) == [
        str(OLD)
    ]

    # Nothing is newly sealed and nothing is old enough to delete: no work, no commits.
    version = spark.sql(f"DESCRIBE HISTORY delta.`{table.as_posix()}` LIMIT 1").first()
    code, record = _run(capsys, settings, "maintain")
    assert code == 0
    assert record["counts"]["optimized"] == {}
    assert record["counts"]["vacuum"] == {"bronze.wait_times": {"files": 0, "bytes": 0}}
    history = spark.sql(f"DESCRIBE HISTORY delta.`{table.as_posix()}`").collect()
    assert version is not None and history[0]["version"] == version["version"]
    optimizes = [row for row in history if row["operation"] == "OPTIMIZE"]
    assert len(optimizes) == 1
    assert str(OLD) in optimizes[0]["operationParameters"]["predicate"]


# --- part 3c: refresh and check --against-full ----------------------------------------


def _state(lakehouse: Lakehouse) -> silver_state.SilverState:
    state = silver_state.load_state(lakehouse)
    assert state is not None
    return state


def _modes(record: dict[str, Any] | RunRecord) -> list[str]:
    """What each decision a refresh's record lists chose: incremental, full or none."""
    counts = record.counts if isinstance(record, RunRecord) else record["counts"]
    return [decision["mode"] for decision in counts["refresh"]["decisions"]]


@pytest.mark.spark
@pytest.mark.integration
def test_refresh_lands_bronze_then_brings_silver_up_to_date(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    """The first refresh is a full one, as silver has no state; the next one is incremental.

    A refresh with no new raw file has nothing to do, ``check --against-full`` finds
    the incremental tables equal to a full refresh, and ``--full`` rebuilds silver
    from all of bronze whatever its state.
    """
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)
    waits = len(PARKS) * 2 * RIDES

    code, record = _run(capsys, settings, "refresh")
    assert (code, record["command"], record["status"], record["errors"]) == (
        0,
        "refresh",
        "succeeded",
        [],
    )
    assert record["counts"]["bronze"]["wait_times"]["rows"] == waits
    assert _modes(record) == ["full"]
    assert record["counts"]["refresh"]["decisions"][0]["reason"].startswith("no silver state")
    assert record["counts"]["refresh"]["released"] is True
    assert list(record["counts"]["silver"]) == list(TABLES)
    assert silver_state.read_release(lakehouse) == _state(lakehouse).silver

    # One new poll: an incremental refresh of exactly that poll, a step at a time.
    _land_poll(settings, PARKS[0], NEW, minute=30)
    code, record = _run(capsys, settings, "refresh")
    assert (code, record["status"], record["errors"]) == (0, "succeeded", [])
    assert record["counts"]["bronze"]["wait_times"]["rows"] == RIDES
    refreshed = record["counts"]["refresh"]
    assert _modes(record) == ["incremental"]
    plan = refreshed["decisions"][0]["plan"]
    assert (refreshed["decisions"][0]["resumed"], plan["polls"], plan["timezone_parks"]) == (
        False,
        1,
        [],
    )
    assert list(refreshed["steps"]) == list(STEPS)
    merged = refreshed["steps"]["wait_polls"]
    assert (merged["mode"], merged["rows_deleted"], merged["rows_written"]) == ("merge", 0, RIDES)
    assert refreshed["released"] is True
    assert "silver" not in record["counts"]  # no table was rebuilt from all of bronze
    assert {"refresh.plan", *(f"refresh.{step}" for step in STEPS)} <= set(record["timings"])
    assert not lakehouse.silver_plan.exists()
    assert silver_state.read_release(lakehouse) == _state(lakehouse).silver

    # No new raw file: nothing to do, and nothing changes.
    recorded = lakehouse.silver_state.read_bytes()
    code, record = _run(capsys, settings, "refresh")
    assert (code, _modes(record)) == (0, ["none"])
    assert "steps" not in record["counts"]["refresh"]
    assert lakehouse.silver_state.read_bytes() == recorded

    # The incremental tables are exactly those a full refresh builds.
    code, record = _run(capsys, settings, "check", "--against-full")
    assert (code, record["status"], record["errors"]) == (0, "succeeded", [])
    report = record["counts"]["check"]
    assert (report["ok"], report["complete"], report["against"]) == (True, True, "full")
    assert report["differing_partitions"] == 0
    assert report["silver"] == _state(lakehouse).silver
    assert list(report["tables"]) == list(TABLES)
    readings = report["tables"]["wait_readings"]
    assert readings["incremental_rows"] == readings["full_rows"] == waits + RIDES
    assert readings["partitions"] == [str(OLD), str(NEW)]
    scratch = settings.data_dir / refresh.FULL_CHECK_DIR / "silver"
    assert sorted(path.name for path in scratch.iterdir()) == sorted(TABLES)

    # --full: silver rebuilt from all of bronze, each table in one new version.
    versions = _state(lakehouse).silver
    code, record = _run(capsys, settings, "refresh", "--full")
    assert (code, _modes(record)) == (0, ["full"])
    assert record["counts"]["refresh"]["decisions"][0]["reason"] == "--full"
    assert {table: entry["version"] for table, entry in record["counts"]["silver"].items()} == {
        table: version + 1 for table, version in versions.items()
    }


@pytest.mark.spark
@pytest.mark.integration
def test_check_against_full_finds_a_planted_difference_in_one_partition(
    spark: SparkSession, settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    """A wrong row in one day of an incremental table is found in that day, with samples.

    The row is changed by hand and the state recorded after it, as a refresh with a
    bug would leave silver: the state then vouches for the table, and only a full
    refresh to compare with finds the row. ``--since`` leaves that day out.
    """
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)
    assert _run(capsys, settings, "refresh")[0] == 0
    ride = PARKS[0] * 1000 + 1  # ride 1 waits 5 minutes
    spark.sql(
        f"UPDATE {delta_name(lakehouse.silver('wait_polls'))} SET wait_minutes = 99 "
        f"WHERE park_id = {PARKS[0]} AND ride_id = {ride} AND observed_date_utc = DATE'{OLD}'"
    )
    state = _state(lakehouse)
    silver_state.record(
        lakehouse,
        spark,
        bronze=state.bronze,
        inputs=state.inputs,
        full_refresh_at=state.full_refresh_at,
        released_at=datetime.now(UTC),
    )

    code, record = _run(capsys, settings, "check", "--against-full")

    assert (code, record["status"]) == (1, "failed")
    assert [error["step"] for error in record["errors"]] == ["check"]
    report = record["counts"]["check"]
    assert (report["ok"], report["complete"], report["differing_partitions"]) == (False, True, 1)
    waits = report["tables"]["wait_polls"]
    assert waits["partitions"] == [str(OLD), str(NEW)]
    [difference] = waits["differences"]
    day_rows = len(PARKS) * RIDES
    assert (difference["partition"], difference["incremental_rows"], difference["full_rows"]) == (
        str(OLD),
        day_rows,
        day_rows,
    )
    for side, wait in (("only_in_incremental", 99), ("only_in_full", 5)):
        assert difference[side]["count"] == 1
        [sample] = difference[side]["samples"]
        assert (sample["park_id"], sample["ride_id"], sample["wait_minutes"]) == (
            PARKS[0],
            ride,
            wait,
        )
    others = {name: table for name, table in report["tables"].items() if name != "wait_polls"}
    assert all(not table["differences"] for table in others.values())

    # --since compares the partitions from that day on: the later day matches.
    code, record = _run(capsys, settings, "check", "--against-full", "--since", str(NEW))
    assert (code, record["counts"]["check"]["ok"]) == (0, True)
    assert record["counts"]["check"]["tables"]["wait_polls"]["partitions"] == [str(NEW)]


def test_check_against_full_needs_silvers_state(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    """With no state there are no versions to compare: the check stops before Spark starts."""
    code, record = _run(capsys, settings, "check", "--against-full")

    assert (code, record["status"]) == (1, "failed")
    assert "no state" in record["errors"][0]["error"]
    assert "lakehouse refresh" in record["errors"][0]["error"]
    assert record["peak_rss_bytes"] is None  # no JVM was started
    assert not (settings.data_dir / refresh.FULL_CHECK_DIR).exists()


def test_check_compares_with_one_thing_at_a_time(
    settings: Settings, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    assert _main(settings, "check", "--against-full", "--against-warehouse") == 1
    assert "--against-full" in caplog.text
    assert "--against-warehouse" in caplog.text
    assert capsys.readouterr().out == ""
    assert not Lakehouse(settings).root.exists()


def test_an_isolated_refresh_plans_bronze_then_its_own_units(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Bronze's open queries, then the refresh's plan and steps; with --full, silver's tables.

    ``--max-minutes 0`` stops the run before its first child, once its plan is printed.
    """
    _land_dataset(settings)
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: False)
    bronze = 5  # two days of wait times and of logs, and the park catalogue

    for options, silver, units in (
        ([], [], ["plan", *STEPS]),
        (["--full"], list(TABLES), None),
    ):
        code = _main(settings, "refresh", *options, "--isolated", "--max-minutes", "0")

        printed = capsys.readouterr()
        record = json.loads(printed.out)
        assert (code, record["status"]) == (EXIT_STOPPED, "stopped")
        assert record["isolation"]["children"] == []
        plan = record["isolation"]["plan"]
        assert set(plan["bronze"]) == {"wait_times", "collection_log", "parks"}
        assert (plan["silver"], plan.get("refresh")) == (silver, units)
        assert plan["units"] == bronze + len(silver or units or [])
        assert ("silver, refreshed: plan, parks" in printed.err) == (units is not None)


class _JobEnded(Exception):
    """The parent ended a child's job (for a tested build) as a unit's work was done."""


class _StopAfter(supervisor.Child):
    """An isolated run's child that the guards stop after one unit, as memory pressure would.

    With ``ended``, the job ends once that unit's work is done and before the journal
    records it, as when the parent ends the job for a tested build. With ``inside``,
    the guards stop it inside a unit, once the stored plan lists that step as
    finished: between two steps of an earlier run's plan that the refresh's
    ``plan`` unit finishes.
    """

    def __init__(
        self,
        settings: Settings,
        journal: supervisor.Journal,
        after: Unit | None,
        ended: Unit | None = None,
        inside: str | None = None,
    ) -> None:
        super().__init__(settings, journal, journal.read())
        self.after = after
        self.ended = ended
        self.inside = inside

    def must_stop(self) -> bool:
        stored = refresh.load_plan(Lakehouse(self.settings))
        if self.inside is not None and stored is not None and self.inside in stored.done:
            self.stopped = "memory_pressure"
            return True
        return super().must_stop()

    def done(self, unit: Unit) -> bool:
        if unit == self.ended:
            raise _JobEnded(unit)
        if super().done(unit):
            return True
        if unit == self.after:
            self.stopped = "memory_pressure"
            return True
        return False


def _isolated_refresh(settings: Settings) -> str:
    """Start an isolated refresh as its parent does: the run's journal holds the plan."""
    lakehouse = Lakehouse(settings)
    run_id = RunRecord.start(lakehouse, "refresh", {}).run_id
    units = supervisor.plan(settings, "refresh")
    supervisor.Journal.of(lakehouse, run_id).start(units, reopen=(), deadline=None)
    return run_id


def _child(
    settings: Settings,
    run_id: str,
    after: Unit | None = None,
    ended: Unit | None = None,
    inside: str | None = None,
) -> tuple[RunRecord, _StopAfter]:
    """One child of isolated refresh ``run_id``, in this process: its record, and itself.

    ``after`` is the unit after which the guards stop it, ``ended`` the one whose
    work its job ends after, ``inside`` the step inside a unit (``_StopAfter``).
    """
    lakehouse = Lakehouse(settings)
    journal = supervisor.Journal.of(lakehouse, run_id)
    child = _StopAfter(settings, journal, after, ended, inside)
    record = RunRecord.start(lakehouse, "refresh", {})
    run = _Run(settings, record, child=child)
    try:
        _refresh(run, argparse.Namespace(lakehouse_command="refresh", as_child=run_id, full=False))
    except _JobEnded:
        assert ended is not None
    else:
        assert ended is None, f"the job was to end after {ended}"
    finally:
        run.close()
    assert record.errors == []
    return record, child


@pytest.mark.spark
@pytest.mark.integration
def test_an_isolated_refreshs_children_go_on_where_the_last_one_stopped(
    spark: SparkSession,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Each child runs the units no earlier child finished, and a full refresh never mixes.

    A refresh's units are bronze's queries, its plan, then ``refresh.STEPS``. A full
    refresh (silver has no state yet) writes its tables as units of their own, so a
    later child builds only the rest. An incremental refresh's later child takes up
    the stored plan after the steps the journal lists. When the plan has been set
    aside in between (here: the code changed, so the fingerprint), the full refresh
    that follows rebuilds every table, the incremental steps' included.
    """
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)

    run_id = _isolated_refresh(settings)
    first, child = _child(settings, run_id, after=Unit("silver", "poll_log"))
    assert (child.stopped, _modes(first)) == ("memory_pressure", ["full"])
    assert list(first.counts["silver"]) == ["parks", "poll_log"]
    assert silver_state.load_state(lakehouse) is None
    second, child = _child(settings, run_id)
    assert (child.stopped, child.remaining, _modes(second)) == (None, [], ["full"])
    assert list(second.counts["silver"]) == list(TABLES)[2:]  # on the first child's two
    assert second.counts["refresh"]["released"] is True
    assert silver_state.read_release(lakehouse) == _state(lakehouse).silver

    _land_poll(settings, PARKS[0], NEW, minute=30)
    before = _state(lakehouse)
    run_id = _isolated_refresh(settings)
    first, child = _child(settings, run_id, after=Unit("refresh", "wait_polls"))
    assert (child.stopped, _modes(first)) == ("memory_pressure", ["incremental"])
    assert list(first.counts["refresh"]["steps"]) == ["parks", "poll_log", "wait_polls"]
    assert _state(lakehouse) == before
    assert lakehouse.silver_plan.exists()
    second, child = _child(settings, run_id)
    assert (child.remaining, _modes(second)) == ([], ["incremental"])
    assert second.counts["refresh"]["decisions"][0]["resumed"] is True
    assert list(second.counts["refresh"]["steps"]) == list(STEPS[3:])
    assert second.counts["refresh"]["released"] is True
    assert not lakehouse.silver_plan.exists()
    code, record = _run(capsys, settings, "check", "--against-full")
    assert (code, record["counts"]["check"]["ok"]) == (0, True)

    _land_poll(settings, PARKS[1], NEW, minute=30)
    run_id = _isolated_refresh(settings)
    first, _ = _child(settings, run_id, after=Unit("refresh", "poll_log"))
    assert list(first.counts["refresh"]["steps"]) == ["parks", "poll_log"]
    inputs = silver_state.fingerprint_inputs
    monkeypatch.setattr(
        silver_state, "fingerprint_inputs", lambda *args: {**inputs(*args), "edited": True}
    )
    second, child = _child(settings, run_id)
    assert (child.remaining, _modes(second)) == ([], ["full"])
    assert "fingerprint" in second.counts["refresh"]["decisions"][0]["reason"]
    assert list(second.counts["silver"]) == list(TABLES)  # parks and poll_log rebuilt too
    assert _state(lakehouse).inputs["edited"] is True


@pytest.mark.spark
@pytest.mark.integration
def test_a_fresh_plan_never_inherits_another_plans_finished_steps(
    spark: SparkSession,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A step is skipped only when the plan being followed finished it, whatever the journal says.

    An isolated run stops part way and leaves its plan. The next run lands new
    bronze, and its first child finishes the stored plan, but the parent ends the
    job (a tested build) once the release has recorded the state and before the
    journal says so. Its next child plans the run's own bronze afresh and is
    stopped after that plan's first step; the journal lists every step but the
    release, all of them the other plan's. The last child must still follow the
    fresh plan through every step it has not done, or the state would vouch for
    rows silver never got (the 3c-A review's finding 1).
    """
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)
    assert _run(capsys, settings, "refresh")[0] == 0  # a full refresh: no state yet

    _land_poll(settings, PARKS[0], NEW, minute=30)
    _child(settings, _isolated_refresh(settings), after=Unit("refresh", "wait_polls"))
    assert lakehouse.silver_plan.exists()  # the stopped run's plan

    _land_poll(settings, PARKS[1], NEW, minute=30)
    run_id = _isolated_refresh(settings)
    _child(settings, run_id, ended=Unit("refresh", "release"))
    _child(settings, run_id, after=Unit("refresh", "parks"))
    _, child = _child(settings, run_id)

    assert child.remaining == []
    assert not lakehouse.silver_plan.exists()
    assert _state(lakehouse).bronze == silver_state.pin(settings, spark).bronze
    code, record = _run(capsys, settings, "check", "--against-full")
    assert (code, record["counts"]["check"]["differing_partitions"]) == (0, 0)


@pytest.mark.spark
@pytest.mark.integration
def test_a_refresh_finishes_an_earlier_runs_plan_then_plans_its_own_bronze(
    spark: SparkSession,
    settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A plan a stopped run left is finished first, inside the ``plan`` unit; then the run plans.

    Without the second plan, the poll the run has just landed would wait for the
    next refresh (the 3c-A review's finding 3). The guards are still asked between
    the earlier plan's steps: a child stopped there leaves the ``plan`` unit, and
    the plan with the steps it finished, to the next child. A run without
    children does the same: two decisions in its record, and the earlier plan's
    steps (only those its plan had left) under ``earlier``.
    """
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    _land_dataset(settings)
    lakehouse = Lakehouse(settings)
    assert _run(capsys, settings, "refresh")[0] == 0
    _land_poll(settings, PARKS[0], NEW, minute=30)
    stopped = _isolated_refresh(settings)
    _child(settings, stopped, after=Unit("refresh", "wait_polls"))

    _land_poll(settings, PARKS[1], NEW, minute=30)
    run_id = _isolated_refresh(settings)
    first, child = _child(settings, run_id, inside="complete_polls")
    assert child.stopped == "memory_pressure"
    assert Unit("refresh", "plan") in child.remaining
    assert list(first.counts["refresh"]["earlier"]["steps"]) == ["complete_polls"]
    stored = refresh.load_plan(lakehouse)
    assert stored is not None
    assert (stored.run_id, stored.done) == (stopped, STEPS[:4])
    second, child = _child(settings, run_id)
    assert child.remaining == []
    resumed, own = second.counts["refresh"]["decisions"]
    assert (resumed["resumed"], resumed["plan"]["run_id"], resumed["plan"]["done"]) == (
        True,
        stopped,
        list(STEPS[:4]),
    )
    assert (own["mode"], own["resumed"], own["plan"]["polls"]) == ("incremental", False, 1)
    assert list(second.counts["refresh"]["earlier"]["steps"]) == list(STEPS[4:])
    assert list(second.counts["refresh"]["steps"]) == list(STEPS)
    assert _state(lakehouse).bronze == silver_state.pin(settings, spark).bronze

    _land_poll(settings, PARKS[0], NEW, minute=40)
    stopped = _isolated_refresh(settings)
    _child(settings, stopped, after=Unit("refresh", "parks"))
    _land_poll(settings, PARKS[1], NEW, minute=40)
    code, record = _run(capsys, settings, "refresh")
    assert (code, _modes(record)) == (0, ["incremental", "incremental"])
    refreshed = record["counts"]["refresh"]
    assert (refreshed["earlier"]["run_id"], list(refreshed["earlier"]["steps"])) == (
        stopped,
        list(STEPS[1:]),
    )
    assert list(refreshed["steps"]) == list(STEPS)
    assert refreshed["released"] is True
    assert {"refresh.earlier.release", "refresh.release"} <= set(record["timings"])
    assert not lakehouse.silver_plan.exists()
    assert _state(lakehouse).bronze == silver_state.pin(settings, spark).bronze
    code, record = _run(capsys, settings, "check", "--against-full")
    assert (code, record["counts"]["check"]["differing_partitions"]) == (0, 0)


@pytest.mark.spark  # the spark-windows CI job runs it: job objects are Windows'
def test_an_isolated_check_against_full_hands_its_comparisons_to_a_second_child(
    settings: Settings,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A Spark child builds the scratch full refresh, a table a unit; a fresh child compares.

    The parent reads silver's state (a stand-in here) and plans; stand-in children log
    their units under a 300 MB cap, so no JVM starts. DuckDB gets the whole cap only
    in a process that holds no JVM (``supervisor.FRESH_CHILD``).
    """
    monkeypatch.setenv("RQ_LAKEHOUSE_MEMORY_LIMIT", "300m")
    monkeypatch.setattr(supervisor, "SAMPLE_SECONDS", 0.1)
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: False)
    state = silver_state.SilverState(
        fingerprint="stand-in",
        inputs={},
        bronze=dict.fromkeys(BRONZE_INPUTS),
        silver=dict.fromkeys(TABLES, 3),
        full_refresh_at=datetime.now(UTC),
    )
    silver_state.save_state(Lakehouse(settings), state)
    log = tmp_path / "units.log"
    checks: list[str] = []

    def stand_in(
        settings: Settings, command: str, run_id: str, *, live: bool, against: str = "warehouse"
    ) -> list[str]:
        checks.append(against)
        return [sys.executable, "-c", CHECK_CHILD, str(settings.data_dir), run_id, str(log)]

    monkeypatch.setattr(supervisor, "child_command", stand_in)

    code = _main(settings, "check", "--against-full", "--isolated")

    printed = capsys.readouterr()
    record = json.loads(printed.out)
    assert (code, record["status"], record["errors"]) == (0, "succeeded", [])
    assert checks == ["full"]
    logged = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    children = list(dict.fromkeys(pid for pid, *_ in logged))
    assert len(children) == 2
    assert [unit for pid, *unit in logged if pid == children[0]] == [
        ["silver", table, None] for table in TABLES
    ]
    assert [unit for pid, *unit in logged if pid == children[1]] == [
        ["compare", table, None] for table in TABLES
    ]
    outcomes = [child["outcome"] for child in record["isolation"]["children"]]
    assert outcomes == ["handed over", "succeeded"]
    assert "Isolated lakehouse check against a full refresh" in printed.err  # the plan
    assert record["counts"]["check"]["complete"] is False  # the stand-ins compared nothing
    assert record["counts"]["check"]["silver"] == state.silver
