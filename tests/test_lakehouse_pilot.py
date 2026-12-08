"""The pilot: a measured sample of the work before a backfill (3b spec Section 2, "Pilot").

``lakehouse pilot`` ingests one sealed day of each busy source and each small
source whole, then builds silver, all into a scratch lakehouse
(``lakehouse-pilot/``), and reports what it measured: files, rows and seconds per
source with both rates, the job's peak committed and resident memory, the JVM's
metaspace and code cache, guard stops, the page file, and a full-backfill estimate:
each source's files in the compaction manifest times the seconds per file measured.
Part 3c adds one full ``ride_versions`` build and an incremental refresh after 5
and after 60 minutes of synthetic polls, each timed (3c spec Section 4).

The plan, refusal and clean-up tests need no Spark. One test runs the whole pilot
on a small generated demo in this process, on the session the ``spark`` fixture
started; another runs it isolated, with stand-in children (no JVM) under a 300 MB
cap, as the guards tests do, so the parent builds its report from what its
children reported.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq
import pytest

from ridequeues import cli
from ridequeues.compaction import compact_raw
from ridequeues.config import Settings
from ridequeues.demo import generate_demo
from ridequeues.lakehouse import guards, pilot, silver_state, supervisor
from ridequeues.lakehouse.layout import Lakehouse, write_json
from ridequeues.lakehouse.pilot import PILOT_DIR
from ridequeues.lakehouse.refresh import STEPS
from ridequeues.lakehouse.silver import TABLES
from ridequeues.lakehouse.sources import SOURCES, day_files
from ridequeues.lakehouse.supervisor import Unit

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

TODAY = datetime.now(UTC).date()
SEAL_AFTER_DAYS = 2  # the default, set for every test: bronze seals a day older than this
SEALED = TODAY - timedelta(days=SEAL_AFTER_DAYS + 1)  # the newest day bronze seals today
PLENTY = 2**40  # bytes of available RAM: room for any cap and reserve
ATOMIC_FILES = "ridequeues.atomic_files"  # one of the module 2 follow-ups (PR #6)
DEMO_PARKS = (160, 64)  # Europe/Berlin and America/New_York: one and two UTC days a local day
DEMO_DAYS = 4  # local days up to today, so SEALED is the demo's first day
DEMO_RIDES = 4

# Every field of the report, and of its parts.
REPORT = {
    "folder",
    "isolated",
    "cpu",
    "sources",
    "skipped",
    "silver",
    "refresh",
    "memory",
    "stops",
    "page_file",
    "extrapolation",
}
SOURCE = {"day", "files", "rows", "seconds", "files_per_second", "rows_per_second"}
RIDE_VERSIONS = {"input_rows", "rows", "seconds", "rows_per_second"}
REFRESHED = {"mode", "polls", "rows", "seconds", "plan_seconds", "steps"}
# What the stand-in children below report for the pilot's timed units.
TIMED_STAND_INS = {
    "ride_versions": {"input_rows": 100, "rows": 10, "seconds": 2.0, "rows_per_second": 50.0},
    **{
        name: {
            "mode": "incremental",
            "polls": 2,
            "rows": 8,
            "seconds": 3.0,
            "plan_seconds": 1.0,
            "steps": {"parks": 2.0},
        }
        for name in pilot.TIMED[1:]
    },
}
MEMORY = {
    "cap_bytes",
    "peak_committed_bytes",
    "peak_resident_bytes",
    "cap_reached",
    "metaspace",
    "code_cache",
}
PAGE_FILE = {"start_bytes", "end_bytes", "change_bytes"}
EXTRAPOLATION = {"files_from", "sources", "seconds"}
ESTIMATE = {"files", "seconds_per_file", "seconds"}

# A stand-in child of an isolated pilot: the real child command line, run through
# cli.main, with bronze-then-silver replaced by work that needs no Spark. It seals
# each busy day as bronze does, in the lakehouse its settings name (the pilot's,
# or the parent would find no seal), and reports 100 rows in 2 s per bronze unit,
# 10 rows in 1 s per silver table, and TIMED_STAND_INS for each timed unit. It
# finishes every unit, so the real timed work after it finds none left.
CHILD = """
import sys
from ridequeues import cli
from ridequeues.lakehouse import cli as lakehouse, guards
from ridequeues.lakehouse.bronze import BronzeReport, QueryResult, record_bronze
from ridequeues.lakehouse.layout import Lakehouse, write_json
from ridequeues.lakehouse.sources import SOURCES, day_files

guards.available_memory = lambda: 2**40  # no memory pressure, whatever this PC has free
TIMED = __TIMED__

def work(run, args):
    for unit in run.child.remaining:
        if unit.layer == "bronze":
            if unit.day is not None:
                files = day_files(run.settings.raw_dir, SOURCES[unit.table], unit.day)
                seal = Lakehouse(run.settings).seal(unit.table, unit.day)
                write_json(seal, {"files": len(files)})
            query = QueryResult(unit.table, unit.day, rows=100, seconds=2.0)
            record_bronze(run.record, BronzeReport(queries=[query]), [unit.table])
        elif unit.layer == "pilot":
            run.record.counts.setdefault("timed", {})[unit.table] = TIMED[unit.table]
        else:
            run.record.counts.setdefault("silver", {})[unit.table] = {"version": 0, "rows": 10}
            run.record.timings[f"silver.{unit.table}"] = 1.0
        if run.child.done(unit):
            return

lakehouse._bronze_then_silver = work
sys.exit(cli.main(sys.argv[1:]))
""".replace("__TIMED__", repr(TIMED_STAND_INS))


@pytest.fixture
def demo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """A generated demo of two parks ending today, compacted so the manifest counts its files.

    The CLI runs from a folder without a .env file.
    """
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("RQ_LAKEHOUSE_SEAL_AFTER_DAYS", str(SEAL_AFTER_DAYS))
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", is_demo=True)
    generate_demo(settings, days=DEMO_DAYS, park_ids=DEMO_PARKS, ride_limit=DEMO_RIDES)
    compact_raw(settings)
    return settings


def _main(settings: Settings, *args: str) -> int:
    return cli.main(["--data-dir", str(settings.data_dir), "lakehouse", *args])


def _folders(settings: Settings, dataset: str, *days: object, park: int | None = 1) -> None:
    """Empty day folders of a raw dataset, which is all a pilot's plan reads."""
    parent = settings.raw_dir / dataset
    if park is not None:
        parent = parent / f"park_id={park}"
    for day in days:
        (parent / f"dt={day}").mkdir(parents=True)


def _hide_module_2(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the module 2 follow-ups missing, whatever this checkout holds."""
    # A None entry makes importlib.util.find_spec report the module as missing.
    monkeypatch.setitem(sys.modules, ATOMIC_FILES, None)


def _fake_bronze(lakehouse: Lakehouse, table: str = "wait_times") -> list[Path]:
    """Folders shaped like one bronze table's coupled pieces: table, checkpoints, seals."""
    (lakehouse.bronze(table) / "_delta_log").mkdir(parents=True)
    (lakehouse.bronze(table) / "_delta_log" / "00000000000000000000.json").write_text("{}")
    offsets = lakehouse.checkpoint(table, SEALED) / "offsets"
    offsets.mkdir(parents=True)
    (offsets / "0").write_text("v1")
    write_json(lakehouse.seal(table, SEALED), {"files": 1, "rows": 2, "distinct_source_files": 1})
    return [lakehouse.bronze(table), lakehouse.checkpoints(table), lakehouse.seals(table)]


def _recorded(lakehouse: Lakehouse) -> dict[str, int]:
    """The silver versions the lakehouse's state records."""
    state = silver_state.load_state(lakehouse)
    assert state is not None
    return state.silver


def _assert_fields(report: dict[str, Any]) -> None:
    """The report has every field, and its parts theirs."""
    assert set(report) == REPORT
    assert report["sources"]
    for measured in report["sources"].values():
        assert set(measured) == SOURCE
    assert set(report["memory"]) == MEMORY
    for area in ("metaspace", "code_cache"):
        measured = report["memory"][area]
        assert measured is None or set(measured) == {"peak_bytes", "max_bytes"}
    assert set(report["page_file"]) == PAGE_FILE
    assert set(report["extrapolation"]) == EXTRAPOLATION
    for estimate in report["extrapolation"]["sources"].values():
        assert set(estimate) == ESTIMATE
    assert set(report["silver"]) == {"tables", "seconds"}
    assert list(report["silver"]["tables"]) == list(TABLES)
    for table in report["silver"]["tables"].values():
        assert set(table) == {"rows", "seconds"}
    assert list(report["refresh"]) == list(pilot.TIMED)
    assert set(report["refresh"]["ride_versions"]) == RIDE_VERSIONS
    for name in pilot.TIMED[1:]:
        assert set(report["refresh"][name]) == REFRESHED


def _assert_extrapolation(report: dict[str, Any], settings: Settings) -> None:
    """Each source's estimate is its files in the manifest times the measured seconds per file."""
    extrapolation = report["extrapolation"]
    assert extrapolation["files_from"] == "compaction manifest"
    assert set(extrapolation["sources"]) == set(report["sources"])
    for table, estimate in extrapolation["sources"].items():
        measured = report["sources"][table]
        dataset = settings.raw_dir / SOURCES[table].dataset
        # compact_raw saw every file, so the manifest counts every one in a day folder.
        assert estimate["files"] == len(list(dataset.rglob("dt=*/*.parquet")))
        assert estimate["seconds_per_file"] == pytest.approx(
            measured["seconds"] / measured["files"]
        )
        assert estimate["seconds"] == pytest.approx(
            estimate["files"] * estimate["seconds_per_file"], abs=1e-3
        )
    # A busy source's history is more than the day measured.
    busy = "wait_times"
    assert extrapolation["sources"][busy]["files"] > report["sources"][busy]["files"]
    total = sum(estimate["seconds"] for estimate in extrapolation["sources"].values())
    assert extrapolation["seconds"] == pytest.approx(total, abs=1e-3)


def test_the_plan_takes_each_busy_sources_newest_sealed_day_and_each_small_source_whole(
    tmp_path: Path,
) -> None:
    settings = Settings(
        _env_file=None, data_dir=tmp_path / "data", lakehouse_seal_after_days=SEAL_AFTER_DAYS
    )
    older = SEALED - timedelta(days=2)
    _folders(settings, "wait_times", older, SEALED, SEALED + timedelta(days=1), TODAY)
    _folders(settings, "collection_log", SEALED - timedelta(days=1), park=2)
    _folders(settings, "weather", TODAY)  # too new to be sealed
    _folders(settings, "parks", TODAY, park=None)  # a small source goes whole, whatever its days

    planned = pilot.plan(settings, today=TODAY)

    assert planned.units == [
        Unit("bronze", "wait_times", SEALED),
        Unit("bronze", "collection_log", SEALED - timedelta(days=1)),
        Unit("bronze", "parks"),
        *(Unit("silver", table) for table in TABLES),
        # Then, each a unit: one full ride_versions build, and a refresh after 5 and
        # after 60 minutes of synthetic polls (3c spec Section 4).
        Unit("pilot", "ride_versions"),
        Unit("pilot", "after_5_minutes"),
        Unit("pilot", "after_60_minutes"),
    ]
    landed = {"wait_times", "collection_log", "parks", "weather"}
    assert planned.skipped == {
        "weather": f"no day folder older than the seal window ({SEALED} or earlier)",
        **{table: "no raw day folder" for table in SOURCES if table not in landed},
    }

    # --day takes that day of each busy source that has it.
    earlier = pilot.plan(settings, day=older, today=TODAY)
    assert [unit for unit in earlier.units if unit.layer == "bronze"] == [
        Unit("bronze", "wait_times", older),
        Unit("bronze", "parks"),
    ]
    assert earlier.skipped["collection_log"] == f"no day folder for {older}"


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--day", str(SEALED + timedelta(days=1))], "is not sealed yet"),
        ([], "Nothing for the pilot to measure"),
    ],
)
def test_a_pilot_with_no_sealed_day_to_measure_is_refused_before_anything_starts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    arguments: list[str],
    message: str,
) -> None:
    monkeypatch.chdir(tmp_path)  # no .env file here
    monkeypatch.setenv("RQ_LAKEHOUSE_SEAL_AFTER_DAYS", str(SEAL_AFTER_DAYS))
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    _folders(settings, "wait_times", SEALED + timedelta(days=1))  # the only day: not sealed yet
    (settings.data_dir / "demo.json").write_text("{}", encoding="utf-8")

    assert _main(settings, "pilot", *arguments) == 1

    assert message in caplog.text
    assert capsys.readouterr().out == ""
    assert not (settings.data_dir / PILOT_DIR).exists()  # no lock, no record, no Spark


@pytest.mark.parametrize(
    ("arguments", "message"),
    [([], "demo.json"), (["--isolated"], "demo.json"), (["--live"], "PR #6")],
)
def test_a_dataset_without_demo_json_needs_live_which_needs_the_module_2_follow_ups(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    arguments: list[str],
    message: str,
) -> None:
    """D21 stands for the pilot too: only --live runs it on what may be the live dataset."""
    monkeypatch.chdir(tmp_path)
    live = tmp_path / "data" / "live"
    (live / "raw" / "wait_times" / "park_id=1" / f"dt={SEALED}").mkdir(parents=True)
    _hide_module_2(monkeypatch)

    assert cli.main(["--data-dir", str(live), "lakehouse", "pilot", *arguments]) == 1

    assert message in caplog.text
    assert capsys.readouterr().out == ""
    assert not (live / PILOT_DIR).exists()


def test_start_over_empties_only_the_pilots_lakehouse_and_keeps_its_run_records(
    tmp_path: Path,
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    scratch = pilot.pilot_settings(settings)
    assert scratch.lakehouse_dir == settings.data_dir / PILOT_DIR
    assert scratch.raw_dir == settings.raw_dir  # it reads the dataset's own raw files
    lakehouse, real = Lakehouse(scratch), Lakehouse(settings)
    pieces = _fake_bronze(lakehouse)
    lakehouse.silver("parks").mkdir(parents=True)
    pieces.append(lakehouse.silver("parks"))
    earlier = lakehouse.runs / "20261022T120000Z-0123abcd.json"
    write_json(earlier, {"command": "pilot"})
    kept = _fake_bronze(real)

    pilot.start_over(scratch)

    assert [piece for piece in pieces if piece.exists()] == []
    assert sorted(lakehouse.root.rglob("*.deleting-*")) == []
    assert earlier.is_file()
    assert all(piece.exists() for piece in kept)
    # Never the real lakehouse, even when asked.
    with pytest.raises(ValueError, match=PILOT_DIR):
        pilot.start_over(settings)
    assert all(piece.exists() for piece in kept)


@pytest.mark.spark
def test_the_pilot_measures_a_demo_and_extrapolates_from_the_manifest(
    spark: SparkSession, demo: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    code = _main(demo, "pilot")

    captured = capsys.readouterr()
    record = json.loads(captured.out)
    assert (code, record["command"], record["status"]) == (0, "pilot", "succeeded")
    assert record["errors"] == []
    report = record["counts"]["pilot"]
    _assert_fields(report)
    assert (report["isolated"], report["cpu"], report["stops"]) == (False, None, [])
    assert report["folder"] == (demo.data_dir / PILOT_DIR).absolute().as_posix()
    assert set(report["sources"]) == {"wait_times", "collection_log", "parks"}
    assert set(report["skipped"]) == set(SOURCES) - set(report["sources"])
    for table in ("wait_times", "collection_log"):
        files = day_files(demo.raw_dir, SOURCES[table], SEALED)
        measured = report["sources"][table]
        assert measured["day"] == str(SEALED)
        assert measured["files"] == len(files) > 0
        assert measured["rows"] == sum(
            pq.read_metadata(demo.raw_dir / name).num_rows for name in files
        )
        assert measured["seconds"] > 0
        assert measured["files_per_second"] == pytest.approx(
            measured["files"] / measured["seconds"], abs=1e-3
        )
        assert measured["rows_per_second"] == pytest.approx(
            measured["rows"] / measured["seconds"], abs=1e-3
        )
    parks = report["sources"]["parks"]
    assert (parks["day"], parks["files"], parks["rows"]) == (None, 1, len(DEMO_PARKS))
    silver = report["silver"]
    assert silver["tables"]["parks"]["rows"] == len(DEMO_PARKS)
    assert all(table["seconds"] > 0 for table in silver["tables"].values())
    # One full ride_versions build, from the silver just built.
    rides = report["refresh"]["ride_versions"]
    assert rides["input_rows"] == silver["tables"]["wait_polls"]["rows"]
    assert rides["rows"] == silver["tables"]["ride_versions"]["rows"]
    assert rides["seconds"] > 0
    assert rides["rows_per_second"] == pytest.approx(
        rides["input_rows"] / rides["seconds"], abs=1e-3
    )
    # Each park polls again every 5 minutes: 1 and then 12 synthetic polls a park, each
    # refreshed incrementally, exactly those polls.
    for minutes in pilot.REFRESH_MINUTES:
        measured = report["refresh"][f"after_{minutes}_minutes"]
        polls = minutes * 60 // demo.poll_interval_seconds * len(DEMO_PARKS)
        assert (measured["mode"], measured["polls"]) == ("incremental", polls)
        assert measured["rows"] >= polls  # every synthetic poll lists a ride at least
        assert list(measured["steps"]) == list(STEPS)
        assert measured["seconds"] == pytest.approx(
            measured["plan_seconds"] + sum(measured["steps"].values()), abs=0.01
        )
    memory = report["memory"]
    assert memory["peak_resident_bytes"] > 0  # the Spark JVM's, sampled
    # No job in this process, so no cap and no committed peak.
    assert (memory["cap_bytes"], memory["peak_committed_bytes"], memory["cap_reached"]) == (
        None,
        None,
        None,
    )
    assert memory["metaspace"]["peak_bytes"] > 0
    assert memory["code_cache"]["peak_bytes"] > 0
    page_file = report["page_file"]
    assert page_file["change_bytes"] == page_file["end_bytes"] - page_file["start_bytes"]
    _assert_extrapolation(report, demo)
    # The pilot's own lakehouse holds everything; the dataset's lakehouse is untouched,
    # and the synthetic polls went to the pilot's bronze only, never to raw/.
    assert not demo.lakehouse_dir.exists()
    assert not [path for path in demo.raw_dir.rglob("*") if pilot.SYNTHETIC in path.name]
    scratch = Lakehouse(pilot.pilot_settings(demo))
    assert (scratch.runs / f"{record['run_id']}.json").is_file()
    assert scratch.seal("wait_times", SEALED).is_file()
    assert silver_state.read_release(scratch) == _recorded(scratch)  # the last refresh's
    assert "Lakehouse pilot" in captured.err  # the summary
    assert "ride_versions in full:" in captured.err
    assert "after 60 minutes of synthetic polls:" in captured.err


@pytest.mark.spark  # the spark-windows CI job runs it: job objects are Windows'
def test_an_isolated_pilot_reports_what_its_children_measured_and_the_jobs_memory(
    demo: Settings, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("RQ_LAKEHOUSE_MEMORY_LIMIT", "300m")
    monkeypatch.setenv("RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES", "0")  # never wait for memory
    # The children import the sources registry, so pyarrow, so numpy, whose OpenBLAS
    # commits a buffer for each of its threads (one a CPU) as it loads: past 300 MB
    # on a 20-CPU PC. One thread keeps the stand-ins small.
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "1")
    monkeypatch.setattr(supervisor, "POLL_SECONDS", 0.1)
    monkeypatch.setattr(supervisor, "SAMPLE_SECONDS", 0.1)
    monkeypatch.setattr(guards, "available_memory", lambda: PLENTY)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: False)
    real_command = supervisor.child_command

    def stand_in(settings: Settings, command: str, run_id: str, *, live: bool) -> list[str]:
        line = real_command(settings, command, run_id, live=live)
        assert line[1:3] == ["-m", "ridequeues.cli"]
        return [line[0], "-c", CHILD, *line[3:]]

    monkeypatch.setattr(supervisor, "child_command", stand_in)

    code = _main(demo, "pilot", "--isolated")

    captured = capsys.readouterr()
    record = json.loads(captured.out)
    assert (code, record["status"], record["errors"]) == (0, "succeeded", [])
    children = record["isolation"]["children"]
    assert [(child["exit_code"], child["outcome"]) for child in children] == [(0, "succeeded")]
    report = record["counts"]["pilot"]
    _assert_fields(report)
    assert (report["isolated"], report["cpu"], report["stops"]) == (True, "idle", [])
    files = len(day_files(demo.raw_dir, SOURCES["wait_times"], SEALED))
    assert report["sources"]["wait_times"] == {
        "day": str(SEALED),
        "files": files,
        "rows": 100,
        "seconds": 2.0,
        "files_per_second": files / 2.0,
        "rows_per_second": 50.0,
    }
    assert report["sources"]["parks"]["files"] == 1
    assert report["silver"] == {
        "tables": {table: {"rows": 10, "seconds": 1.0} for table in TABLES},
        "seconds": 6.0,
    }
    assert report["refresh"] == TIMED_STAND_INS
    memory = report["memory"]
    assert (memory["cap_bytes"], memory["cap_reached"]) == (300 * 2**20, False)
    assert memory["peak_resident_bytes"] > 0
    if os.name == "nt":
        assert 0 < memory["peak_committed_bytes"] < memory["cap_bytes"]
    else:
        assert memory["peak_committed_bytes"] is None  # no job object off Windows
    assert (memory["metaspace"], memory["code_cache"]) == (None, None)  # no child started a JVM
    assert isinstance(report["page_file"]["start_bytes"], int)
    assert isinstance(report["page_file"]["end_bytes"], int)
    _assert_extrapolation(report, demo)
    assert not demo.lakehouse_dir.exists()
    assert "Isolated lakehouse pilot" in captured.err  # the plan, before the first child
    assert "Lakehouse pilot in" in captured.err  # the summary, at the end
