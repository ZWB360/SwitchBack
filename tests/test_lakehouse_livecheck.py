"""The live check: a pinned warehouse version, the two-sided ledger, and the comparison.

``lakehouse check --live --against-warehouse`` compares silver with the published
warehouse on exactly the raw files that warehouse loaded (part 3b's spec Section
5). Most tests of part 1 (pinning, the selection and the ledger) share one
dataset built with the real pipeline, in the order the live service would
produce it:

1. raw files in all nine datasets dbt reads, then a first warehouse build, whose
   version stays pinned from then on;
2. bronze lands every file and seals every day;
3. a poll file lands late in a sealed day, with three files no bronze source can
   read: one outside any day folder, one with a hidden name and one in a day
   folder that is not a date; then a second build, incremental;
4. a file newer than that build lands, and bronze takes it.

So the second version's inputs hold a file bronze lacks (the late one) and three
it can never read, and bronze holds one the warehouse has not loaded.

Part 2 builds silver from exactly a version's inputs and compares it with that
version, partition by partition, in DuckDB. The whole check runs through the CLI
on the edge-case dataset (``lakehouse_fixtures.py``), where silver must match
dbt everywhere, and on a small dataset with a renamed ride (``--since``). Each
kind of difference the comparison must find is planted in a stand-in for a
silver table: dbt's own rows, written to Parquet by DuckDB in silver's types,
then changed.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager, redirect_stderr, redirect_stdout
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from lakehouse_fixtures import build_edge_case_dataset

from ridequeues import cli
from ridequeues.compaction import RAW_DATASETS
from ridequeues.config import Settings, bytes_from
from ridequeues.ingestion.contracts import (
    CYCLE_LOG_SCHEMA,
    initialize_optional_raw,
    write_optional,
)
from ridequeues.ingestion.storage import (
    WAIT_TIMES_SCHEMA,
    initialize_raw,
    write_collection_log,
    write_parks,
    write_wait_times,
)
from ridequeues.lakehouse import duckdb_delta, guards, livecheck, supervisor
from ridequeues.lakehouse.bronze import run_bronze
from ridequeues.lakehouse.cli import EXIT_STOPPED, MODULE_2_FOLLOW_UPS
from ridequeues.lakehouse.equivalence import _MEMORY, TABLES, tied_groups
from ridequeues.lakehouse.layout import DEMO_MARKER, Lakehouse, RunRecord, write_json, writer_lock
from ridequeues.lakehouse.livecheck import (
    SELECTION_SCHEMA,
    UNITS,
    CheckContext,
    CheckFiles,
    CheckScope,
    Files,
    HoldRefused,
    Mismatch,
    Mismatches,
    Pinned,
    SelectionRefused,
    build_silver,
    check_units,
    compare_table,
    delta_source,
    duckdb_memory,
    ledger,
    manifest_selection,
    open_version,
    pin_version,
    readable_day,
)
from ridequeues.lakehouse.sources import SOURCES
from ridequeues.lakehouse.supervisor import Unit
from ridequeues.warehouse import build_warehouse, published_database

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

PARK = 601
D1, D2, D3 = date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 3)
TODAY = date(2026, 10, 9)  # bronze's "today": every day is more than two days old, so sealed
# The datasets that stay in bronze, each with its park folder (None: it has none).
LIGHT = {
    "weather": PARK,
    "operating_hours": PARK,
    "cycle_log": None,
    "holidays": None,
    "ride_overrides": PARK,
}
# A raw file's path and the day bronze reads it in; None where no bronze source reads it.
READABLE = [
    ("wait_times", "wait_times/park_id=601/dt=2026-10-01/120000_c1_ab.parquet", D1),
    ("cycle_log", "cycle_log/dt=2026-10-02/x.parquet", D2),  # a day source without park folders
    ("holidays", "holidays/dt=2026-10-03/x.parquet", D3),  # a small source reads every day
    ("ride_overrides", "ride_overrides/park_id=5/dt=2026-10-01/x.parquet", D1),
    # Outside any day folder: a stray file, and the empty placeholders beside the days.
    ("wait_times", "wait_times/park_id=601/stray.parquet", None),
    ("wait_times", "wait_times/_schema.parquet", None),
    ("weather", "weather/stray.parquet", None),
    # A dt= folder whose name is not a date.
    ("wait_times", "wait_times/park_id=601/dt=2026-10-1/x.parquet", None),
    ("cycle_log", "cycle_log/dt=unknown/x.parquet", None),
    ("cycle_log", "cycle_log/dt=2026-02-30/x.parquet", None),
    ("cycle_log", "cycle_log/dt=20261001/x.parquet", None),
    # Hidden names, which Spark skips.
    ("wait_times", "wait_times/park_id=601/dt=2026-10-01/_x.parquet", None),
    ("wait_times", "wait_times/park_id=601/dt=2026-10-01/.x.parquet", None),
    # The other layout: park folders where the source has none, and the reverse.
    ("cycle_log", "cycle_log/park_id=1/dt=2026-10-01/x.parquet", None),
    ("wait_times", "wait_times/dt=2026-10-01/x.parquet", None),
    # Below the day folder, where bronze's seals do not look.
    ("wait_times", "wait_times/park_id=601/dt=2026-10-01/sub/x.parquet", None),
    # Not a bronze source (evidence is part 3c), and not *.parquet to Spark.
    ("evidence", "evidence/park_id=601/dt=2026-10-01/x.parquet", None),
    ("wait_times", "wait_times/park_id=601/dt=2026-10-01/x.PARQUET", None),
]
# Ways a manifest can stop matching what a version loaded, with the reason given.
CHANGES = {
    "sha256": ("UPDATE batches SET sha256 = '0' WHERE batch_id = :batch", "another sha256"),
    "source_count": (
        "UPDATE batches SET source_count = source_count + 1 WHERE batch_id = :batch",
        "another source_count",
    ),
    # A compacted/ folder made again from scratch gives every batch a new id.
    "recreated": ("DELETE FROM batches WHERE batch_id = :batch", "not in the manifest"),
    "file_lost": (
        "DELETE FROM source_files WHERE path = "
        "(SELECT min(path) FROM source_files WHERE batch_id = :batch)",
        "source files in the manifest",
    ),
}
# The edge-case dataset's first day, as bronze's "today": no day is old enough to seal.
EDGE_TODAY = date(2026, 8, 31)
# A ride's row in the edge-case dataset's first poll, and a reading on the day New
# York's clocks go back.
FIRST_POLL = "cycle_id = 'c000' AND park_id = 601 AND ride_id = 701"
FALL_BACK_READING = (
    "park_id = 602 AND ride_id = 801 AND observed_at = TIMESTAMPTZ '2026-11-01 05:30:00+00'"
)
# A stand-in child of an isolated check: it logs each unit instead of doing it.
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


@dataclass(frozen=True)
class Story:
    """The shared dataset; paths are relative to ``raw/``, as the manifest names them."""

    settings: Settings
    first: Pinned  # the first build, pinned before the second was published
    first_inputs: frozenset[str]  # every raw *.parquet when each build compacted
    second_inputs: frozenset[str]
    late: str
    stray: str
    hidden: str
    undated: str
    newer: str


@pytest.fixture(scope="module")
def story(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Story]:
    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("live"), is_demo=True)
    write_parks([_park_row(_at(D1))], settings, _at(D1), "cat")
    write_optional(settings, "park_registry", [_registry_row(_at(D1))], _at(D1), "reg")
    for day in (D1, D2):
        _poll(settings, _at(day))
    for dataset, park_id in LIGHT.items():
        write_optional(settings, dataset, [_light_row(_at(D1))], _at(D1), "c-light", park_id)
    initialize_raw(settings)  # the empty _schema.parquet beside each dataset's days
    initialize_optional_raw(settings)
    build_warehouse(settings)
    first_inputs = _raw_parquet(settings)
    first = pin_version(settings)
    try:
        assert run_bronze(settings, spark, today=TODAY).failures == []
        late_at = _at(D1, minute=30)
        late = write_wait_times(_waits(late_at, "c-late"), settings, PARK, late_at, "c-late")
        stray = _write(settings, f"wait_times/park_id={PARK}/stray.parquet", _waits(_at(D2), "s"))
        hidden = _write(
            settings, f"wait_times/park_id={PARK}/dt={D2}/_hidden.parquet", _waits(_at(D2), "h")
        )
        undated = "cycle_log/dt=2026-10-1/undated.parquet"
        _write(settings, undated, [_light_row(_at(D1))], CYCLE_LOG_SCHEMA)
        build_warehouse(settings)
        second_inputs = _raw_parquet(settings)
        newer = write_wait_times(_waits(_at(D3), "c-new"), settings, PARK, _at(D3), "c-new")
        assert run_bronze(settings, spark, today=TODAY).failures == []
        yield Story(
            settings=settings,
            first=first,
            first_inputs=first_inputs,
            second_inputs=second_inputs,
            late=_relative(settings, late),
            stray=stray,
            hidden=hidden,
            undated=undated,
            newer=_relative(settings, newer),
        )
    finally:
        first.close()


@pytest.mark.parametrize(("dataset", "path", "day"), READABLE)
def test_readable_day_follows_bronze_globs(dataset: str, path: str, day: date | None) -> None:
    assert readable_day(dataset, path) == day


def test_pin_version_attaches_the_named_version_read_only(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    _version_file(settings, "v1.duckdb", holds="v1")
    _pointer(settings, {"version": "v1", "database": "v1.duckdb", "built_at": "now"})

    with pin_version(settings) as pinned:
        assert (pinned.version, pinned.database) == ("v1", _versions(settings) / "v1.duckdb")
        assert pinned.to_json()["version"] == "v1"
        assert pinned.db.execute("SELECT version FROM warehouse_metadata").fetchone() == ("v1",)
        # Without a spill folder DuckDB never writes one into the working folder.
        assert _setting(pinned.db, "temp_directory") == ""
        assert _setting(pinned.db, "TimeZone") == "UTC"
        with pytest.raises(duckdb.Error, match="read-only"):
            pinned.db.execute("CREATE TABLE written AS SELECT 1")
    with pin_version(settings, spill=tmp_path / "spill") as pinned:
        assert Path(_setting(pinned.db, "temp_directory")) == tmp_path / "spill"


def test_the_checks_duckdb_never_draws_a_progress_bar(tmp_path: Path) -> None:
    """Standard output holds the run record only.

    DuckDB draws a progress bar on standard output for any query over 2 seconds
    when it was imported where ``__main__`` has no file, as under ``python -c``
    (probed: a redirected stdout gets the bar too). So the script runs that way.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path)
    _version_file(settings, "v1.duckdb", holds="v1")
    _pointer(settings, {"version": "v1", "database": "v1.duckdb"})
    script = "\n".join(
        [
            "import sys, duckdb",
            "from pathlib import Path",
            "from ridequeues.config import Settings",
            "from ridequeues.lakehouse.livecheck import pin_version",
            "shown = \"SELECT current_setting('enable_progress_bar')\"",
            "print(duckdb.connect().execute(shown).fetchone()[0])",
            "with pin_version(Settings(_env_file=None, data_dir=Path(sys.argv[1]))) as pinned:",
            "    print(pinned.db.execute(shown).fetchone()[0])",
        ]
    )

    shown = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)], capture_output=True, text=True, check=True
    )

    assert shown.stdout.split() == ["True", "False"]  # DuckDB's default there, then the check's


def test_pin_version_refuses_when_it_cannot_hold_the_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without its hard link nothing keeps the version's file for a long check: stop at once.

    The publisher deletes versions an hour after six newer ones (about an hour
    at the live cadence), and a live check's comparison runs hours later.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    _version_file(settings, "v1.duckdb", holds="v1")
    _pointer(settings, {"version": "v1", "database": "v1.duckdb"})
    hold = tmp_path / "data" / "lakehouse-check" / "pinned"

    def refuse(source: object, target: object) -> None:
        raise OSError(1, "Incorrect function")  # as a file system without hard links says

    monkeypatch.setattr(livecheck.os, "link", refuse)

    with pytest.raises(HoldRefused, match="hard link") as refused:
        pin_version(settings, hold=hold)
    assert "v1.duckdb" in str(refused.value)
    assert list(hold.iterdir()) == []
    assert (_versions(settings) / "v1.duckdb").is_file()  # the version itself is untouched


@pytest.mark.parametrize(
    ("pointer", "error", "match"),
    [
        (None, FileNotFoundError, "No published warehouse"),
        ({"database": "v1.duckdb"}, ValueError, "version"),
        ({"version": "v1", "database": "../v1.duckdb"}, ValueError, "not a database"),
        ({"version": "v2", "database": "v2.duckdb"}, FileNotFoundError, "missing"),
        # The pointer must name the version the database says it holds.
        ({"version": "v0", "database": "v1.duckdb"}, ValueError, "holds version 'v1'"),
    ],
)
def test_pin_version_refuses_a_bad_pointer(
    tmp_path: Path, pointer: dict[str, Any] | None, error: type[Exception], match: str
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    _version_file(settings, "v1.duckdb", holds="v1")
    if pointer is not None:
        _pointer(settings, pointer)

    with pytest.raises(error, match=match):
        pin_version(settings)


@pytest.mark.spark
@pytest.mark.integration
def test_a_pinned_version_outlives_the_next_publish(story: Story) -> None:
    """The second build published a new version; the pinned one still reads its own file."""
    settings, first = story.settings, story.first
    current = json.loads((settings.warehouse_dir / "current.json").read_text(encoding="utf-8"))

    assert current["version"] != first.version
    assert published_database(settings).name == current["database"] != first.database.name
    assert first.database == _versions(settings) / f"{first.version}.duckdb"
    metadata = first.db.execute("SELECT version, incremental FROM warehouse_metadata").fetchone()
    assert metadata == (first.version, False)
    assert first.to_json()["database"] == str(first.database)


@pytest.mark.spark
@pytest.mark.integration
def test_the_selection_is_exactly_what_each_version_loaded(story: Story, tmp_path: Path) -> None:
    settings = story.settings
    first = _selection(manifest_selection(settings, story.first, tmp_path / "first"))
    with pin_version(settings) as pinned:
        path = manifest_selection(settings, pinned, tmp_path / "second")
        incremental = pinned.db.execute("SELECT incremental FROM warehouse_metadata").fetchone()
        version = pinned.version
    second = _selection(path)

    assert set(first) == story.first_inputs
    assert set(second) == story.second_inputs
    assert story.newer not in second  # it landed after the second build
    # The second build was incremental: it copied the first version, whose batches it
    # kept, so the first version's files are there under the same batches.
    assert incremental == (True,)
    assert {name: second[name] for name in first} == first
    for name, (dataset, rows, _) in second.items():
        assert dataset == name.split("/")[0]
        assert rows == pq.read_metadata(settings.raw_dir / name).num_rows, name
    placeholders = [name for name in second if name.rsplit("/", 1)[1] == "_schema.parquet"]
    assert len(placeholders) == len(RAW_DATASETS)
    assert all(second[name][1] == 0 for name in placeholders)
    assert pq.read_schema(path).metadata[b"ridequeues.version"] == version.encode()


@pytest.mark.spark
@pytest.mark.integration
@pytest.mark.parametrize("change", list(CHANGES))
def test_a_batch_the_manifest_does_not_match_is_refused(
    story: Story, tmp_path: Path, change: str
) -> None:
    statement, reason = CHANGES[change]
    settings = _published_copy(story.settings, tmp_path / "copy")
    with closing(sqlite3.connect(settings.data_dir / "compacted" / "manifest.sqlite")) as db:
        # The first build's first poll: the second build loaded it as its predecessor did.
        query = "SELECT batch_id FROM batches WHERE dataset = 'wait_times' ORDER BY created_at"
        (batch,) = db.execute(query).fetchone()
        db.execute(statement, {"batch": batch})
        db.commit()
    scratch = tmp_path / "scratch"

    with pin_version(settings) as pinned, pytest.raises(SelectionRefused) as refused:
        manifest_selection(settings, pinned, scratch)
    assert batch in str(refused.value)
    assert reason in str(refused.value)
    assert list(scratch.iterdir()) == []  # no selection, and no partial file


@pytest.mark.spark
@pytest.mark.integration
def test_the_ledger_finds_each_gap_and_a_reopen_fills_the_missing_day(
    story: Story, spark: SparkSession, tmp_path: Path
) -> None:
    settings = story.settings
    with pin_version(settings) as pinned:
        selection = manifest_selection(settings, pinned, tmp_path / "second")
    loaded = Counter(
        name.split("/")[0]
        for name in story.second_inputs
        if pq.read_metadata(settings.raw_dir / name).num_rows
    )

    before = ledger(spark, settings, selection)

    assert before.missing_in_bronze == {"wait_times": {D1: Files(1, (story.late,))}}
    assert before.reopen == {"wait_times": (D1,)}  # a late file: it landed after the seal
    assert before.never_readable == {
        "wait_times": Files(2, tuple(sorted((story.hidden, story.stray)))),
        "cycle_log": Files(1, (story.undated,)),
    }
    assert before.newer_than_warehouse == {"wait_times": Files(1, (story.newer,))}
    assert before.row_count_mismatches == {}
    assert not before.ready
    # Every dataset dbt reads has files with rows; the _schema placeholders have none.
    assert before.loaded == {dataset: loaded[dataset] for dataset in SOURCES}
    unread = {"wait_times": 3, "cycle_log": 1}  # the late file and the never-readable ones
    assert before.matched == {name: count - unread.get(name, 0) for name, count in loaded.items()}
    found = json.loads(json.dumps(before.to_json()))
    assert found["missing_in_bronze"] == {
        "wait_times": {str(D1): {"count": 1, "paths": [story.late]}}
    }
    assert found["reopen"] == {"wait_times": [str(D1)]}

    reopened = run_bronze(settings, spark, tables=["wait_times"], reopen=[D1], today=TODAY)
    assert reopened.failures == []
    after = ledger(spark, settings, selection)

    assert (after.missing_in_bronze, after.reopen) == ({}, {})
    # Bronze's _source_file is the manifest's path, character for character: every
    # readable file with rows is matched.
    unread = {"wait_times": 2, "cycle_log": 1}
    assert after.matched == {name: count - unread.get(name, 0) for name, count in loaded.items()}
    assert after.never_readable == before.never_readable
    assert after.newer_than_warehouse == before.newer_than_warehouse
    assert not after.ready  # the never-readable files still stop it

    # The first version loaded none of those: bronze holds all its inputs, and two newer files.
    first = ledger(spark, settings, manifest_selection(settings, story.first, tmp_path / "first"))
    assert first.ready
    assert first.newer_than_warehouse == {
        "wait_times": Files(2, tuple(sorted((story.late, story.newer))))
    }
    assert first.matched == first.loaded


@pytest.mark.spark
@pytest.mark.integration
def test_a_file_with_other_rows_in_bronze_is_a_mismatch(
    story: Story, spark: SparkSession, tmp_path: Path
) -> None:
    """Per-file row counts: here the selection claims one more row than the file has."""
    settings = story.settings
    with pin_version(settings) as pinned:
        selection = pq.read_table(manifest_selection(settings, pinned, tmp_path))
    day_folder = f"wait_times/park_id={PARK}/dt={D2}/"
    target = min(
        name
        for name in selection["path"].to_pylist()
        if name.startswith(day_folder) and not name.startswith(day_folder + "_")
    )
    rows = pq.read_metadata(settings.raw_dir / target).num_rows
    claimed = [
        count + (name == target)
        for name, count in zip(
            selection["path"].to_pylist(), selection["row_count"].to_pylist(), strict=True
        )
    ]
    tampered = selection.set_column(2, "row_count", pa.array(claimed, pa.int64()))
    pq.write_table(tampered, tmp_path / "tampered.parquet")

    result = ledger(spark, settings, tmp_path / "tampered.parquet")

    assert result.row_count_mismatches == {
        "wait_times": Mismatches(1, (Mismatch(target, rows + 1, rows),))
    }
    assert not result.ready
    assert result.to_json()["row_count_mismatches"]["wait_times"]["examples"] == [
        {"path": target, "warehouse_rows": rows + 1, "bronze_rows": rows}
    ]


# --- Part 2: silver from the selection, the comparison, and triage -----------------


@dataclass(frozen=True)
class Checked:
    """One ``lakehouse check --against-warehouse`` run through the CLI."""

    settings: Settings
    code: int
    record: dict[str, Any]  # the run record it printed
    summary: str  # what it printed to stderr

    @property
    def report(self) -> dict[str, Any]:
        report: dict[str, Any] = self.record["counts"]["check"]
        return report


@pytest.fixture(scope="module")
def edge(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    """The edge-case dataset and its dbt warehouse, marked as a demo dataset (no Spark)."""
    settings = build_edge_case_dataset(tmp_path_factory.mktemp("edge"))
    (settings.data_dir / DEMO_MARKER).write_text("{}", encoding="utf-8")
    return settings


@pytest.fixture(scope="module")
def edge_checked(spark: SparkSession, edge: Settings) -> Checked:
    """Bronze for the edge-case dataset, then the whole check of its published version."""
    assert run_bronze(edge, spark, today=EDGE_TODAY).failures == []
    return _check(edge)


@pytest.fixture(scope="module")
def renamed(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Settings:
    """Three days of one park, a poll a day; its first ride is renamed on the second day."""
    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("renamed"), is_demo=True)
    (settings.data_dir / DEMO_MARKER).write_text("{}", encoding="utf-8")
    write_parks([_park_row(_at(D1))], settings, _at(D1), "cat")
    for day, name in ((D1, "Old name"), (D2, "New name"), (D3, "New name")):
        _poll(settings, _at(day), first_name=name)
    initialize_raw(settings)
    initialize_optional_raw(settings)
    build_warehouse(settings)
    assert run_bronze(settings, spark, today=TODAY).failures == []
    return settings


@pytest.mark.spark
@pytest.mark.integration
def test_silver_from_the_selection_matches_the_edge_case_warehouse(
    edge_checked: Checked, spark: SparkSession
) -> None:
    """A demo dataset needs no --live; every partition of every table matches dbt's."""
    checked, settings = edge_checked, edge_checked.settings
    report = checked.report

    assert checked.code == 0, checked.summary
    assert (checked.record["status"], checked.record["errors"]) == ("succeeded", [])
    assert (report["ok"], report["complete"]) == (True, True)
    current = json.loads((settings.warehouse_dir / "current.json").read_text(encoding="utf-8"))
    assert report["version"]["version"] == current["version"]
    assert report["ledger"]["ready"]
    tables = report["tables"]
    assert list(tables) == list(TABLES)
    assert {name: table["differences"] for name, table in tables.items()} == dict.fromkeys(
        TABLES, []
    )
    # Park 605's last poll has a log row without a time: a partition with no day,
    # matched across the two sides as one.
    assert tables["poll_log"]["partitions"][0] is None
    assert tables["complete_polls"]["partitions"][0] is None
    assert tables["parks"]["partitions"] == [601, 602, 603, 604, 606, 607]  # one per park
    with _version(settings) as db:
        for name, spec in TABLES.items():
            rows = db.execute(f"SELECT count(*) FROM {spec.relation}").fetchone()
            assert tables[name]["silver_rows"] == tables[name]["dbt_rows"] == rows[0], name
    # The orderings dbt leaves open are compared on their stable columns only.
    assert {name: table["tied_groups"] for name, table in tables.items()} == {
        **dict.fromkeys(TABLES, 0),
        "poll_log": 1,
        "wait_polls": 1,
    }
    files = CheckFiles(settings)
    for name in TABLES:
        assert (files.silver / name / "_delta_log").is_dir(), name
    assert not any(files.pinned.glob("*"))  # the hold on the version ended with the run
    assert "matches" in checked.summary


@pytest.mark.spark
@pytest.mark.integration
def test_one_park_is_compared_but_silver_is_built_from_every_park(
    edge_checked: Checked, spark: SparkSession
) -> None:
    """Ride 9001 is listed by parks 601 and 602 at one instant.

    Its reading's first receipt is park 601's, received twice and in two parks,
    only when silver reads both parks' files: comparing park 601 alone must still
    build silver from every park.
    """
    checked = _check(edge_checked.settings, "--parks", "601")
    report = checked.report

    assert checked.code == 0, checked.summary
    assert report["scope"] == {"parks": [601], "since": None}
    assert {name: table["differences"] for name, table in report["tables"].items()} == (
        dict.fromkeys(TABLES, [])
    )
    assert report["tables"]["parks"]["partitions"] == [601]
    with _version(checked.settings) as db:
        shared = db.execute(
            "SELECT park_id, poll_count, park_collision FROM fact_wait_observation "
            "WHERE ride_id = 9001"
        ).fetchall()
        readings = db.execute(
            "SELECT count(*) FROM fact_wait_observation WHERE park_id = 601"
        ).fetchone()
    assert shared == [(601, 2, True)]
    assert report["tables"]["wait_readings"]["dbt_rows"] == readings[0]
    silver = CheckFiles(checked.settings).silver / "wait_polls"
    parks = spark.read.format("delta").load(str(silver)).select("park_id").distinct().collect()
    assert sorted(row["park_id"] for row in parks) == [601, 602, 603, 604, 605, 607]


@pytest.mark.spark
@pytest.mark.integration
def test_since_compares_later_partitions_of_silver_built_from_every_day(
    renamed: Settings, spark: SparkSession
) -> None:
    """After a rename, a third day's poll is the park's third, in the version begun the day before."""
    checked = _check(renamed, "--since", str(D3))
    report = checked.report

    assert checked.code == 0, checked.summary
    assert report["scope"] == {"parks": None, "since": str(D3)}
    tables = report["tables"]
    for name in ("poll_log", "wait_polls", "complete_polls", "wait_readings"):
        assert tables[name]["partitions"] == [str(D3)], name
    assert tables["ride_versions"]["partitions"] == []  # every version began earlier
    assert tables["parks"]["partitions"] == [PARK]  # --since chooses days, and parks have none
    assert all(table["differences"] == [] for table in tables.values())
    silver = CheckFiles(renamed).silver
    polls = spark.read.format("delta").load(str(silver / "complete_polls"))
    assert [row["poll_sequence"] for row in polls.orderBy("observed_at").collect()] == [1, 2, 3]
    versions = spark.read.format("delta").load(str(silver / "ride_versions"))
    first_ride = versions.where(f"ride_id = {PARK * 10}").orderBy("valid_from").collect()
    assert [(row["ride_name"], row["valid_from"].date()) for row in first_ride] == [
        ("Old name", D1),
        ("New name", D2),
    ]


@pytest.mark.integration
def test_a_partition_without_a_day_in_silver_only_is_reported(
    edge: Settings, tmp_path: Path
) -> None:
    """An inner join on the day would drop it: dbt has no wait times row without a time.

    No day can place it, so ``--since`` keeps it; ``--parks`` still chooses its rows.
    """
    planted = f"SELECT * REPLACE (NULL::TIMESTAMPTZ AS observed_at) FROM mapped WHERE {FIRST_POLL}"
    with _version(edge) as db:
        silver = _stand_in(db, "wait_polls", tmp_path, extra=planted)
        result = compare_table(db, "wait_polls", silver)
        later = compare_table(db, "wait_polls", silver, CheckScope(since=date(2026, 11, 1)))
        elsewhere = compare_table(db, "wait_polls", silver, CheckScope(parks=(602,)))

    [difference] = result.differences
    assert difference.partition is None
    assert (difference.silver_rows, difference.dbt_rows) == (1, None)
    assert (difference.only_in_silver.count, difference.only_in_dbt.count) == (1, 0)
    [row] = difference.only_in_silver.samples
    assert (row["cycle_id"], row["ride_id"], row["observed_at"]) == ("c000", 701, None)
    assert result.partitions[0] is None
    assert result.silver_rows == result.dbt_rows + 1
    assert later.partitions == (None, date(2026, 11, 1))
    assert [difference.partition for difference in later.differences] == [None]
    assert elsewhere.differences == ()
    assert None not in elsewhere.partitions


@pytest.mark.integration
def test_duplicated_and_missing_rows_with_equal_counts_are_found_by_the_hash(
    edge: Settings, tmp_path: Path
) -> None:
    """Silver holds one poll twice and lacks another; the warehouse the other way round.

    The day's row counts are equal, and so would be an XOR of the rows' hashes,
    where each pair cancels out: only a sum of the hashes tells the two apart.
    """
    first, second = (f"cycle_id = '{cycle}' AND park_id = 601" for cycle in ("c000", "c005"))
    with _version(edge) as db:
        silver = _stand_in(
            db,
            "complete_polls",
            tmp_path,
            keep=f"NOT ({second})",
            extra=f"SELECT * FROM mapped WHERE {first}",
        )
    copy = _edited_copy(
        edge,
        tmp_path / "copy",
        f"DELETE FROM int_complete_polls WHERE {first}",
        f"INSERT INTO int_complete_polls SELECT * FROM int_complete_polls WHERE {second}",
    )

    with _version(edge, copy) as db:
        result = compare_table(db, "complete_polls", silver)

    [difference] = result.differences
    assert difference.partition == date(2026, 9, 1)
    assert difference.silver_rows == difference.dbt_rows  # the counts alone see nothing
    assert (difference.only_in_silver.count, difference.only_in_dbt.count) == (2, 2)
    assert [row["cycle_id"] for row in difference.only_in_silver.samples] == ["c000", "c000"]
    assert [row["cycle_id"] for row in difference.only_in_dbt.samples] == ["c005", "c005"]
    assert result.silver_rows == result.dbt_rows


@pytest.mark.integration
def test_the_edge_case_warehouse_has_one_tied_group_per_open_ordering(edge: Settings) -> None:
    """The failed poll logged twice at one time, and the ride listed twice in one payload.

    Found in the pinned version's raw tables, in DuckDB alone, as the comparison
    child finds them before it compares a table.
    """
    with _version(edge) as db:
        assert tied_groups(db, TABLES["poll_log"]) == 1
        assert db.execute("SELECT * FROM temp.tied").fetchall() == [("c090", 601)]
        assert tied_groups(db, TABLES["wait_polls"]) == 1
        assert db.execute("SELECT * FROM temp.tied").fetchall() == [("c065", 601, 731)]


@pytest.mark.spark
@pytest.mark.integration
def test_the_check_ingests_a_file_that_landed_in_an_open_day_before_the_publish(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Bronze ran; then a poll landed today, and the next build published a version with it.

    The check pins the newest version, whose compaction listed every file that
    had landed, while bronze listed today's folder before the poll: on its own,
    bronze lacks the poll (the 3b review's open-day race). So the check runs
    bronze's open queries once it has pinned the version, before the ledger.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", is_demo=True)
    settings.data_dir.mkdir()
    (settings.data_dir / DEMO_MARKER).write_text("{}", encoding="utf-8")
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    write_parks([_park_row(_at(D1))], settings, _at(D1), "cat")
    _poll(settings, _at(D1))  # a day old enough to seal
    _poll(settings, now - timedelta(minutes=10))  # today: a day bronze leaves open
    initialize_raw(settings)
    initialize_optional_raw(settings)
    assert run_bronze(settings, spark).failures == []  # today's date: D1 is sealed
    late = now - timedelta(minutes=5)
    _poll(settings, late)  # after bronze listed today's folder, before the next build
    build_warehouse(settings)

    checked = _check(settings)

    assert checked.code == 0, checked.summary
    report = checked.report
    assert report["ledger"]["ready"]
    assert report["ledger"]["missing_in_bronze"] == {}
    assert {name: table["differences"] for name, table in report["tables"].items()} == (
        dict.fromkeys(TABLES, [])
    )
    assert report["tables"]["wait_polls"]["dbt_rows"] == 6  # three polls of two rides
    bronze = checked.record["counts"]["bronze"]
    assert bronze["wait_times"]["days"][str(late.date())] == 2  # the late poll's rows
    assert bronze["collection_log"]["days"][str(late.date())] == 1
    assert str(D1) not in bronze["wait_times"]["days"]  # sealed, so not run again


@pytest.mark.spark
@pytest.mark.integration
def test_silver_holds_only_the_files_the_pinned_version_loaded(
    story: Story, spark: SparkSession, tmp_path: Path
) -> None:
    """Bronze also holds polls the first version never loaded; silver leaves them out."""
    settings, first = story.settings, story.first
    selection = manifest_selection(settings, first, tmp_path)

    build_silver(spark, settings, selection, tmp_path / "silver")

    duckdb_delta.load(first.db)
    results = {
        name: compare_table(first.db, name, delta_source(tmp_path / "silver" / name))
        for name in TABLES
    }
    assert {name: result.differences for name, result in results.items()} == dict.fromkeys(
        TABLES, ()
    )
    assert results["wait_polls"].dbt_rows > 0

    def cycles(path: Path) -> set[str]:
        rows = spark.read.format("delta").load(str(path)).select("cycle_id").distinct()
        return {row["cycle_id"] for row in rows.collect()}

    assert "c-new" in cycles(Lakehouse(settings).bronze("wait_times"))
    assert cycles(tmp_path / "silver" / "wait_polls") == {"c011200", "c021200"}


@pytest.mark.integration
def test_a_ride_key_the_incremental_build_left_behind_is_dbt_incremental_drift(
    edge: Settings, tmp_path: Path
) -> None:
    """The published fact keeps a ride_key its own dim_ride no longer gives; silver's is right.

    Another reading differs in silver itself: that difference has no such cause.
    """
    changed_wait = f"CASE WHEN {FALL_BACK_READING} THEN wait_minutes + 1 ELSE wait_minutes END"
    with _version(edge) as db:
        silver = _stand_in(db, "wait_readings", tmp_path, edits={"wait_minutes": changed_wait})
        row = db.execute(
            "SELECT min(observation_key) FROM fact_wait_observation WHERE park_id = 601 "
            "AND ride_key IS NOT NULL AND CAST(observed_at AS DATE) = DATE '2026-09-01'"
        ).fetchone()
    stale = row[0]
    copy = _edited_copy(
        edge,
        tmp_path / "copy",
        f"UPDATE fact_wait_observation SET ride_key = md5('stale') WHERE observation_key = '{stale}'",
    )

    with _version(edge, copy) as db:
        result = compare_table(db, "wait_readings", silver)

    by_day = {difference.partition: difference for difference in result.differences}
    assert set(by_day) == {date(2026, 9, 1), date(2026, 11, 1)}
    drifted, other = by_day[date(2026, 9, 1)], by_day[date(2026, 11, 1)]
    assert (drifted.drift, drifted.explained) == (1, True)
    assert [row["observation_key"] for row in drifted.only_in_dbt.samples] == [stale]
    assert [row["observation_key"] for row in drifted.only_in_silver.samples] == [stale]
    assert (other.drift, other.explained) == (0, False)
    assert (other.only_in_silver.count, other.only_in_dbt.count) == (1, 1)
    [reading] = result.drifted
    assert (reading.observation_key, reading.partition) == (stale, date(2026, 9, 1))
    assert reading.stored == (_md5("stale"),)
    assert reading.rejoined == (drifted.only_in_silver.samples[0]["ride_key"],)
    assert result.to_json()["drift"]["readings"] == 1


@pytest.mark.parametrize(
    ("cap", "expected"),
    [
        ("4500m", "2799MiB"),  # the default cap
        ("6g", "4032MiB"),
        ("8g", "5568MiB"),
        ("2g", "960MiB"),
        ("1g", "256MiB"),  # the floor
        ("300m", "256MiB"),  # the floor, under the stand-in children's cap
    ],
)
def test_duckdb_gets_three_quarters_of_what_the_process_leaves(
    tmp_path: Path, cap: str, expected: str
) -> None:
    """The cap counts all a comparison child commits; ``memory_limit`` binds only DuckDB's pool.

    The child commits about 700 MB before DuckDB holds any data (numpy's OpenBLAS
    buffers), and DuckDB allocates beside its limit too. With the cap less 512 MB
    as DuckDB's limit, the first live check's comparison child reached the cap 11
    seconds into ``wait_polls`` (walkthrough K8). The small caps check the rule's
    arithmetic only: at live size they would leave DuckDB too little beside its
    limit (K8).
    """
    settings = Settings(_env_file=None, data_dir=tmp_path, lakehouse_memory_limit=cap)

    assert duckdb_memory(settings) == expected
    assert _MEMORY.fullmatch(expected)  # the form open_version accepts
    with duckdb.connect() as db:
        db.execute(f"SET memory_limit = '{expected}'")  # and DuckDB itself
    if cap == "4500m":
        # 1,701 MiB stay beside DuckDB: the process's allowance, and a quarter of the
        # rest for what DuckDB allocates outside its limit.
        process = livecheck.DUCKDB_PROCESS
        assert bytes_from(cap) - 2799 * 2**20 >= process + (bytes_from(cap) - process) // 4


def test_a_check_plans_bronzes_open_queries_before_its_ledger(tmp_path: Path) -> None:
    """What ``lakehouse bronze`` would run now: each busy source's unsealed days, each small one."""
    settings = Settings(_env_file=None, data_dir=tmp_path)
    for day in (D1, D2):
        (settings.raw_dir / "wait_times" / f"park_id={PARK}" / f"dt={day}").mkdir(parents=True)
    (settings.raw_dir / "parks" / f"dt={D1}").mkdir(parents=True)
    write_json(Lakehouse(settings).seal("wait_times", D1), {"files": 0})  # sealed: left out

    assert check_units(settings) == [
        Unit("bronze", "wait_times", D2),
        Unit("bronze", "parks"),
        *UNITS,
    ]


@pytest.mark.spark
def test_an_isolated_check_runs_bronze_then_hands_its_comparison_to_a_second_child(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The parent pins the version, then plans; the Spark child runs bronze's open queries,
    the ledger and silver, and stops before the first comparison, so DuckDB starts with
    the whole cap.

    Stand-in children log their units under a 300 MB cap: no JVM starts. The pin is a
    stand-in too, so no warehouse is built.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", lakehouse_memory_limit="300m")
    (settings.raw_dir / "wait_times" / f"park_id={PARK}" / f"dt={D1}").mkdir(parents=True)
    lakehouse = Lakehouse(settings)
    monkeypatch.setattr(guards, "available_memory", lambda: 2**40)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: False)
    monkeypatch.setattr(supervisor, "SAMPLE_SECONDS", 0.1)
    log = tmp_path / "units.log"
    cpu = int(psutil.Process().nice())
    pinned_at: list[int] = []  # the CPU priority class the parent pinned at

    def pin(settings: Settings, scope: CheckScope) -> CheckContext:
        pinned_at.append(int(psutil.Process().nice()))
        files = CheckFiles(settings)
        files.root.mkdir(parents=True)
        pq.write_table(SELECTION_SCHEMA.empty_table(), files.selection)
        return CheckContext("v1", files.pinned / "v1.duckdb", {"version": "v1"}, scope)

    def stand_in(settings: Settings, command: str, run_id: str, *, live: bool) -> list[str]:
        return [sys.executable, "-c", CHECK_CHILD, str(settings.data_dir), run_id, str(log)]

    monkeypatch.setattr(livecheck, "start", pin)
    monkeypatch.setattr(supervisor, "child_command", stand_in)

    with writer_lock(lakehouse, "check"):
        record = RunRecord.start(lakehouse, "check", {})
        stopped = livecheck.supervise_check(
            settings, record, CheckScope(), max_minutes=None, live=False
        )

    assert (stopped, record.errors) == (None, [])
    logged = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    children = list(dict.fromkeys(pid for pid, *_ in logged))
    assert len(children) == 2
    first = [unit for pid, *unit in logged if pid == children[0]]
    second = [unit for pid, *unit in logged if pid == children[1]]
    assert first == [
        ["bronze", "wait_times", str(D1)],
        ["check", "ledger", None],
        *(["silver", name, None] for name in TABLES),
    ]
    assert second == [["compare", name, None] for name in TABLES]
    isolation = record.isolation
    assert isolation is not None
    assert [child["outcome"] for child in isolation["children"]] == ["handed over", "succeeded"]
    assert isolation["stops"] == []
    assert isolation["plan"]["bronze"] == {
        "wait_times": {"days": {"count": 1, "ranges": [str(D1)]}, "files": None}
    }
    assert f"bronze.wait_times: 1 day ({D1})" in capsys.readouterr().err
    if os.name == "nt":  # the parent pins and selects at a child's priorities, then goes back
        assert pinned_at == [int(psutil.IDLE_PRIORITY_CLASS)]
        assert int(psutil.Process().nice()) == cpu


@pytest.mark.parametrize(
    ("options", "building", "reason"),
    [(["--max-minutes", "0"], False, "max_minutes"), ([], True, "pause_limit")],
)
def test_an_isolated_check_pins_nothing_until_the_guards_allow_it(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    options: list[str],
    building: bool,
    reason: str,
) -> None:
    """The pin and the selection read the whole manifest: they wait as a child would.

    So a tested build, short memory or ``--max-minutes`` holds them back too.
    """
    monkeypatch.chdir(tmp_path)  # no .env file here
    monkeypatch.setenv("RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES", "0")
    data = tmp_path / "data"
    data.mkdir()
    (data / DEMO_MARKER).write_text("{}", encoding="utf-8")
    monkeypatch.setattr(guards, "available_memory", lambda: 2**40)
    monkeypatch.setattr(guards, "tested_build_running", lambda settings: building)

    def refuse(settings: Settings, scope: CheckScope) -> CheckContext:
        raise AssertionError("The parent pinned a version before the guards allowed it")

    monkeypatch.setattr(livecheck, "start", refuse)
    arguments = ["--data-dir", str(data), "lakehouse", "check", "--against-warehouse"]

    code = cli.main([*arguments, "--isolated", *options])

    printed = capsys.readouterr()
    record = json.loads(printed.out)
    assert (code, record["status"], record["errors"]) == (EXIT_STOPPED, "stopped", [])
    assert [stop["reason"] for stop in record["isolation"]["stops"]] == [reason]
    assert record["isolation"]["children"] == []
    assert "before it pinned" in printed.err
    assert not CheckFiles(Settings(_env_file=None, data_dir=data)).root.exists()


@pytest.mark.parametrize(
    "options",
    [["--parks", "601"], ["--since", "2026-10-01"], ["--isolated"], ["--live"]],
)
def test_the_options_of_the_comparison_need_against_warehouse(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    options: list[str],
) -> None:
    """Plain ``check`` lists raw folders: never on live data, and never in a child."""
    monkeypatch.chdir(tmp_path)  # no .env file here
    data = tmp_path / "data"
    data.mkdir()
    (data / DEMO_MARKER).write_text("{}", encoding="utf-8")

    assert cli.main(["--data-dir", str(data), "lakehouse", "check", *options]) == 1

    assert "--against-warehouse" in caplog.text
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("isolated", [[], ["--isolated"]])
def test_the_comparison_of_a_dataset_without_demo_json_needs_live(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    isolated: list[str],
) -> None:
    """D21 stands: only --live checks a dataset that may be the live one."""
    monkeypatch.chdir(tmp_path)
    live = tmp_path / "data" / "live"
    (live / "raw").mkdir(parents=True)

    arguments = ["--data-dir", str(live), "lakehouse", "check", "--against-warehouse", *isolated]
    assert cli.main(arguments) == 1

    assert "demo.json" in caplog.text
    assert capsys.readouterr().out == ""
    assert not (live / "lakehouse").exists()
    assert not CheckFiles(Settings(_env_file=None, data_dir=live)).root.exists()


def test_the_live_comparison_refuses_without_the_module_2_follow_ups(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The live check reads current.json: with PR #6 the publisher retries around a reader."""
    monkeypatch.chdir(tmp_path)
    live = tmp_path / "data" / "live"
    (live / "raw").mkdir(parents=True)
    # A None entry makes importlib.util.find_spec report the module as missing.
    monkeypatch.setitem(sys.modules, MODULE_2_FOLLOW_UPS, None)

    arguments = ["--data-dir", str(live), "lakehouse", "check", "--against-warehouse", "--live"]
    assert cli.main(arguments) == 1

    assert "PR #6" in caplog.text
    assert capsys.readouterr().out == ""
    assert not (live / "lakehouse").exists()  # refused before the lock, a record or a child
    assert not CheckFiles(Settings(_env_file=None, data_dir=live)).root.exists()


def _check(settings: Settings, *options: str) -> Checked:
    """Run ``lakehouse check --against-warehouse`` through the CLI, in this process."""
    out, err = io.StringIO(), io.StringIO()
    arguments = ["--data-dir", str(settings.data_dir), "lakehouse", "check", "--against-warehouse"]
    with pytest.MonkeyPatch.context() as patch, redirect_stdout(out), redirect_stderr(err):
        patch.chdir(settings.data_dir)  # no .env file there
        code = cli.main([*arguments, *options])
    return Checked(settings, code, json.loads(out.getvalue()), err.getvalue())


@contextmanager
def _version(
    settings: Settings, database: Path | None = None
) -> Iterator[duckdb.DuckDBPyConnection]:
    """The published version, or a copy of it, attached read-only as the comparison does."""
    pointer = json.loads((settings.warehouse_dir / "current.json").read_text(encoding="utf-8"))
    database = published_database(settings) if database is None else database
    db = open_version(database, pointer["version"], spill=None, memory_limit="1GB")
    try:
        yield db
    finally:
        db.close()


def _edited_copy(settings: Settings, folder: Path, *statements: str) -> Path:
    """A copy of the published version, under its own name, changed by ``statements``.

    dbt's views name the file's catalog, so the copy keeps the file's name.
    Staging models are views; the tables a test can change are the core ones.
    """
    published = published_database(settings)
    folder.mkdir(parents=True)
    copy = folder / published.name
    shutil.copy2(published, copy)
    with duckdb.connect(str(copy)) as db:
        for statement in statements:
            db.execute(statement)
    return copy


def _stand_in(
    db: duckdb.DuckDBPyConnection,
    table: str,
    folder: Path,
    *,
    keep: str | None = None,
    extra: str | None = None,
    edits: dict[str, str] | None = None,
) -> str:
    """A stand-in for a silver table: dbt's rows in silver's types, changed as a test needs.

    DuckDB writes the dbt relation, mapped to silver's types (3a spec Section 3),
    to a Parquet file: the rows ``keep`` selects (all by default), with ``edits``
    replacing a column's SQL, then the rows of ``extra``, a query over those rows
    (``mapped``). Returns the file as a relation the comparison reads.
    """
    spec = TABLES[table]
    edits = edits or {}
    columns = ", ".join(
        f"{edits.get(column, spec.dbt_sql(column))} AS {column}" for column in spec.columns
    )
    query = f"WITH mapped AS (SELECT {columns} FROM {spec.relation}) SELECT * FROM mapped"
    if keep is not None:
        query += f" WHERE {keep}"
    if extra is not None:
        query += f" UNION ALL {extra}"
    folder.mkdir(parents=True, exist_ok=True)
    path = (folder / f"{table}.parquet").as_posix()
    db.execute(f"COPY ({query}) TO '{path}' (FORMAT parquet)")
    return f"read_parquet('{path}')"


def _md5(text: str) -> str:
    return hashlib.md5(text.encode(), usedforsecurity=False).hexdigest()


def _at(day: date, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, 12, minute, tzinfo=UTC)


def _waits(
    at: datetime, cycle: str, rides: int = 2, *, first_name: str = "Ride 0"
) -> list[dict[str, Any]]:
    """One poll's wait time rows, as the collector writes them."""
    return [
        {
            "cycle_id": cycle,
            "park_id": PARK,
            "ride_id": PARK * 10 + ride,
            "ride_name": first_name if ride == 0 else f"Ride {ride}",
            "land_id": 1,
            "land_name": "Land",
            "observed_at": at,
            "source_updated_at": at - timedelta(minutes=1),
            "wait_minutes": 5 * ride,
            "is_open": True,
            "is_demo": True,
            "payload_json": None,
        }
        for ride in range(rides)
    ]


def _poll(settings: Settings, at: datetime, *, first_name: str = "Ride 0") -> None:
    """One complete poll: its wait times file and its log row."""
    cycle = f"c{at:%d%H%M}"
    write_wait_times(_waits(at, cycle, first_name=first_name), settings, PARK, at, cycle)
    log = {
        "cycle_id": cycle,
        "park_id": PARK,
        "observed_at": at,
        "http_status": 200,
        "ride_count": 2,
        "duration_ms": 1.0,
        "error": None,
        "is_demo": True,
    }
    write_collection_log([log], settings, PARK, at, cycle)


def _light_row(at: datetime) -> dict[str, Any]:
    """A row for any of the five datasets that stay in bronze; each writer keeps its columns."""
    return {
        "park_id": PARK,
        "ride_id": PARK * 10,
        "cycle_id": "c-light",
        "event": "cycle_started",
        "country_code": "NL",
        "local_date": at.date(),
        "valid_at": at,
        "observed_at": at,
        "available_at": at,
        "is_demo": True,
    }


def _park_row(at: datetime) -> dict[str, Any]:
    return {
        "park_id": PARK,
        "name": "Live check park",
        "operator": "Fixture",
        "operator_id": 1,
        "country": "Fixture",
        "continent": "Fixture",
        "lat": 1.0,
        "lon": 1.0,
        "timezone": "UTC",
        "observed_at": at,
        "is_demo": True,
    }


def _registry_row(at: datetime) -> dict[str, Any]:
    return {
        "park_id": PARK,
        "source_name": "Live check park",
        "display_name": "Live check park",
        "operator": "Fixture",
        "country": "Fixture",
        "continent": "Fixture",
        "lat": 1.0,
        "lon": 1.0,
        "timezone": "UTC",
        "source_lat": 1.0,
        "source_lon": 1.0,
        "source_timezone": "UTC",
        "enabled": True,
        "available": True,
        "geography_flags_json": "[]",
        "observed_at": at,
        "is_demo": True,
    }


def _write(
    settings: Settings,
    relative: str,
    rows: list[dict[str, Any]],
    schema: pa.Schema = WAIT_TIMES_SCHEMA,
) -> str:
    """Land a raw file where no writer would put it, as a person or a bug might."""
    path = settings.raw_dir / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return relative


def _relative(settings: Settings, path: Path) -> str:
    return path.relative_to(settings.raw_dir).as_posix()


def _raw_parquet(settings: Settings) -> frozenset[str]:
    """Every raw Parquet file as compaction finds them: at any depth in each dataset."""
    raw = settings.raw_dir
    return frozenset(
        path.relative_to(raw).as_posix()
        for dataset in RAW_DATASETS
        for path in (raw / dataset).rglob("*.parquet")
    )


def _selection(path: Path) -> dict[str, tuple[str, int, str]]:
    """A selection file as ``{path: (dataset, row_count, batch_id)}``."""
    table = pq.read_table(path)
    assert table.column_names == ["dataset", "path", "row_count", "batch_id"]
    rows = table.to_pylist()
    selected = {row["path"]: (row["dataset"], row["row_count"], row["batch_id"]) for row in rows}
    assert len(selected) == len(rows)  # each file once
    return selected


def _published_copy(settings: Settings, folder: Path) -> Settings:
    """A dataset holding a copy of the published versions and the compaction manifest only."""
    (folder / "compacted").mkdir(parents=True)
    for manifest in (settings.data_dir / "compacted").glob("manifest.sqlite*"):
        shutil.copy2(manifest, folder / "compacted" / manifest.name)
    (folder / "warehouse").mkdir()
    shutil.copy2(settings.warehouse_dir / "current.json", folder / "warehouse" / "current.json")
    shutil.copytree(settings.warehouse_dir / "versions", folder / "warehouse" / "versions")
    return Settings(_env_file=None, data_dir=folder, is_demo=True)


def _versions(settings: Settings) -> Path:
    return (settings.warehouse_dir / "versions").resolve()


def _version_file(settings: Settings, name: str, *, holds: str) -> None:
    """A stand-in published database: just the metadata table a build writes last."""
    path = settings.warehouse_dir / "versions" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(path)) as db:
        db.execute("CREATE TABLE warehouse_metadata AS SELECT ?::VARCHAR AS version", [holds])


def _pointer(settings: Settings, document: dict[str, Any]) -> None:
    (settings.warehouse_dir / "current.json").write_text(json.dumps(document), encoding="utf-8")


def _setting(db: duckdb.DuckDBPyConnection, name: str) -> str:
    row = db.execute("SELECT current_setting(?)", [name]).fetchone()
    assert row is not None
    return str(row[0])
