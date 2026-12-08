"""Bronze ingestion: raw Parquet files into Delta tables with Structured Streaming.

Each test lands raw files with the collector's own writers, so every file sits in
its real ``dt=`` folder, then runs bronze into the test's own lakehouse. A
streaming query takes a few seconds to start and stop on Windows, so each test
runs as few queries as its point needs (most use the wait times table alone).
"""

from __future__ import annotations

import json
import os
import shutil
import time
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ridequeues.config import Settings
from ridequeues.ingestion.contracts import (
    RIDE_OVERRIDES_SCHEMA,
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
from ridequeues.lakehouse import bronze, duckdb_delta
from ridequeues.lakehouse.bronze import (
    ROOT_RECORD,
    RawRootChanged,
    file_counts,
    run_bronze,
    source_file_column,
    start_query,
)
from ridequeues.lakehouse.layout import Lakehouse, to_raw_relative
from ridequeues.lakehouse.maintenance import check
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.spark

DAYS = (date(2026, 10, 15), date(2026, 10, 16), date(2026, 10, 17))
PARKS = (160, 51)
OPEN = DAYS[-1]  # as "today": no day is old enough to seal
LATER = DAYS[-1] + timedelta(days=5)  # as "today": every day is old enough to seal
WAITS = ("wait_times",)
# The datasets dbt reads that core silver does not (part 3b): bronze only.
LIGHT = ("weather", "operating_hours", "cycle_log", "holidays", "ride_overrides")
LIGHT_PER_DAY = LIGHT[:3]  # a query per day; holidays and ride edits one for all days
METADATA = ["_source_file", "_source_row", "_source_modified_at", "_ingested_at", "_source_day"]
# Spark's file URIs (and the raw folder they were read from) with what the
# Python normalizer makes of them; the Spark column must agree on every one.
INSIDE = [
    ("file:/D:/data/raw/wait_times/park_id=160/dt=2026-10-22/a.parquet", "D:/data/raw"),
    ("file:///D:/data/raw/parks/dt=2026-10-22/b.parquet", "D:/data/raw"),
    ("file://localhost/D:/data/raw/parks/dt=2026-10-22/b.parquet", "D:/data/raw"),
    ("file:/d:/data/raw/collection_log/park_id=4/dt=2026-10-22/e.parquet", "D:/data/raw"),
    ("file:/D:/DATA/Raw/parks/dt=2026-10-22/f.parquet", "D:/data/raw"),  # Windows ignores case
    ("file:/home/rq/raw/parks/dt=2026-10-22/b.parquet", "/home/rq/raw"),
    ("file:///home/rq/raw/parks/dt=2026-10-22/b.parquet", "/home/rq/raw/"),
    ("file:/D:/my%20data/raw/parks/dt=2026-10-22/c%20d.parquet", "D:/my data/raw"),
    # In a URI path "+" is a plus sign (only form data uses it for a space).
    ("file:/home/rq/a+b/raw/parks/dt=2026-10-22/100%25+1.parquet", "/home/rq/a+b/raw"),
    ("file:/home/rq/r%C3%A9sum%C3%A9/raw/parks/dt=2026-10-22/g.parquet", "/home/rq/résumé/raw"),
]
OUTSIDE = [
    ("file:/D:/data/other/a.parquet", "D:/data/raw"),
    ("file:/D:/data/raw2/a.parquet", "D:/data/raw"),  # shares the root's prefix, is not inside it
    ("file:/D:/data/raw", "D:/data/raw"),
    ("file:/E:/data/raw/a.parquet", "D:/data/raw"),
    ("file://server/data/raw/a.parquet", "D:/data/raw"),
    ("file:/home/rq/RAW/parks/a.parquet", "/home/rq/raw"),  # POSIX paths are case-sensitive
]


def _at(day: date, hour: int = 12, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


def _land_waits(
    settings: Settings,
    park_id: int,
    day: date,
    rides: int,
    *,
    minute: int = 0,
    content_park: int | None = None,
) -> Path:
    """Land one poll's wait times file in ``park_id``'s day folder, as the collector does.

    ``content_park`` writes another park id inside the file than its folder names.
    """
    observed = _at(day, 12, minute)
    park = park_id if content_park is None else content_park
    rows = [
        {
            "cycle_id": f"c{minute:02d}",
            "park_id": park,
            "ride_id": park * 1000 + ride,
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
        for ride in range(rides)
    ]
    return write_wait_times(rows, settings, park_id, observed, f"c{minute:02d}")


def _land_log(settings: Settings, park_id: int, day: date) -> Path:
    row = {
        "cycle_id": "c00",
        "park_id": park_id,
        "observed_at": _at(day),
        "http_status": 200,
        "ride_count": 2,
        "duration_ms": 12.5,
        "error": None,
        "is_demo": True,
    }
    return write_collection_log([row], settings, park_id, _at(day), "c00")


def _land_light(
    settings: Settings,
    dataset: str,
    day: date,
    park_id: int | None = None,
    *,
    rows: int = 1,
    minute: int = 0,
    content_park: int | None = None,
) -> Path:
    """Land one file of a dataset that stays in bronze with its writer, as its caller does.

    ``park_id`` is the park folder: weather, published hours and ride edits have
    one, the cycle log and holidays none. ``content_park`` writes another park id
    inside the file. The writer keeps the columns of the dataset's contract and
    leaves the others NULL.
    """
    observed = _at(day, 12, minute)
    park = park_id if content_park is None else content_park
    cycle = f"c{day:%Y%m%d}{minute:02d}"
    records = [
        {
            "park_id": park,
            "ride_id": None if park is None else park * 1000 + row,
            "cycle_id": cycle,
            "event": "cycle_started",
            "country_code": "NL",
            "local_date": day,
            "valid_at": observed + timedelta(hours=row),
            "observed_at": observed,
            "available_at": observed,
            "is_demo": True,
        }
        for row in range(rows)
    ]
    folder = settings.raw_dir / dataset
    if park_id is not None:
        folder /= f"park_id={park_id}"
    folder /= f"dt={day:%Y-%m-%d}"
    before = set(folder.glob("*.parquet"))
    write_optional(settings, dataset, records, observed, cycle, park_id)
    (landed,) = set(folder.glob("*.parquet")) - before
    return landed


def _relative(settings: Settings, path: Path) -> str:
    return to_raw_relative(str(path), settings.raw_dir)


def _bronze(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    return spark.read.format("delta").load(str(Lakehouse(settings).bronze(table)))


def _rows_per_file(spark: SparkSession, settings: Settings, table: str) -> dict[str, int]:
    """Bronze rows per raw file: a file ingested twice would show twice its rows."""
    counts = _bronze(spark, settings, table).groupBy("_source_file").count().collect()
    return {row["_source_file"]: row["count"] for row in counts}


def _rows_per_file_and_day(
    spark: SparkSession, settings: Settings, table: str
) -> dict[tuple[str, date], int]:
    """Bronze rows per (raw file, ``_source_day``), as ``_duckdb_rows_per_file`` counts them."""
    frame = _bronze(spark, settings, table)
    counts = frame.groupBy("_source_file", "_source_day").count().collect()
    return {(row["_source_file"], row["_source_day"]): row["count"] for row in counts}


def _duckdb_rows_per_file(table: Path) -> dict[tuple[str, date], int]:
    """Rows per (raw file, day) of a bronze table, read by DuckDB's delta extension."""
    with duckdb.connect() as db:
        # Keep DuckDB small: this PC's memory is shared with the live service.
        db.execute("SET memory_limit = '512MB'")
        db.execute("SET threads = 2")
        duckdb_delta.load(db)  # the spark fixture installed it, as `lakehouse setup` does
        query = "SELECT _source_file, _source_day, count(*) FROM delta_scan(?) GROUP BY ALL"
        rows = db.execute(query, [table.as_posix()]).fetchall()
    return {(file, day): count for file, day, count in rows}


def _marker(settings: Settings, day: date) -> dict[str, Any]:
    path = Lakehouse(settings).seal("wait_times", day)
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def test_bronze_ingests_each_file_once(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    waits: dict[str, int] = {}
    logs: dict[str, int] = {}
    landed: list[tuple[Path, date]] = []
    for index, day in enumerate(DAYS):
        for park_id in PARKS:
            path = _land_waits(settings, park_id, day, rides=index + 2)
            landed.append((path, day))
            waits[_relative(settings, path)] = index + 2
            logs[_relative(settings, _land_log(settings, park_id, day))] = 1
    tables = ("wait_times", "collection_log")

    report = run_bronze(settings, spark, tables=tables, today=OPEN)
    assert not report.failures
    assert [(query.table, query.day) for query in report.queries] == [
        (table, day) for table in tables for day in DAYS
    ]
    assert _rows_per_file(spark, settings, "wait_times") == waits
    assert _rows_per_file(spark, settings, "collection_log") == logs
    assert report.rows("wait_times") == sum(waits.values())
    assert report.rows("collection_log") == len(logs)
    assert report.sealed == []  # no day is old enough yet
    # DuckDB reads bronze as well: no optional Delta table features (spec Section 3).
    days = {_relative(settings, path): day for path, day in landed}
    assert _duckdb_rows_per_file(Lakehouse(settings).bronze("wait_times")) == {
        (file, days[file]): rows for file, rows in waits.items()
    }

    # Each day's checkpoint remembers its files: a rerun adds nothing.
    again = run_bronze(settings, spark, tables=tables, today=OPEN)
    assert not again.failures
    assert again.rows("wait_times") == again.rows("collection_log") == 0
    assert _rows_per_file(spark, settings, "wait_times") == waits
    assert _rows_per_file(spark, settings, "collection_log") == logs


def test_a_new_file_adds_only_its_rows(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    first = _land_waits(settings, 160, DAYS[0], rides=3)
    run_bronze(settings, spark, tables=WAITS, today=OPEN)
    late = _land_waits(settings, 160, DAYS[0], rides=4, minute=5)

    report = run_bronze(settings, spark, tables=WAITS, today=OPEN)
    assert not report.failures
    assert report.rows("wait_times") == 4
    assert _rows_per_file(spark, settings, "wait_times") == {
        _relative(settings, first): 3,
        _relative(settings, late): 4,
    }


def test_metadata_columns(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    plain = _land_waits(settings, 160, DAYS[0], rides=3)
    # Its folder says park 51; the rows inside say park 999.
    odd = _land_waits(settings, 51, DAYS[0], rides=2, content_park=999)

    report = run_bronze(settings, spark, tables=WAITS, today=OPEN)
    assert not report.failures
    frame = _bronze(spark, settings, "wait_times")
    metadata = METADATA if report.row_index else [c for c in METADATA if c != "_source_row"]
    # Exactly the contract's columns, then bronze's own: Spark inferred no
    # partition columns from the park_id= and dt= folder names.
    assert frame.columns == WAIT_TIMES_SCHEMA.names + metadata
    by_file: dict[str, list[Any]] = defaultdict(list)
    for row in frame.collect():
        by_file[row["_source_file"]].append(row)
    assert set(by_file) == {_relative(settings, plain), _relative(settings, odd)}
    for path in (plain, odd):
        rows = by_file[_relative(settings, path)]
        assert {row["_source_day"] for row in rows} == {DAYS[0]}
        assert all(row["_ingested_at"] is not None for row in rows)
        modified = path.stat().st_mtime
        assert all(abs(row["_source_modified_at"].timestamp() - modified) < 1 for row in rows)
        if report.row_index:
            # Each row's position in its file: the ride ids were written in order.
            # (ParquetFile reads the one file; read_table would take park_id from the folder.)
            in_file = pq.ParquetFile(path).read(columns=["ride_id"]).column(0).to_pylist()
            assert sorted((row["_source_row"], row["ride_id"]) for row in rows) == list(
                enumerate(in_file)
            )
    # park_id comes from the file's content, never from its park_id= folder.
    assert {row["park_id"] for row in by_file[_relative(settings, odd)]} == {999}


def test_source_file_column_matches_to_raw_relative(spark: SparkSession) -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql import functions as F

    def normalize(uri: str, root: str) -> Any:
        # A value Spark cannot fold into a constant, so the column runs on rows as in
        # a query. (spark.range, not createDataFrame: on Windows the latter starts
        # Python worker processes, about a second each.)
        path = F.when(F.col("id") == 0, F.lit(uri))
        return spark.range(1).select(source_file_column(path, Path(root))).first()[0]

    for uri, root in INSIDE:
        assert normalize(uri, root) == to_raw_relative(uri, Path(root)), uri
    for uri, root in OUTSIDE:
        with pytest.raises(ValueError):
            to_raw_relative(uri, Path(root))
        with pytest.raises(PySparkException, match="not inside the raw folder"):
            normalize(uri, root)


@pytest.mark.skipif(os.name != "nt", reason="only Windows names one folder with two spellings")
def test_another_spelling_of_the_raw_folder_ingests_nothing_again(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Spark remembers files by their path text; on Windows ``Data`` and ``data`` are one."""
    typed = Settings(_env_file=None, data_dir=tmp_path / "Data")  # "Data" on disk
    waits = _land_waits(typed, 160, DAYS[0], rides=3)
    park = {"park_id": 160, "name": "Park", "timezone": "UTC", "observed_at": _at(DAYS[0])}
    parks = write_parks([park], typed, _at(DAYS[0]), "c00")
    tables = ("wait_times", "parks")  # a day's query, and a small dataset's single query
    assert run_bronze(typed, spark, tables=tables, today=OPEN).failures == []

    # The same folder as a shell may give it, from a working directory typed in lower case.
    lower = Settings(_env_file=None, data_dir=Path(str(tmp_path / "Data").lower()))
    report = run_bronze(lower, spark, tables=tables, today=OPEN)
    assert not report.failures
    assert report.rows("wait_times") == report.rows("parks") == 0
    assert _rows_per_file(spark, typed, "wait_times") == {_relative(typed, waits): 3}
    assert _rows_per_file(spark, typed, "parks") == {_relative(typed, parks): 1}


def test_a_moved_dataset_is_refused(spark: SparkSession, tmp_path: Path) -> None:
    """Under a new path every remembered file would look new: refuse, and say so in check."""
    before = Settings(_env_file=None, data_dir=tmp_path / "before")
    landed = _land_waits(before, 160, DAYS[0], rides=3)
    assert run_bronze(before, spark, tables=WAITS, today=OPEN).failures == []
    record = Lakehouse(before).checkpoints("wait_times") / ROOT_RECORD
    assert json.loads(record.read_text(encoding="utf-8")) == {
        "raw_root": before.raw_dir.resolve().as_posix()
    }

    shutil.copytree(before.data_dir, tmp_path / "after")  # the dataset, moved
    after = Settings(_env_file=None, data_dir=tmp_path / "after")
    with pytest.raises(RawRootChanged, match="reset --layer bronze --dataset wait_times"):
        run_bronze(after, spark, tables=WAITS, today=OPEN)
    assert _rows_per_file(spark, after, "wait_times") == {_relative(before, landed): 3}
    problems = check(after, spark).problems
    assert [(problem.table, problem.problem) for problem in problems] == [
        ("bronze.wait_times", "raw_root_changed")
    ]


def test_old_days_are_sealed_and_skipped(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    lakehouse = Lakehouse(settings)
    written = {
        day: [_land_waits(settings, park, day, rides=2 + index) for index, park in enumerate(PARKS)]
        for day in DAYS[:2]
    }
    # A day exactly seal_after_days old is still open; one a day older is sealed.
    boundary = DAYS[1] + timedelta(days=settings.lakehouse_seal_after_days)
    report = run_bronze(settings, spark, tables=WAITS, today=boundary)
    assert report.sealed == [("wait_times", DAYS[0])]
    assert not lakehouse.seal("wait_times", DAYS[1]).exists()

    report = run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert [query.day for query in report.queries] == [DAYS[1]]  # the sealed day is skipped
    assert report.sealed == [("wait_times", DAYS[1])]
    for day, paths in written.items():
        marker = _marker(settings, day)
        assert marker["files"] == marker["distinct_source_files"] == len(paths)
        assert marker["rows"] == sum(pq.read_metadata(path).num_rows for path in paths)
        assert datetime.fromisoformat(marker["sealed_at"]).tzinfo is not None

    # A file landing in a sealed day waits for --reopen.
    before = _bronze(spark, settings, "wait_times").count()
    _land_waits(settings, 160, DAYS[0], rides=5, minute=30)
    again = run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert again.queries == []
    assert _bronze(spark, settings, "wait_times").count() == before


def test_a_day_is_sealed_only_when_its_ledger_balances(
    spark: SparkSession, lakehouse_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A seal means "bronze holds each raw file with rows exactly once"; else the day stays open."""
    settings = lakehouse_settings
    lakehouse = Lakehouse(settings)
    _land_waits(settings, 160, DAYS[0], rides=3)
    _land_waits(settings, 160, DAYS[0], rides=0, minute=15)  # an empty poll lands no row
    _land_waits(settings, 160, DAYS[1], rides=2)
    assert run_bronze(settings, spark, tables=WAITS, today=OPEN).failures == []  # still open
    # DAYS[1]'s rows land a second time (as after a lost checkpoint).
    table = lakehouse.bronze("wait_times").as_posix()
    twice = spark.read.format("delta").load(table).where(f"_source_day = '{DAYS[1]}'")
    twice.write.format("delta").mode("append").save(table)

    # A file lands in DAYS[0] after its query listed the folder, before the seal counts it.
    late: list[Path] = []
    real_seal = bronze._seal

    def seal_after_a_late_file(*args: Any) -> None:
        if args[3] == DAYS[0] and not late:
            late.append(_land_waits(settings, 160, DAYS[0], rides=4, minute=30))
        real_seal(*args)

    monkeypatch.setattr(bronze, "_seal", seal_after_a_late_file)
    report = run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert report.sealed == []
    reasons = {failure.day: failure.error or "" for failure in report.failures}
    assert set(reasons) == {DAYS[0], DAYS[1]}
    assert "1 raw file with rows is not in bronze" in reasons[DAYS[0]]
    assert _relative(settings, late[0]) in reasons[DAYS[0]]
    assert "landed more than once" in reasons[DAYS[1]]
    assert not any(lakehouse.seal("wait_times", day).exists() for day in DAYS[:2])

    # Left open, DAYS[0] takes the late file next time and is sealed; DAYS[1] stays open.
    monkeypatch.undo()
    again = run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert again.rows("wait_times") == 4
    assert again.sealed == [("wait_times", DAYS[0])]
    assert [failure.day for failure in again.failures] == [DAYS[1]]
    marker = _marker(settings, DAYS[0])
    assert (marker["files"], marker["rows"], marker["distinct_source_files"]) == (3, 7, 2)


def test_reopen_ingests_only_the_late_file(
    spark: SparkSession, lakehouse_settings: Settings
) -> None:
    settings = lakehouse_settings
    first = _land_waits(settings, 160, DAYS[0], rides=3)
    run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert _marker(settings, DAYS[0])["rows"] == 3
    late = _land_waits(settings, 160, DAYS[0], rides=4, minute=30)

    report = run_bronze(settings, spark, tables=WAITS, today=LATER, reopen=(DAYS[0],))
    assert report.reopened == [("wait_times", DAYS[0])]
    assert report.rows("wait_times") == 4  # the checkpoint still knew the first file
    assert _rows_per_file(spark, settings, "wait_times") == {
        _relative(settings, first): 3,
        _relative(settings, late): 4,
    }
    assert report.sealed == [("wait_times", DAYS[0])]
    marker = _marker(settings, DAYS[0])
    assert (marker["files"], marker["rows"], marker["distinct_source_files"]) == (2, 7, 2)


def test_a_failing_day_does_not_stop_the_others(
    spark: SparkSession, lakehouse_settings: Settings
) -> None:
    settings = lakehouse_settings
    lakehouse = Lakehouse(settings)
    bad_day = _land_waits(settings, 160, DAYS[0], rides=2)
    (bad_day.parent / "120500000000_c05_corrupt.parquet").write_bytes(b"not a parquet file " * 40)
    good = _land_waits(settings, 160, DAYS[1], rides=3)

    report = run_bronze(settings, spark, tables=WAITS, today=LATER)
    assert [(failure.table, failure.day) for failure in report.failures] == [
        ("wait_times", DAYS[0])
    ]
    # The run record gets the real reason, not only Spark's outer wrapper.
    reason = report.failures[0].error or ""
    assert "120500000000_c05_corrupt.parquet" in reason
    assert "not a Parquet file" in reason
    assert _rows_per_file(spark, settings, "wait_times") == {_relative(settings, good): 3}
    assert not lakehouse.seal("wait_times", DAYS[0]).exists()
    assert lakehouse.seal("wait_times", DAYS[1]).exists()


def test_bounded_backfill(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    for day in DAYS:
        _land_waits(settings, 160, day, rides=2)

    def days_in_bronze() -> list[date]:
        frame = _bronze(spark, settings, "wait_times").select("_source_day").distinct()
        return sorted(row["_source_day"] for row in frame.collect())

    report = run_bronze(settings, spark, tables=WAITS, today=LATER, since=DAYS[1], until=DAYS[1])
    assert [query.day for query in report.queries] == [DAYS[1]]
    assert days_in_bronze() == [DAYS[1]]
    # Each bounded run takes the oldest days that are not sealed yet.
    report = run_bronze(settings, spark, tables=WAITS, today=LATER, max_days=1)
    assert [query.day for query in report.queries] == [DAYS[0]]
    report = run_bronze(settings, spark, tables=WAITS, today=LATER, max_days=1)
    assert [query.day for query in report.queries] == [DAYS[2]]
    assert days_in_bronze() == list(DAYS)
    with pytest.raises(ValueError, match="max_days"):
        run_bronze(settings, spark, tables=WAITS, max_days=0)
    with pytest.raises(ValueError, match="unknown_table"):
        run_bronze(settings, spark, tables=("unknown_table",))


def test_whole_sources_and_schema_files(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    initialize_raw(settings)  # empty _schema.parquet files beside the day folders
    initialize_optional_raw(settings)
    parks = {
        write_parks(
            [{"park_id": 160, "name": "Park", "timezone": "UTC", "observed_at": _at(day)}],
            settings,
            _at(day),
            "c00",
        ): day
        for day in DAYS[:2]
    }
    registry_row = {"park_id": 160, "timezone": "Asia/Kolkata", "observed_at": _at(DAYS[1])}
    write_optional(settings, "park_registry", [registry_row], _at(DAYS[1]), "c00")
    registry = list((settings.raw_dir / "park_registry").glob("dt=*/*.parquet"))
    # A schema file that has rows: if bronze ever read schema files, they would land.
    first_parks = next(iter(parks))
    schema_file = settings.raw_dir / "parks" / "_schema-0a1b.parquet"
    pq.write_table(pq.ParquetFile(first_parks).read(), schema_file)

    report = run_bronze(settings, spark, tables=("parks", "park_registry"), today=LATER)
    assert not report.failures
    # One query each over every day; small sources are never sealed.
    assert [(query.table, query.day) for query in report.queries] == [
        ("parks", None),
        ("park_registry", None),
    ]
    assert report.sealed == []
    landed = _bronze(spark, settings, "parks").select("_source_file", "_source_day").collect()
    # Each row's _source_day is the dt= folder its file sits in.
    assert sorted((row["_source_file"], row["_source_day"]) for row in landed) == sorted(
        (_relative(settings, path), day) for path, day in parks.items()
    )
    assert _rows_per_file(spark, settings, "park_registry") == {_relative(settings, registry[0]): 1}
    again = run_bronze(settings, spark, tables=("parks", "park_registry"), today=LATER)
    assert again.rows("parks") == again.rows("park_registry") == 0


def test_the_light_datasets_land_in_their_layouts(
    spark: SparkSession, lakehouse_settings: Settings
) -> None:
    """The five datasets that stay in bronze: each file once, in the day of its folder."""
    settings = lakehouse_settings
    initialize_optional_raw(settings)  # empty _schema.parquet files beside the day folders
    landed: dict[str, dict[Path, date]] = defaultdict(dict)
    for index, day in enumerate(DAYS[:2]):
        for park_id in PARKS:
            for dataset in ("weather", "operating_hours"):
                landed[dataset][_land_light(settings, dataset, day, park_id, rows=index + 2)] = day
        for minute in (0, 5):  # a cycle's start and its end
            landed["cycle_log"][_land_light(settings, "cycle_log", day, minute=minute)] = day
        landed["holidays"][_land_light(settings, "holidays", day, rows=2)] = day
        # Ride edits are rare: one park each day, in that park's folder.
        landed["ride_overrides"][_land_light(settings, "ride_overrides", day, PARKS[index])] = day
    # Its folder says park 51; the row inside says 999.
    odd = _land_light(settings, "ride_overrides", DAYS[1], 51, minute=30, content_park=999)
    landed["ride_overrides"][odd] = DAYS[1]

    report = run_bronze(settings, spark, tables=LIGHT, today=LATER)
    assert not report.failures
    # A query per day for the three busy ones; one over every day for the two small ones,
    # with the park folders of ride edits (the first such source).
    assert [(query.table, query.day) for query in report.queries] == [
        *((table, day) for table in LIGHT_PER_DAY for day in DAYS[:2]),
        ("holidays", None),
        ("ride_overrides", None),
    ]
    assert report.sealed == [(table, day) for table in LIGHT_PER_DAY for day in DAYS[:2]]
    for table, files in landed.items():
        expected = {
            (_relative(settings, path), day): pq.read_metadata(path).num_rows
            for path, day in files.items()
        }
        assert _rows_per_file_and_day(spark, settings, table) == expected, table
        assert _duckdb_rows_per_file(Lakehouse(settings).bronze(table)) == expected, table
    overrides = _bronze(spark, settings, "ride_overrides")
    metadata = METADATA if report.row_index else [c for c in METADATA if c != "_source_row"]
    # Spark inferred no partition columns from the park_id= and dt= folders, and
    # park_id comes from the file's content.
    assert overrides.columns == RIDE_OVERRIDES_SCHEMA.names + metadata
    parks = {row["_source_file"]: row["park_id"] for row in overrides.collect()}
    assert parks[_relative(settings, odd)] == 999
    # Calendar dates (Arrow's date32) land as dates.
    holidays = _bronze(spark, settings, "holidays").select("local_date").distinct().collect()
    assert sorted(row["local_date"] for row in holidays) == list(DAYS[:2])

    again = run_bronze(settings, spark, tables=LIGHT, today=LATER)
    assert not again.failures
    assert [(query.table, query.day) for query in again.queries] == [
        ("holidays", None),
        ("ride_overrides", None),
    ]
    assert all(again.rows(table) == 0 for table in LIGHT)


def test_check_covers_the_light_datasets(spark: SparkSession, lakehouse_settings: Settings) -> None:
    """check's ledger and seals cover the new layouts: days without park folders, and
    a whole dataset with them."""
    settings = lakehouse_settings
    for minute in (0, 5):
        _land_light(settings, "cycle_log", DAYS[0], minute=minute)
    _land_light(settings, "ride_overrides", DAYS[0], 160)
    report = run_bronze(settings, spark, tables=("cycle_log", "ride_overrides"), today=LATER)
    assert (report.failures, report.sealed) == ([], [("cycle_log", DAYS[0])])
    clean = check(settings, spark)
    assert clean.problems == []
    assert clean.tables["bronze.cycle_log"] == {"rows": 2, "duckdb_rows": 2}
    assert clean.tables["bronze.ride_overrides"] == {"rows": 1, "duckdb_rows": 1}

    # A late heartbeat in the sealed day, and an edit no bronze run has taken yet.
    _land_light(settings, "cycle_log", DAYS[0], minute=30)
    edit = _land_light(settings, "ride_overrides", DAYS[1], 51)
    problems = check(settings, spark).problems
    assert {(problem.table, problem.day, problem.problem) for problem in problems} == {
        ("bronze.cycle_log", DAYS[0], "raw_changed_since_seal"),
        ("bronze.ride_overrides", None, "not_in_bronze"),
    }
    pending = next(problem for problem in problems if problem.problem == "not_in_bronze")
    assert _relative(settings, edit) in pending.detail


def test_a_day_lands_as_few_files(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    for index in range(200):
        _land_waits(settings, PARKS[index % 2], DAYS[0], rides=2, minute=index % 60)

    report = run_bronze(settings, spark, tables=WAITS, today=OPEN)
    assert not report.failures
    partition = Lakehouse(settings).bronze("wait_times") / f"_source_day={DAYS[0]}"
    data_files = list(partition.glob("*.parquet"))
    # One file: Delta's optimized writes regroup the day's rows before writing.
    # Without them each of Spark's read tasks writes its own (2 here, at local[2]).
    assert len(data_files) == 1, [path.name for path in data_files]
    assert _bronze(spark, settings, "wait_times").count() == 400


def test_interrupted_run_resumes(spark: SparkSession, lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    expected = {
        _relative(settings, _land_waits(settings, 160, DAYS[0], rides=n + 1, minute=n)): n + 1
        for n in range(5)
    }
    # One file per micro-batch; stop the query once two batches have committed.
    query = start_query(settings, spark, SOURCES["wait_times"], DAYS[0], max_files_per_trigger=1)
    try:
        deadline = time.monotonic() + 300
        while query.isActive and (query.lastProgress is None or query.lastProgress.batchId < 1):
            assert time.monotonic() < deadline, "the query never reached its second batch"
            time.sleep(0.02)
    finally:
        query.stop()
    assert query.exception() is None
    landed = _bronze(spark, settings, "wait_times").count()
    assert 0 < landed < sum(expected.values())  # stopped part of the way through

    report = run_bronze(settings, spark, tables=WAITS, today=OPEN, max_files_per_trigger=1)
    assert not report.failures
    assert _rows_per_file(spark, settings, "wait_times") == expected


def test_file_counts_finds_a_file_that_landed_twice(spark: SparkSession) -> None:
    """By a repeated ``_source_row``, or, without that column, a second ``_ingested_at``."""
    rows = spark.sql(
        "SELECT * FROM VALUES "
        "(DATE'2026-10-15', 'a.parquet', 0L, TIMESTAMP'2026-10-15 12:00:00'), "
        "(DATE'2026-10-15', 'a.parquet', 1L, TIMESTAMP'2026-10-15 12:00:00'), "
        "(DATE'2026-10-15', 'b.parquet', 0L, TIMESTAMP'2026-10-15 12:00:00'), "
        "(DATE'2026-10-15', 'b.parquet', 0L, TIMESTAMP'2026-10-16 12:00:00') "
        "AS t(_source_day, _source_file, _source_row, _ingested_at)"
    )
    for frame in (rows, rows.drop("_source_row")):
        counted = {
            (row["_source_day"], row["_source_file"], row["rows"], row["twice"])
            for row in file_counts(frame).collect()
        }
        assert counted == {(DAYS[0], "a.parquet", 2, False), (DAYS[0], "b.parquet", 2, True)}


@pytest.mark.parametrize("days", [0, -1])
def test_seal_after_days_is_at_least_one(days: int) -> None:
    # Sealing today's folder would skip files the collector is still writing.
    with pytest.raises(ValidationError):
        Settings(_env_file=None, lakehouse_seal_after_days=days)
