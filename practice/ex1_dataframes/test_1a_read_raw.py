"""Step 1a's grader: read the raw files the way dbt's raw_table does (BRIEF.md, step 1a).

Expected rows come from pyarrow reading each raw file on its own, never from Spark.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

from practice._kit.check import (
    assert_dtypes,
    assert_lazy,
    assert_no_python_udf,
    assert_rows,
    assert_same_rows,
    need,
    plan_facts,
    tripwire,
)
from practice._kit.data import values
from ridequeues.config import Settings
from ridequeues.ingestion.storage import (
    COLLECTION_LOG_SCHEMA,
    WAIT_TIMES_SCHEMA,
    initialize_raw,
    write_collection_log,
    write_wait_times,
)
from ridequeues.lakehouse.sources import arrow_to_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DAY = datetime(2026, 9, 1, 10, tzinfo=UTC)  # the collector's writers take aware datetimes
CONTRACTS = {"wait_times": WAIT_TIMES_SCHEMA, "collection_log": COLLECTION_LOG_SCHEMA}
DDLS = {"wait_times": "WAIT_TIMES_DDL", "collection_log": "COLLECTION_LOG_DDL"}
SOURCE_COLUMNS = [("_source_file", "string"), ("_source_row", "bigint")]
USED = {"park_id", "ride_id", "observed_at", "wait_minutes", "is_open"}
WAITS = (
    "cycle_id string, park_id bigint, ride_id bigint, ride_name string, land_id bigint, "
    "land_name string, observed_at timestamp, source_updated_at timestamp, "
    "wait_minutes bigint, is_open boolean, is_demo boolean, payload_json string"
)


def _wait(cycle: str, park: int, ride: int, at: datetime) -> dict[str, Any]:
    return {
        "cycle_id": cycle,
        "park_id": park,
        "ride_id": ride,
        "ride_name": f"Ride {ride}",
        "land_id": None,
        "land_name": None,
        "observed_at": at,
        "source_updated_at": at - timedelta(minutes=1),
        "wait_minutes": 10 * ride,
        "is_open": ride != 3,
        "is_demo": True,
        "payload_json": None,
    }


def _log(cycle: str, park: int, at: datetime, rides: int) -> dict[str, Any]:
    return {
        "cycle_id": cycle,
        "park_id": park,
        "observed_at": at,
        "http_status": 200,
        "ride_count": rides,
        "duration_ms": 1.0,
        "error": None,
        "is_demo": True,
    }


@pytest.fixture(scope="module")
def raw(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Three parks over two days, landed by the collector's own writers, plus planted files."""
    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("raw1a"), is_demo=True)
    for day in (DAY, DAY + timedelta(days=1)):
        for park in (101, 102, 103):
            cycle = f"c{park}-{day:%d}"
            rows = [_wait(cycle, park, ride, day) for ride in (1, 2, 3)]
            write_wait_times(rows, settings, park, day, cycle)
            write_collection_log([_log(cycle, park, day, len(rows))], settings, park, day, cycle)
    # Its folder says park 51; the rows inside say park 999 (rule 3).
    write_wait_times([_wait("odd", 999, ride, DAY) for ride in (1, 2)], settings, 51, DAY, "odd")
    initialize_raw(settings)  # the hidden _schema.parquet files beside the park folders
    folder = settings.raw_dir / "wait_times" / "park_id=101" / f"dt={DAY:%Y-%m-%d}"
    (folder / "notes.txt").write_text("not a Parquet file", encoding="utf-8")  # rule 4
    (folder / ".x.tmp").write_bytes(b"a writer's temporary file")  # rule 4
    return settings.raw_dir


@pytest.fixture(scope="module")
def waits(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> DataFrame:
    """Hand-made wait rows in a Parquet file, read with a declared schema: a plan with a scan."""
    seen, source = "2026-09-01 10:00:00", "2026-09-01 09:59:00"
    rows = [
        ("c1", 1, ride, name, None, None, seen, source, wait, opened, False, None)
        for ride, name, wait, opened in (
            (11, "Short", 59, True),
            (12, "Edge", 60, True),
            (13, "Long", 90, True),
            (14, "No wait", None, True),
            (15, "Closed", 90, False),
            (16, "Unknown", 90, None),
        )
    ]
    folder = (tmp_path_factory.mktemp("waits") / "waits").resolve().as_posix()
    values(spark, WAITS, rows).write.parquet(folder)
    return spark.read.schema(WAITS).parquet(folder)


def _files(raw: Path, dataset: str) -> list[Path]:
    """The files rule 2 reads: *.parquet in the day folders, hidden ones aside."""
    found = (raw / dataset).glob("park_id=*/dt=*/*.parquet")
    return sorted(path for path in found if not path.name.startswith((".", "_")))


def _expected(spark: SparkSession, raw: Path, dataset: str, folder: Path) -> DataFrame:
    """Every raw row, read by pyarrow file by file, with its file and its position."""
    tables = []
    for path in _files(raw, dataset):
        table = pq.ParquetFile(path).read()  # one file: no column from its folder names
        relative = path.relative_to(raw).as_posix()
        table = table.append_column("_source_file", pa.array([relative] * table.num_rows))
        table = table.append_column("_source_row", pa.array(range(table.num_rows), pa.int64()))
        tables.append(table)
    target = folder / f"expected_{dataset}.parquet"
    pq.write_table(pa.concat_tables(tables), target)
    schema = arrow_to_spark(CONTRACTS[dataset])
    schema = schema.add("_source_file", "string").add("_source_row", "long")
    return spark.read.schema(schema).parquet(target.resolve().as_posix())


def _read(spark: SparkSession, solution: Any, raw: Path, dataset: str) -> DataFrame:
    ddl = need(getattr(solution, DDLS[dataset]), DDLS[dataset])
    frame: DataFrame = solution.read_raw(spark, raw, dataset, ddl)
    return frame


@pytest.mark.parametrize("dataset", ["wait_times", "collection_log"])
def test_rule_1_the_schema_is_the_contract(
    spark: SparkSession, solution: Any, raw: Path, dataset: str
) -> None:
    frame = _read(spark, solution, raw, dataset)
    contract = [(f.name, f.dataType.simpleString()) for f in arrow_to_spark(CONTRACTS[dataset])]
    assert_dtypes(
        frame,
        contract + SOURCE_COLUMNS,
        rule="Rule 1: exactly the contract's columns, in its order and types, then "
        "_source_file and _source_row (Arrow's int64 is BIGINT; a UTC time is TIMESTAMP)",
    )


@pytest.mark.parametrize("dataset", ["wait_times", "collection_log"])
def test_rule_2_every_raw_row_is_read_once(
    spark: SparkSession, solution: Any, raw: Path, dataset: str, tmp_path: Path
) -> None:
    frame = _read(spark, solution, raw, dataset)
    expected = _expected(spark, raw, dataset, tmp_path)
    assert_same_rows(
        frame,
        expected,
        expected.columns,
        rule="Rule 2: every row of every *.parquet file in <dataset>/park_id=*/dt=*/, once",
    )


def test_rule_3_folder_names_never_become_columns(
    spark: SparkSession, solution: Any, raw: Path
) -> None:
    frame = _read(spark, solution, raw, "wait_times")
    assert "dt" not in frame.columns, "Rule 3: a dt column came from the dt= folder names"
    assert_rows(
        frame.where(F.col("cycle_id") == "odd").select("park_id").distinct(),
        [(999,)],
        columns=["park_id"],
        rule="Rule 3: park_id comes from the file (999), not from its park_id=51 folder",
        hint="Rule 3, Hint 1",
    )


def test_rule_4_other_files_are_ignored(spark: SparkSession, solution: Any, raw: Path) -> None:
    frame = _read(spark, solution, raw, "wait_times")
    expected = sum(pq.ParquetFile(path).metadata.num_rows for path in _files(raw, "wait_times"))
    try:
        rows = frame.count()
    except Exception as error:
        first = str(error).strip().splitlines()[0]
        pytest.fail(
            f"Rule 4: reading failed ({first}): notes.txt or a hidden file was read as Parquet",
            pytrace=False,
        )
    assert rows == expected, "Rule 4: only *.parquet files, and no hidden one, are read"


def test_rule_5_building_the_dataframe_opens_no_file(
    spark: SparkSession, solution: Any, tmp_path: Path
) -> None:
    ddl = need(solution.WAIT_TIMES_DDL, "WAIT_TIMES_DDL")
    folder = tmp_path / "raw" / "wait_times" / "park_id=1" / "dt=2026-09-01"
    folder.mkdir(parents=True)
    (folder / "000000000000_c1_corrupt.parquet").write_bytes(b"not a Parquet file")
    try:
        solution.read_raw(spark, tmp_path / "raw", "wait_times", ddl)
    except Exception as error:
        first = str(error).strip().splitlines()[0]
        pytest.fail(
            f"Rule 5: read_raw opened a file while it built the DataFrame ({first}). With a "
            "declared schema Spark plans the read from the folder listing alone; inferring a "
            "schema, or an action such as count(), opens files.",
            pytrace=False,
        )


def test_rule_6_the_source_columns_come_from_metadata(
    spark: SparkSession, solution: Any, raw: Path
) -> None:
    frame = _read(spark, solution, raw, "wait_times")
    mine = {
        (row["_source_file"], row["_source_row"]): row["ride_id"]
        for row in frame.select("_source_file", "_source_row", "ride_id").collect()
    }
    expected = {}
    for path in _files(raw, "wait_times"):
        rides = pq.ParquetFile(path).read(columns=["ride_id"]).column(0).to_pylist()
        relative = path.relative_to(raw).as_posix()
        expected.update({(relative, position): ride for position, ride in enumerate(rides)})
    assert mine == expected, (
        "Rule 6: _source_file is the file's path relative to raw_dir, with forward slashes, "
        "and _source_row the row's position in that file, both from _metadata"
    )


def test_rule_7_open_long_waits(solution: Any, waits: DataFrame) -> None:
    result = solution.open_long_waits(waits, min_wait=60)
    assert result.columns == ["park_id", "ride_id", "observed_at", "wait_minutes"], (
        "Rule 7: return park_id, ride_id, observed_at and wait_minutes"
    )
    assert_rows(
        result,
        [(1, 12, "2026-09-01 10:00:00", 60), (1, 13, "2026-09-01 10:00:00", 90)],
        columns=result.columns,
        rule="Rule 7: open, and waiting at least min_wait; a NULL in either drops the row",
        hint="Rule 7, Hint 1",
    )


def test_rule_8_the_filter_reaches_the_parquet_reader(solution: Any, waits: DataFrame) -> None:
    facts = plan_facts(solution.open_long_waits(waits, min_wait=60))
    assert set(facts.read_schema) == USED, (
        f"Rule 8: ReadSchema lists {facts.read_schema}: Spark should read only the five "
        "columns the function uses"
    )
    assert "GreaterThanOrEqual(wait_minutes,60)" in facts.pushed_filters, (
        f"Rule 8: PushedFilters is {facts.pushed_filters or 'empty'}: the wait test did not "
        "reach Parquet. A cast or a Python function keeps a filter in Spark."
    )
    assert "is_open" in facts.pushed_filters, "Rule 8: the open test did not reach Parquet"


def test_plan_card_1a(solution: Any, waits: DataFrame) -> None:
    card = need(solution.PLAN_CARD_1A, "PLAN_CARD_1A")
    facts = plan_facts(solution.open_long_waits(waits, min_wait=60))
    assert card == {"columns_read": len(facts.read_schema), "shuffles": facts.shuffles}, (
        "Plan card 1A: count the fields in ReadSchema and the Exchange nodes of your plan"
    )


def test_house_rules_1a(solution: Any, waits: DataFrame) -> None:
    assert_lazy(
        lambda: solution.open_long_waits(tripwire(waits), min_wait=60),
        rule="House rules: open_long_waits only plans; it runs no Spark job",
    )
    assert_no_python_udf(
        solution.open_long_waits(waits, min_wait=60), rule="House rules: no Python UDF"
    )
