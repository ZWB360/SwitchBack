"""Step 4a's grader: land the park catalogue exactly once (Structured Streaming into Delta).

Expected values come from pyarrow, os.stat and the raw _delta_log JSON, never from
Spark. A streaming query takes seconds to start and stop on Windows, so each test
runs at most three.
"""

from __future__ import annotations

import os
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

from practice._kit.check import assert_dtypes
from practice._kit.delta import (
    checkpoint_id,
    commit_actions,
    commit_info,
    latest_version,
    log_versions,
    txn_app_ids,
)
from practice.ex4_streaming._lake import (
    DAYS,
    Lake,
    land,
    raw_files,
    raw_rows_per_file,
    table_rows_per_file,
)
from ridequeues.ingestion.storage import PARKS_SCHEMA
from ridequeues.lakehouse.sources import arrow_to_spark

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.stream
BRONZE_COLUMNS = [
    ("_source_file", "string"),
    ("_source_row", "bigint"),
    ("_source_modified_at", "timestamp"),
    ("_ingested_at", "timestamp"),
    ("_source_day", "date"),
]


def _land(spark: SparkSession, solution: Any, lake: Lake) -> int:
    rows: int = solution.land_parks(spark, lake.raw, lake.table, lake.checkpoint)
    return rows


def _table(spark: SparkSession, lake: Lake) -> DataFrame:
    return spark.read.format("delta").load(lake.table.resolve().as_posix())


def test_rule_4_the_first_run_lands_each_file_once(
    spark: SparkSession, solution: Any, lake: Lake
) -> None:
    read = _land(spark, solution, lake)
    expected = raw_rows_per_file(lake.raw)
    assert table_rows_per_file(spark, lake.table) == expected, (
        "Rules 1 and 4: each raw file's rows land once; the empty, hidden and stray files add nothing"
    )
    assert read == sum(expected.values()), "land_parks returns the rows the run read"


def test_rule_2_columns_and_types(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    contract = [(f.name, f.dataType.simpleString()) for f in arrow_to_spark(PARKS_SCHEMA)]
    assert_dtypes(
        _table(spark, lake),
        contract + BRONZE_COLUMNS,
        rule="Rule 2: the 11 contract columns, then bronze's five, in order and types",
    )


def test_rule_3_partitioned_by_day(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    first = commit_actions(lake.table, 0)
    metadata = next(action["metaData"] for action in first if "metaData" in action)
    assert metadata["partitionColumns"] == ["_source_day"], "Rule 3: partitioned by _source_day"


def test_rule_2_where_each_row_came_from(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    frame = _table(spark, lake)
    rows = frame.select("_source_file", "_source_row", "park_id").collect()
    positions = {(row["_source_file"], row["_source_row"]): row["park_id"] for row in rows}
    expected = {}
    for path in raw_files(lake.raw):
        parks = pq.ParquetFile(path).read(columns=["park_id"]).column(0).to_pylist()
        relative = path.relative_to(lake.raw).as_posix()
        expected.update({(relative, position): park for position, park in enumerate(parks)})
    assert positions == expected, (
        "Rule 2: _source_file is the file relative to raw_dir; _source_row the row's position"
    )
    by_file = frame.groupBy("_source_file").agg(
        F.max(F.unix_micros("_source_modified_at")).alias("modified"),
        F.max(F.date_format("_source_day", "yyyy-MM-dd")).alias("day"),
    )
    for row in by_file.collect():
        name = row["_source_file"]
        assert abs(row["modified"] / 1e6 - (lake.raw / name).stat().st_mtime) < 1, (
            f"Rule 2: _source_modified_at of {name} is the file's modification time"
        )
        assert name.split("/")[1] == f"dt={row['day']}", "Rule 2: _source_day is the dt= date"
    assert frame.where(F.col("_ingested_at").isNull()).count() == 0, "Rule 2: _ingested_at is set"


def test_rule_4_a_rerun_lands_nothing(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    versions, rows = log_versions(lake.table), table_rows_per_file(spark, lake.table)
    assert _land(spark, solution, lake) == 0, "Rule 4: a run with nothing new reads nothing"
    assert log_versions(lake.table) == versions, "Rule 4: and makes no Delta commit"
    assert table_rows_per_file(spark, lake.table) == rows


def test_rule_5_new_files_land_only_their_rows(
    spark: SparkSession, solution: Any, lake: Lake
) -> None:
    _land(spark, solution, lake)
    before = latest_version(lake.table)
    land(lake.settings, DAYS[0] + timedelta(hours=3), [7], "old-day")
    land(lake.settings, DAYS[-1] + timedelta(days=1), [8], "new-day")
    _land(spark, solution, lake)
    assert table_rows_per_file(spark, lake.table) == raw_rows_per_file(lake.raw), (
        "Rule 5: new files, in an old day folder and a new one, land only their own rows"
    )
    query_id = checkpoint_id(lake.checkpoint)
    for version in range(before + 1, latest_version(lake.table) + 1):
        info = commit_info(lake.table, version)
        assert info["operation"] == "STREAMING UPDATE", (
            f"Rule 3: commit {version} is {info['operation']}"
        )
        assert info["operationParameters"]["outputMode"] == "Append", "Rule 3: append only"
        assert txn_app_ids(lake.table, version) == [query_id], (
            "Rule 4: each commit records the query's id in Delta's txn action: that is how the "
            "sink skips a batch it already holds"
        )


def test_rule_6_a_late_file_still_lands(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    late = land(lake.settings, DAYS[0] + timedelta(hours=4), [9], "restored")
    old = time.time() - 10 * 24 * 3600
    os.utime(late, (old, old))
    _land(spark, solution, lake)
    assert late.relative_to(lake.raw).as_posix() in table_rows_per_file(spark, lake.table), (
        "Rule 6: a file modified 10 days before the newest still lands; Spark's maxFileAge "
        "(7 days by default) skips it"
    )


def test_rule_7_no_query_is_left_running(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _land(spark, solution, lake)
    assert spark.streams.active == [], "Rule 7: land_parks stops its query"
    broken = lake.raw / "parks" / f"dt={DAYS[-1]:%Y-%m-%d}" / "235959000000_broken_0.parquet"
    broken.write_bytes(b"not a Parquet file")
    with pytest.raises(Exception):  # noqa: B017 - any Spark error will do
        _land(spark, solution, lake)
    assert spark.streams.active == [], "Rule 7: a failed run raises, and stops its query too"
