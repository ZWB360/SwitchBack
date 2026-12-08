"""Exercise 5's tables, laid out as module 3 lays out its lakehouse.

A small poll_log at <d>/lakehouse/silver/poll_log (step 5a) and a bronze
collection_log at <d>/lakehouse/bronze/collection_log (step 5b), so the answer key
can call module 3. The gate's oracle is module 3's full rebuild (build_poll_log over
all of bronze), which shares no code with the merge path.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from practice._kit.data import columns_of, values
from practice._kit.delta import latest_version
from ridequeues.lakehouse import silver
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

POLL_LOG = (
    "cycle_id string, park_id bigint, observed_at timestamp, http_status bigint, "
    "ride_count bigint, duration_ms double, error string, is_demo boolean, "
    "observed_date_utc date"
)
POLL_LOG_COLUMNS = [name for name, _ in columns_of(POLL_LOG)]
KEYS = "cycle_id string, park_id bigint"
BRONZE = (
    "cycle_id string, park_id bigint, observed_at timestamp, http_status bigint, "
    "ride_count bigint, duration_ms double, error string, is_demo boolean, "
    "_source_file string, _source_row bigint, _source_modified_at timestamp, "
    "_ingested_at timestamp, _source_day date"
)
LANDED = "2026-09-04 00:00:00"


def poll(
    cycle: str | None, park: int, at: str | None, *, status: int = 200, count: int = 2
) -> tuple[Any, ...]:
    """One poll_log row; its partition is the UTC day of ``at`` (NULL for no time)."""
    return (cycle, park, at, status, count, 1.0, None, True, None if at is None else at[:10])


def log_row(
    cycle: str | None,
    park: int,
    at: str | None,
    *,
    status: int = 200,
    file: str,
    row: int = 0,
    day: str | None = None,
) -> tuple[Any, ...]:
    """One bronze collection_log row: its raw file, position and day folder."""
    source_day = day if day is not None else (at or "")[:10]
    return (cycle, park, at, status, 2, 1.0, None, True, file, row, LANDED, LANDED, source_day)


def read(spark: SparkSession, table: Path) -> DataFrame:
    return spark.read.format("delta").load(table.resolve().as_posix())


def write_poll_log(spark: SparkSession, table: Path, rows: list[tuple[Any, ...]]) -> None:
    frame = values(spark, POLL_LOG, rows)
    frame.write.format("delta").partitionBy("observed_date_utc").save(table.resolve().as_posix())


def land(spark: SparkSession, bronze: Path, rows: list[tuple[Any, ...]]) -> int:
    """Append rows to bronze in one commit, as a bronze run does; return the new version."""
    frame = values(spark, BRONZE, rows)
    writer = frame.write.format("delta").mode("append").partitionBy("_source_day")
    writer.save(bronze.resolve().as_posix())
    return latest_version(bronze)


def full_rebuild(spark: SparkSession, bronze: Path) -> DataFrame:
    """poll_log rebuilt from all of bronze by module 3's own builder: the gate's oracle."""
    rows = silver.bronze_columns(read(spark, bronze), SOURCES["collection_log"])
    return silver.build_poll_log({"collection_log": rows})


def files_by_day(spark: SparkSession, table: Path) -> dict[str, set[str]]:
    """A partitioned poll_log's data files, by the day folder each is in."""
    by_day: dict[str, set[str]] = {}
    for file in read(spark, table).inputFiles():
        folder = next(part for part in file.split("/") if part.startswith("observed_date_utc="))
        by_day.setdefault(folder.split("=", 1)[1], set()).add(file)
    return by_day
