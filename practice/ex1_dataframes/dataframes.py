"""Exercise 1: DataFrame basics. Your code: see BRIEF.md.

Each function raises NotStarted until you write it, and the grader reports it as
"not started" until then. Keep the names and parameters: the grader calls them.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from practice._kit.stub import NotStarted

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = [
    "COLLECTION_LOG_DDL",
    "PLAN_CARD_1A",
    "WAIT_TIMES_DDL",
    "open_long_waits",
    "read_raw",
    "with_quality_flags",
]

# Step 1a, rule 1: each raw contract (src/ridequeues/ingestion/storage.py) as a Spark
# DDL string, in the contract's column order: "cycle_id STRING, park_id BIGINT, ...".
WAIT_TIMES_DDL = ""
COLLECTION_LOG_DDL = ""

# Step 1a: read from explain() of open_long_waits(raw, min_wait=60):
# {"columns_read": <the fields in ReadSchema>, "shuffles": <the Exchange nodes>}.
PLAN_CARD_1A: dict[str, int] | None = None


def read_raw(spark: SparkSession, raw_dir: Path, dataset: str, ddl: str) -> DataFrame:
    """Every raw row of ``raw_dir/<dataset>``, then ``_source_file`` and ``_source_row``.

    Step 1a, rules 1 to 6: the declared schema ``ddl``; every ``*.parquet`` file in
    ``<dataset>/park_id=*/dt=*/``; no column from a folder name; no other file; no
    file opened while the DataFrame is built; ``_source_file`` (the path relative to
    ``raw_dir``, with forward slashes) and ``_source_row`` from Spark's ``_metadata``.
    """
    raise NotStarted("read_raw")


def open_long_waits(raw: DataFrame, *, min_wait: int) -> DataFrame:
    """park_id, ride_id, observed_at, wait_minutes of open rides waiting at least ``min_wait``.

    Step 1a, rules 7 and 8: a NULL wait or open state drops the row, and both
    conditions reach the Parquet reader.
    """
    raise NotStarted("open_long_waits")


def with_quality_flags(
    rows: DataFrame, *, stale_after_minutes: float, max_wait_minutes: float
) -> DataFrame:
    """``rows``, then source_age_minutes, is_stale, is_outlier and is_unknown, in that order.

    Step 1b: stg_wait_times.sql lines 13 and 23-25. No flag is ever NULL.
    """
    raise NotStarted("with_quality_flags")
