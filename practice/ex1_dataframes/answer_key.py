"""Exercise 1's answer key. OPEN AFTER YOU PASS: it shows the answers.

Thin adapters onto module 3, which is already proven equal to dbt. Compare with:
- step 1a: bronze's reader, bronze.py:612-660 (``_read`` and ``_with_metadata``), and
  ``source_file_column`` (bronze.py:447-472); walkthrough A6, exercise a;
- step 1b: rules.py:71-84 and 190-223, the expressions ``build_wait_polls`` selects
  (silver.py:479-495).
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from practice._kit.data import raw_rows
from ridequeues.lakehouse import rules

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

WAIT_TIMES_DDL = (
    "cycle_id STRING, park_id BIGINT, ride_id BIGINT, ride_name STRING, land_id BIGINT, "
    "land_name STRING, observed_at TIMESTAMP, source_updated_at TIMESTAMP, "
    "wait_minutes BIGINT, is_open BOOLEAN, is_demo BOOLEAN, payload_json STRING"
)
COLLECTION_LOG_DDL = (
    "cycle_id STRING, park_id BIGINT, observed_at TIMESTAMP, http_status BIGINT, "
    "ride_count BIGINT, duration_ms DOUBLE, error STRING, is_demo BOOLEAN"
)
PLAN_CARD_1A: dict[str, int] | None = {"columns_read": 5, "shuffles": 0}


def read_raw(spark: SparkSession, raw_dir: Path, dataset: str, ddl: str) -> DataFrame:
    """Bronze's reader as a batch read: the kit's ``raw_rows``, built from module 3's pieces."""
    return raw_rows(spark, raw_dir, dataset, ddl=ddl)


def open_long_waits(raw: DataFrame, *, min_wait: int) -> DataFrame:
    """Module 3 has no such function; walkthrough A6 exercise a filters the same way."""
    keep = (F.col("is_open") == F.lit(True)) & (F.col("wait_minutes") >= F.lit(min_wait))
    return raw.where(keep).select("park_id", "ride_id", "observed_at", "wait_minutes")


def with_quality_flags(
    rows: DataFrame, *, stale_after_minutes: float, max_wait_minutes: float
) -> DataFrame:
    age = rules.minutes_between("source_updated_at", "observed_at")
    return rows.withColumns(
        {
            "source_age_minutes": age,
            "is_stale": rules.is_stale(age, stale_after_minutes),
            "is_outlier": rules.is_outlier("wait_minutes", max_wait_minutes),
            "is_unknown": rules.is_unknown("wait_minutes", "is_open", "source_updated_at"),
        }
    )
