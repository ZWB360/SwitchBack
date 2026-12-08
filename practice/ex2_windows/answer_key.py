"""Exercise 2's answer key. OPEN AFTER YOU PASS: it shows the answers.

Thin adapters onto module 3 (src/ridequeues/lakehouse/silver.py). Compare with:
``_first`` (823-833) and ``rules.order_nulls_last`` (rules.py:49-68);
``build_poll_log`` (435-448); ``build_wait_polls`` (451-497); ``complete`` and
``number_polls`` (521-553); ``with_reading`` and ``build_wait_readings`` (671-784).
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from practice._kit.data import empty
from ridequeues.config import Settings
from ridequeues.lakehouse import rules, silver
from ridequeues.lakehouse.equivalence import TABLES
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

__all__ = [
    "PLAN_CARD_2A",
    "PLAN_CARD_2B",
    "PLAN_CARD_2C",
    "complete",
    "complete_polls",
    "first_listing",
    "first_receipts",
    "latest_log_row",
    "number_polls",
    "with_observation_key",
]

FIRST_LISTING = (
    "cycle_id",
    "park_id",
    "ride_id",
    "ride_name",
    "land_id",
    "land_name",
    "observed_at",
    "source_updated_at",
    "wait_minutes",
    "is_open",
    "is_demo",
    "raw_row_count",
)
FIRST_RECEIPT = tuple(c for c in silver.READING_COLUMNS if c not in ("observation_key", "ride_key"))
# build_wait_polls reads only stale_after_minutes from its settings: this folder is never used.
UNUSED = Settings(_env_file=None, data_dir=Path("practice-answer-key-unused"))

PLAN_CARD_2A: dict[str, object] | None = {
    "shuffles": 1,
    "shuffle_keys": ["cycle_id", "park_id", "ride_id"],
}
PLAN_CARD_2B: dict[str, object] | None = {"join": "broadcast", "shuffles": 2}
PLAN_CARD_2C: dict[str, object] | None = {"shuffles": 1, "windows": 2}


def latest_log_row(collection_log: DataFrame) -> DataFrame:
    bronze = {"collection_log": silver.bronze_columns(collection_log, SOURCES["collection_log"])}
    return silver.build_poll_log(bronze)


def first_listing(wait_times: DataFrame) -> DataFrame:
    """build_wait_polls with no parks (every zone UTC), cut to the step's columns."""
    no_parks = empty(wait_times.sparkSession, "park_id bigint, timezone string")
    bronze = {"wait_times": silver.bronze_columns(wait_times, SOURCES["wait_times"])}
    return silver.build_wait_polls(bronze, no_parks, UNUSED).select(*FIRST_LISTING)


def complete(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    return silver.complete(poll_log, wait_polls)


def number_polls(complete_polls: DataFrame) -> DataFrame:
    return silver.number_polls(complete_polls)


def complete_polls(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    return silver.build_complete_polls(poll_log, wait_polls)


def first_receipts(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """build_wait_readings with no ride versions (ride_key is then NULL, and dropped)."""
    ddl = ", ".join(f"{n} {k}" for n, k in TABLES["ride_versions"].silver_dtypes())
    no_versions = empty(wait_polls.sparkSession, ddl)
    readings = silver.build_wait_readings(wait_polls, complete_polls, no_versions)
    return readings.select(*FIRST_RECEIPT)


def with_observation_key(readings: DataFrame) -> DataFrame:
    """silver.py:762-766, restated: the key is built inside build_wait_readings."""
    source_text = F.coalesce(
        rules.ts_key_text("source_updated_at"),
        F.concat(F.lit("receipt:"), rules.ts_key_text("observed_at")),
    )
    key = F.md5(F.concat(F.col("ride_id").cast("string"), F.lit(":"), source_text))
    return readings.withColumn("observation_key", key)
