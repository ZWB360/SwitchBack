"""Exercise 3's answer key. OPEN AFTER YOU PASS: it shows the answers.

Compare with ``silver.build_ride_versions`` (src/ridequeues/lakehouse/silver.py:556-668):
``islands`` restates its first half (597-625), which module 3 keeps inside that
function; ``ride_versions`` is the function itself; ``write_delta`` is
``silver.write_table`` (787-802); ``ride_history`` chains module 3's builders.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as F

from practice._kit.data import empty, raw_rows
from ridequeues.config import Settings
from ridequeues.lakehouse import rules, silver

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = ["PLAN_CARD_3A", "islands", "ride_history", "ride_versions", "write_delta"]

PLAN_CARD_3A: dict[str, object] | None = {"shuffles": 1, "shuffle_keys": ["park_id", "ride_id"]}
# build_wait_polls reads only stale_after_minutes from its settings: this folder is never used.
UNUSED = Settings(_env_file=None, data_dir=Path("practice-answer-key-unused"))


def islands(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """silver.py:597-625: the appearances, the starts, the running count, then the groups."""
    numbered = complete_polls.select("cycle_id", "park_id", "poll_sequence")
    appearances = wait_polls.join(numbered, ["cycle_id", "park_id"], "inner")
    by_poll = Window.partitionBy("park_id", "ride_id").orderBy(
        *rules.order_nulls_last("poll_sequence")
    )
    land_name = F.coalesce(F.col("land_name"), F.lit(""))
    land_id = F.coalesce(F.col("land_id"), F.lit(-1))
    previous = appearances.withColumns(
        {
            "_previous_sequence": F.lag("poll_sequence").over(by_poll),
            "_previous_name": F.lag("ride_name").over(by_poll),
            "_previous_land_name": F.lag(land_name).over(by_poll),
            "_previous_land_id": F.lag(land_id).over(by_poll),
        }
    )
    starts = (
        F.col("_previous_sequence").isNull()
        | (F.col("poll_sequence") != F.col("_previous_sequence") + 1)
        | (F.col("ride_name") != F.col("_previous_name"))
        | (land_name != F.col("_previous_land_name"))
        | (land_id != F.col("_previous_land_id"))
    )
    labeled = previous.withColumn("version", F.sum(F.when(starts, 1).otherwise(0)).over(by_poll))
    groups = ("park_id", "ride_id", "ride_name", "land_id", "land_name", "is_demo", "version")
    return labeled.groupBy(*groups).agg(
        F.min("observed_at").alias("valid_from"),
        F.max("poll_sequence").alias("last_sequence"),
    )


def ride_versions(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    return silver.build_ride_versions(wait_polls, complete_polls)


def write_delta(frame: DataFrame, path: Path) -> None:
    silver.write_table(frame, path)


def ride_history(spark: SparkSession, raw_dir: Path) -> DataFrame:
    """Module 3's chain on the kit's batch reader: poll log, wait polls, complete polls, versions."""
    poll_log = silver.build_poll_log({"collection_log": raw_rows(spark, raw_dir, "collection_log")})
    no_parks = empty(spark, "park_id bigint, timezone string")
    bronze = {"wait_times": raw_rows(spark, raw_dir, "wait_times")}
    wait_polls = silver.build_wait_polls(bronze, no_parks, UNUSED)
    complete = silver.build_complete_polls(poll_log, wait_polls)
    return silver.build_ride_versions(wait_polls, complete)
