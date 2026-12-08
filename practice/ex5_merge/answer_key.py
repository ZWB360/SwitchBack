"""Exercise 5's answer key. OPEN AFTER YOU PASS: it shows the answers.

Step 5a: ``refresh._Work._merge`` (src/ridequeues/lakehouse/refresh.py:1021-1084) and
``_days_sql`` (1139-1151). Step 5b: ``refresh.new_polls`` (422-464) finds the polls of
bronze's new commits with a Delta stream; ``silver.semi_join`` and ``build_poll_log``
(silver.py:805-820, 435-448) recompute them.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from practice._kit.data import values
from practice._kit.delta import MergeOutcome, latest_version
from ridequeues.config import Settings
from ridequeues.lakehouse import refresh, silver
from ridequeues.lakehouse.layout import Lakehouse, _absolute
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = ["changed_polls", "changed_polls_streaming", "refresh_poll_log", "replace_polls"]

POLL_KEYS = "cycle_id string, park_id bigint"


def _settings(table: Path, layer: str, name: str) -> Settings:
    """Module 3 derives every path from Settings: check the grader laid them out its way."""
    settings = Settings(_env_file=None, data_dir=Path(table).parents[2])
    expected = getattr(Lakehouse(settings), layer)(name)
    if Path(table) != expected:
        raise ValueError(f"The answer key needs module 3's layout: {expected}")
    return settings


def replace_polls(
    spark: SparkSession,
    table: Path,
    deletes: DataFrame,
    inserts: DataFrame,
    days: Collection[date | None],
) -> MergeOutcome:
    settings = _settings(table, "silver", "poll_log")
    # _merge reads the lakehouse's paths and the session, never the plan.
    work = refresh._Work(settings, spark, None, refresh.RefreshReport(), 0.0)  # type: ignore[arg-type]
    step = work._merge("poll_log", silver.POLL, deletes, inserts, days)
    return MergeOutcome(
        step.version,
        step.rows_written,
        step.rows_deleted or 0,
        step.rows_copied,
        step.files_added,
        step.files_removed,
    )


def changed_polls(spark: SparkSession, bronze: Path, since: int) -> DataFrame:
    if latest_version(bronze) <= since:  # a stream past the last commit would fail
        return values(spark, POLL_KEYS, [])
    lakehouse = Lakehouse(_settings(bronze, "bronze", "collection_log"))
    polls = refresh.new_polls(spark, lakehouse, "collection_log", after=since, run_id="practice")
    keys = list(dict.fromkeys((poll.cycle_id, poll.park_id) for poll in polls))
    return values(spark, POLL_KEYS, keys)


def changed_polls_streaming(
    spark: SparkSession, bronze: Path, since: int, checkpoint: Path
) -> DataFrame:
    """refresh.new_polls is that stream (with its own checkpoint under _ckpt/s)."""
    return changed_polls(spark, bronze, since)


def refresh_poll_log(spark: SparkSession, bronze: Path, poll_log: Path, since: int) -> int:
    latest = latest_version(bronze)
    if latest <= since:
        return since
    keys = changed_polls(spark, bronze, since)
    if keys.isEmpty():  # commits that add no row, such as OPTIMIZE's
        return latest
    rows = spark.read.format("delta").option("versionAsOf", latest).load(_absolute(str(bronze)))
    dirty = silver.semi_join(rows, keys, silver.POLL)
    inserts = silver.build_poll_log(
        {"collection_log": silver.bronze_columns(dirty, SOURCES["collection_log"])}
    )
    days = {
        row["_day"]
        for row in dirty.select(F.to_date("observed_at").alias("_day")).distinct().collect()
    }
    replace_polls(spark, poll_log, keys, inserts, days)
    return latest
