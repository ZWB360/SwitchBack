"""Exercise 4's answer key. OPEN AFTER YOU PASS: it shows the answers.

Thin adapters onto module 3's bronze (src/ridequeues/lakehouse/bronze.py):
``start_query`` (313-330) starts the stream that ``_read`` (612-627) and
``_with_metadata`` (630-660) build; ``run_bronze`` runs it inside ``BRONZE_CONF``
(224-248); ``_lost_checkpoint`` (388-416) refuses a lost checkpoint; ``raw_root``
(333-343) spells the raw folder as it is on disk.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from ridequeues.config import Settings
from ridequeues.lakehouse import bronze
from ridequeues.lakehouse.layout import Lakehouse
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

__all__ = ["CheckpointLost", "land_parks", "land_parks_safely", "start_parks_stream"]

CheckpointLost = bronze.CheckpointLost


def _settings(raw_dir: Path, table: Path, checkpoint: Path) -> Settings:
    """Module 3 derives every path from Settings: check the grader laid them out its way."""
    settings = Settings(_env_file=None, data_dir=Path(raw_dir).parent)
    lakehouse = Lakehouse(settings)
    expected = (lakehouse.bronze("parks"), lakehouse.checkpoint("parks", None))
    if (Path(table), Path(checkpoint)) != expected:
        raise ValueError(f"The answer key needs module 3's layout: {expected}")
    return settings


def start_parks_stream(
    spark: SparkSession,
    raw_dir: Path,
    table: Path,
    checkpoint: Path,
    *,
    max_files_per_trigger: int = 1000,
) -> StreamingQuery:
    settings = _settings(raw_dir, table, checkpoint)
    return bronze.start_query(
        settings, spark, SOURCES["parks"], None, max_files_per_trigger=max_files_per_trigger
    )


def land_parks(spark: SparkSession, raw_dir: Path, table: Path, checkpoint: Path) -> int:
    settings = _settings(raw_dir, table, checkpoint)
    with bronze._session_conf(spark, bronze.BRONZE_CONF):
        query = bronze.start_query(settings, spark, SOURCES["parks"], None)
        try:
            query.awaitTermination()  # raises the query's error, if it failed
        finally:
            query.stop()
    return sum(progress.numInputRows for progress in query.recentProgress)


def land_parks_safely(spark: SparkSession, raw_dir: Path, table: Path, checkpoint: Path) -> int:
    """Module 3's start_query already refuses a lost checkpoint and resolves the spelling."""
    return land_parks(spark, raw_dir, table, checkpoint)
