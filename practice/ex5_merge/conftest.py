"""Exercise 5's fixtures: a fresh poll_log (5a), and a bronze log with its poll_log (5b)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from practice.ex5_merge._tables import full_rebuild, land, log_row, poll, write_poll_log
from ridequeues.lakehouse import silver

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

STARTING_POLLS = [
    poll("a", 1, "2026-09-01 10:00:00"),
    poll("b", 1, "2026-09-02 10:00:00"),
    poll("c", 1, "2026-09-03 10:00:00"),
    poll("d", 2, "2026-09-03 11:00:00"),
    poll(None, 3, "2026-09-02 12:00:00"),
    poll("t", 4, None),
]
FIRST_BRONZE = [
    log_row("p1", 1, "2026-09-01 10:00:00", file="f1.parquet"),
    log_row("p2", 1, "2026-09-02 10:00:00", file="f2.parquet"),
    log_row("p3", 2, "2026-09-02 11:00:00", file="f3.parquet"),
]


@dataclass(frozen=True)
class Lake:
    bronze: Path
    poll_log: Path


@pytest.fixture
def poll_log(spark: SparkSession, tmp_path: Path) -> Path:
    """poll_log over three days and the NULL day, with a NULL cycle_id poll: version 0."""
    path = tmp_path / "d" / "lakehouse" / "silver" / "poll_log"
    write_poll_log(spark, path, STARTING_POLLS)
    return path


@pytest.fixture
def lake(spark: SparkSession, tmp_path: Path) -> Lake:
    """Bronze at version 0, and poll_log built from it in full (set-up plumbing)."""
    root = tmp_path / "d" / "lakehouse"
    bronze, poll_log = root / "bronze" / "collection_log", root / "silver" / "poll_log"
    land(spark, bronze, FIRST_BRONZE)
    silver.write_table(full_rebuild(spark, bronze), poll_log, "observed_date_utc")
    return Lake(bronze, poll_log)
