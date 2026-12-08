"""Exercise 3: ride history. Your code: see BRIEF.md.

Each function raises NotStarted until you write it, and the grader reports it as
"not started" until then. Keep the names and parameters: the grader calls them.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from practice._kit.stub import NotStarted

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = ["PLAN_CARD_3A", "islands", "ride_history", "ride_versions", "write_delta"]

# From explain() of islands(...): {"shuffles": int, "shuffle_keys": [column, ...]}.
PLAN_CARD_3A: dict[str, object] | None = None


def islands(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """One row per group of a ride's consecutive polls: dim_ride's first three CTEs (step 3a)."""
    raise NotStarted("islands")


def ride_versions(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """dim_ride's history: versions, retired rows and ride_key, at silver's types (step 3b)."""
    raise NotStarted("ride_versions")


def write_delta(frame: DataFrame, path: Path) -> None:
    """Replace the Delta table at ``path`` with ``frame``, in one commit (step 3c)."""
    raise NotStarted("write_delta")


def ride_history(spark: SparkSession, raw_dir: Path) -> DataFrame:
    """Your own chain, from raw files to ride versions (step 3c): see BRIEF.md."""
    raise NotStarted("ride_history")
