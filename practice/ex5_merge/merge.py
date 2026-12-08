"""Exercise 5: Delta MERGE. Your code: see BRIEF.md.

Each function raises NotStarted until you write it, and the grader reports it as
"not started" until then. Keep the names and parameters: the grader calls them.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

from practice._kit.delta import MergeOutcome
from practice._kit.stub import NotStarted

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = ["changed_polls", "changed_polls_streaming", "refresh_poll_log", "replace_polls"]


def replace_polls(
    spark: SparkSession,
    table: Path,
    deletes: DataFrame,
    inserts: DataFrame,
    days: Collection[date | None],
) -> MergeOutcome:
    """One MERGE: each key in deletes loses its rows and gets its inserts (step 5a)."""
    raise NotStarted("replace_polls")


def changed_polls(spark: SparkSession, bronze: Path, since: int) -> DataFrame:
    """The distinct (cycle_id, park_id) of the rows bronze's commits after ``since`` added (5b)."""
    raise NotStarted("changed_polls")


def refresh_poll_log(spark: SparkSession, bronze: Path, poll_log: Path, since: int) -> int:
    """Bring poll_log up to bronze's latest version; return that version (step 5b)."""
    raise NotStarted("refresh_poll_log")


def changed_polls_streaming(
    spark: SparkSession, bronze: Path, since: int, checkpoint: Path
) -> DataFrame:
    """Stretch (5b): changed_polls from a Delta stream that starts after ``since``."""
    raise NotStarted("changed_polls_streaming")
