"""Exercise 4: streaming. Your code: see BRIEF.md.

Each function raises NotStarted until you write it, and the grader reports it as
"not started" until then. Keep the names and parameters: the grader calls them.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from practice._kit.stub import NotStarted

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

__all__ = ["CheckpointLost", "land_parks", "land_parks_safely", "start_parks_stream"]


class CheckpointLost(RuntimeError):
    """Raised by land_parks_safely: the table holds rows but its checkpoint is gone (step 4b)."""


def start_parks_stream(
    spark: SparkSession,
    raw_dir: Path,
    table: Path,
    checkpoint: Path,
    *,
    max_files_per_trigger: int = 1000,
) -> StreamingQuery:
    """Start the stream that lands raw/parks in the Delta table, and return at once (step 4a)."""
    raise NotStarted("start_parks_stream")


def land_parks(spark: SparkSession, raw_dir: Path, table: Path, checkpoint: Path) -> int:
    """Run the stream to its end; return the rows it read; raise if it failed (step 4a)."""
    raise NotStarted("land_parks")


def land_parks_safely(spark: SparkSession, raw_dir: Path, table: Path, checkpoint: Path) -> int:
    """land_parks, refusing a lost checkpoint and any other spelling of raw_dir (step 4b)."""
    raise NotStarted("land_parks_safely")
