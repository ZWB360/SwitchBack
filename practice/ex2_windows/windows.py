"""Exercise 2: windows. Your code: see BRIEF.md.

Each function raises NotStarted until you write it, and the grader reports it as
"not started" until then. Keep the names and parameters: the grader calls them.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from practice._kit.stub import NotStarted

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

# Read each card from your own explain(), of the DataFrame BRIEF.md names:
# PLAN_CARD_2A, first_listing: {"shuffles": int, "shuffle_keys": [column, ...]}
# PLAN_CARD_2B, complete_polls: {"join": "broadcast" or "sort-merge", "shuffles": int}
# PLAN_CARD_2C, first_receipts: {"shuffles": int, "windows": int}
PLAN_CARD_2A: dict[str, object] | None = None
PLAN_CARD_2B: dict[str, object] | None = None
PLAN_CARD_2C: dict[str, object] | None = None


def latest_log_row(collection_log: DataFrame) -> DataFrame:
    """One row per poll: its latest log row, then observed_date_utc (step 2a)."""
    raise NotStarted("latest_log_row")


def first_listing(wait_times: DataFrame) -> DataFrame:
    """One row per poll and ride: its first raw row, with raw_row_count (step 2a)."""
    raise NotStarted("first_listing")


def complete(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    """The poll_log rows of the complete polls, unnumbered (step 2b)."""
    raise NotStarted("complete")


def number_polls(complete_polls: DataFrame) -> DataFrame:
    """Complete polls with poll_sequence: 1, 2, 3 per park (step 2b)."""
    raise NotStarted("number_polls")


def complete_polls(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    """Given: int_complete_polls, the two halves above composed."""
    return number_polls(complete(poll_log, wait_polls))


def first_receipts(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """One row per reading: its first receipt, with values over all its receipts (step 2c)."""
    raise NotStarted("first_receipts")


def with_observation_key(readings: DataFrame) -> DataFrame:
    """Stretch (step 2c): readings plus observation_key, as DuckDB computes it."""
    raise NotStarted("with_observation_key")
