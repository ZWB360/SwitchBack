"""Hand-made polls of one park for exercise 3's graders.

A copy of the data part of tests/test_lakehouse_rules.py:425-463 (``_ride_history``):
polls 1 to n are park 1's complete polls, numbered in order, each received at
10:00 + 5(n - 1) minutes and logged at that time unless a test says otherwise.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING

from practice._kit.data import typed, values

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DAY = "2026-09-01"
# (poll, ride_id, ride_name, land_id, land_name): one wait_polls row
Listing = tuple[int, int, str | None, int | None, str | None]


def history_polls(
    spark: SparkSession,
    listings: Sequence[Listing],
    *,
    polls: int,
    received: Mapping[int, str] | None = None,
    logged: Mapping[int, str | None] | None = None,
) -> tuple[DataFrame, DataFrame]:
    """(wait_polls, complete_polls) of park 1 at silver's types; other columns NULL.

    ``received`` and ``logged`` give a poll's receipt or log time (``HH:MM:SS[.ffffff]``);
    a ``logged`` None is a log without a time.
    """

    def at(poll: int, given: Mapping[int, str | None] | None) -> str | None:
        if given is not None and poll in given:
            time = given[poll]
            return None if time is None else f"{DAY} {time}"
        minutes = 10 * 60 + 5 * (poll - 1)
        return f"{DAY} {minutes // 60:02d}:{minutes % 60:02d}:00"

    complete = values(
        spark,
        "cycle_id string, park_id bigint, observed_at timestamp, poll_sequence bigint",
        [(f"c{poll}", 1, at(poll, logged), poll) for poll in range(1, polls + 1)],
    )
    waits = values(
        spark,
        "cycle_id string, park_id bigint, ride_id bigint, ride_name string, land_id bigint, "
        "land_name string, observed_at timestamp",
        [
            (f"c{poll}", 1, ride, name, land_id, land, at(poll, received))
            for poll, ride, name, land_id, land in listings
        ],
    )
    return typed(waits, "wait_polls"), typed(complete, "complete_polls")
