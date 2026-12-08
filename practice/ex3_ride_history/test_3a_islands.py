"""Step 3a's grader: islands, dim_ride's first three CTEs (gaps and islands)."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from practice._kit.check import (
    assert_dtypes,
    assert_lazy,
    assert_no_python_udf,
    assert_rows,
    assert_same_rows,
    need,
    plan_facts,
    tripwire,
)
from practice._kit.dbt import dbt_frame, dbt_query_frame, dim_ride_groups_sql
from practice.ex3_ride_history._polls import Listing, history_polls

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

COLUMNS = [
    ("park_id", "bigint"),
    ("ride_id", "bigint"),
    ("ride_name", "string"),
    ("land_id", "bigint"),
    ("land_name", "string"),
    ("is_demo", "boolean"),
    ("version", "bigint"),
    ("valid_from", "timestamp"),
    ("last_sequence", "bigint"),
]
SHOWN = ["ride_id", "ride_name", "land_id", "land_name", "version", "valid_from", "last_sequence"]
TWO_POLLS: list[Listing] = [(1, 10, "A", None, None), (2, 10, "B", None, None)]


def _islands(
    spark: SparkSession, solution: Any, listings: list[Listing], **polls: Any
) -> DataFrame:
    waits, complete = history_polls(spark, listings, **polls)
    frame: DataFrame = solution.islands(waits, complete)
    return frame


def test_rule_2_a_null_name_starts_nothing(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 10, "A", None, None),
        (2, 10, None, None, None),
        (3, 10, "A", None, None),
    ]
    assert_rows(
        _islands(spark, solution, listings, polls=3),
        [(10, "A", None, None, 1, "10:00:00", 3), (10, None, None, None, 1, "10:05:00", 2)],
        columns=SHOWN,
        rule="Rule 2: ride_name <> the previous name is NULL when either is NULL, and NULL "
        "starts nothing; Rule 4: the raw names still make two groups in version 1",
        hint="Rule 2, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_4_a_land_flip_groups_by_the_raw_values(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 11, "B", None, None),
        (2, 11, "B", -1, ""),
        (3, 11, "B", None, None),
    ]
    assert_rows(
        _islands(spark, solution, listings, polls=3),
        [(11, "B", None, None, 1, "10:00:00", 3), (11, "B", -1, "", 1, "10:05:00", 2)],
        columns=SHOWN,
        rule="Rule 4: NULL/NULL and ''/-1 are equal after coalesce (no new version) but are "
        "two raw groups, which overlap",
        hint="Rule 4, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_2_a_missed_poll_starts_an_island(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [(poll, 20, "Back", None, None) for poll in (1, 2, 4)]
    assert_rows(
        _islands(spark, solution, listings, polls=4),
        [(20, "Back", None, None, 1, "10:00:00", 2), (20, "Back", None, None, 2, "10:15:00", 4)],
        columns=SHOWN,
        rule="Rule 2: poll_sequence not the previous one + 1 (the ride missed poll 3) starts one",
        hint="Rule 2, Hint 2",
        time_format="HH:mm:ss",
    )


def test_rule_2_a_rename_starts_an_island(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 22, "Old", None, None),
        (2, 22, "Old", None, None),
        (3, 22, "New", None, None),
        (4, 22, "New", None, None),
    ]
    assert_rows(
        _islands(spark, solution, listings, polls=4),
        [(22, "New", None, None, 2, "10:10:00", 4), (22, "Old", None, None, 1, "10:00:00", 2)],
        columns=SHOWN,
        rule="Rule 2: a new name starts an island; Rule 3: the version counts the starts",
        hint="Rule 3, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_2_a_land_id_change_starts_an_island(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 12, "C", 1, "North"),
        (2, 12, "C", 1, "North"),
        (3, 12, "C", 2, "North"),
    ]
    assert_rows(
        _islands(spark, solution, listings, polls=3),
        [(12, "C", 1, "North", 1, "10:00:00", 2), (12, "C", 2, "North", 2, "10:10:00", 3)],
        columns=SHOWN,
        rule="Rule 2: coalesce(land_id, -1) differing from the previous row's starts an island",
        hint="Rule 2, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_5_valid_from_is_the_first_receipt(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [(1, 30, "Short", None, None), (2, 30, "Short", None, None)]
    frame = _islands(
        spark, solution, listings, polls=2, received={1: "10:00:00.120000"}, logged={1: "09:59:30"}
    )
    assert_rows(
        frame,
        [(30, "Short", None, None, 1, "10:00:00.120", 2)],
        columns=SHOWN,
        rule="Rule 5: valid_from is the earliest wait_polls.observed_at (a receipt), not a log time",
        hint="Rule 5, Hint 1",
        time_format="HH:mm:ss.SSS",
    )


def test_types_3a(spark: SparkSession, solution: Any) -> None:
    frame = _islands(spark, solution, TWO_POLLS, polls=2).select(*[name for name, _ in COLUMNS])
    assert_dtypes(
        frame, COLUMNS, rule="Types: the nine island columns; version and last_sequence BIGINT"
    )


def test_rule_6_lag_and_the_running_sum_share_one_shuffle(
    spark: SparkSession, solution: Any
) -> None:
    facts = plan_facts(_islands(spark, solution, TWO_POLLS, polls=2))
    assert facts.shuffles == 1, (
        f"Rule 6: {facts.shuffles} shuffles: lag and the running sum share one window, and the "
        "groupBy's keys include the ride, whose partitioning it can reuse"
    )
    # A window with no partitionBy shuffles to one partition, which hashes on nothing.
    hashed = facts.shuffle_keys[0] if facts.shuffle_keys else []
    assert sorted(hashed) == ["park_id", "ride_id"], (
        f"Rule 6: the shuffle hashes on {hashed}, not on the ride (park_id, ride_id)"
    )


def test_plan_card_3a(spark: SparkSession, solution: Any) -> None:
    card = need(solution.PLAN_CARD_3A, "PLAN_CARD_3A")
    facts = plan_facts(_islands(spark, solution, TWO_POLLS, polls=2))
    keys = sorted(key for keys in facts.shuffle_keys for key in keys)
    mine = {"shuffles": card.get("shuffles"), "shuffle_keys": sorted(card.get("shuffle_keys", []))}
    assert mine == {"shuffles": facts.shuffles, "shuffle_keys": keys}, (
        "Plan card 3A: the Exchange nodes of your islands' plan, and the columns they hash"
    )


def test_house_rules_3a(spark: SparkSession, solution: Any) -> None:
    waits, complete = history_polls(spark, TWO_POLLS, polls=2)
    assert_lazy(
        lambda: solution.islands(tripwire(waits), tripwire(complete)),
        rule="House rules: islands only plans",
    )
    assert_no_python_udf(solution.islands(waits, complete), rule="House rules: no Python UDF")


@pytest.mark.exam
def test_exam_matches_dim_rides_groups(
    spark: SparkSession, solution: Any, edge_warehouse: Path, tmp_path: Path
) -> None:
    waits = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    complete = dbt_frame(spark, edge_warehouse, "complete_polls", tmp_path)
    expected = dbt_query_frame(spark, edge_warehouse, dim_ride_groups_sql(), tmp_path, "groups")
    assert_same_rows(
        solution.islands(waits, complete),
        expected,
        [name for name, _ in COLUMNS],
        rule="Exam: your islands equal dbt's own groups CTE (dim_ride.sql lines 1-16, run in DuckDB)",
    )
