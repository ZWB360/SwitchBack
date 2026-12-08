"""Step 2c's grader: readings, fact_wait_observation's de-duplication."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from practice._kit.check import (
    assert_lazy,
    assert_no_python_udf,
    assert_rows,
    assert_same_rows,
    need,
    plan_facts,
    tripwire,
)
from practice._kit.data import typed, values
from practice._kit.dbt import dbt_frame
from ridequeues.lakehouse.equivalence import TABLES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

WAITS = (
    "cycle_id string, park_id bigint, ride_id bigint, ride_name string, observed_at timestamp, "
    "source_updated_at timestamp, wait_minutes bigint, is_open boolean"
)
POLLS = "cycle_id string, park_id bigint"
FIRST_RECEIPT = [
    (name, kind)
    for name, kind in TABLES["wait_readings"].silver_dtypes()
    if name not in ("observation_key", "ride_key")
]
ALPHA = [
    ("c000", 601, 701, "Alpha", "2026-09-01 10:00:00", "2026-09-01 10:00:00", 10, True),
    ("c005", 601, 701, "Alpha", "2026-09-01 10:05:00", "2026-09-01 10:00:00", 10, True),
    ("c010", 601, 701, "Alpha", "2026-09-01 10:10:00", "2026-09-01 10:00:00", 30, True),
]
ALPHA_POLLS = [("c000", 601), ("c005", 601), ("c010", 601)]


def _readings(
    spark: SparkSession, solution: Any, receipts: list[Any], complete: list[Any]
) -> DataFrame:
    wait_polls = typed(values(spark, WAITS, receipts), "wait_polls")
    frame: DataFrame = solution.first_receipts(wait_polls, values(spark, POLLS, complete))
    return frame


def test_rule_4_conflicting_waits(spark: SparkSession, solution: Any) -> None:
    assert_rows(
        _readings(spark, solution, ALPHA, ALPHA_POLLS),
        [(701, "2026-09-01 10:00:00", "2026-09-01 10:10:00", 3, 10, True)],
        columns=[
            "ride_id",
            "observed_at",
            "last_observed_at",
            "poll_count",
            "wait_minutes",
            "source_conflict",
        ],
        rule="Rule 4: one reading over three receipts: the first receipt's values, poll_count "
        "3, the latest receipt, and a conflict (waits 10 and 30)",
        hint="Rule 4, Hint 1",
    )


def test_rule_4_null_is_a_value(spark: SparkSession, solution: Any) -> None:
    table = [
        ("a", 1, 10, True),
        ("b", 1, 10, True),
        ("a", 2, None, True),
        ("b", 2, 10, True),
        ("a", 3, 10, None),
        ("b", 3, 10, False),
        ("a", 4, None, None),
        ("b", 4, None, None),
    ]
    times = {"a": "2026-09-01 10:00:00", "b": "2026-09-01 10:05:00"}
    receipts = [
        (cycle, 1, ride, f"Ride {ride}", times[cycle], "2026-09-01 09:59:00", wait, opened)
        for cycle, ride, wait, opened in table
    ]
    assert_rows(
        _readings(spark, solution, receipts, [("a", 1), ("b", 1)]),
        [(1, 2, False), (2, 2, True), (3, 2, True), (4, 2, False)],
        columns=["ride_id", "poll_count", "source_conflict"],
        rule="Rule 4: more than one wait or open state is a conflict, NULL counting as a value",
        hint="Rule 4, Hint 2",
    )


def test_rule_3_a_collision_keeps_the_first_park(spark: SparkSession, solution: Any) -> None:
    receipts = [
        ("c100", 602, 9001, "Shared B", "2026-09-01 11:40:00", "2026-09-01 11:39:00", 15, True),
        ("c100", 601, 9001, "Shared A", "2026-09-01 11:40:00", "2026-09-01 11:39:00", 15, True),
    ]
    assert_rows(
        _readings(spark, solution, receipts, [("c100", 601), ("c100", 602)]),
        [(9001, 601, "Shared A", True, 2)],
        columns=["ride_id", "park_id", "ride_name", "park_collision", "poll_count"],
        rule="Rule 3: the first receipt by observed_at, cycle_id, then park_id; Rule 4: one "
        "ride id in two parks is a collision",
        hint="Rule 3, Hint 1",
    )


def test_rule_2_no_source_time_means_one_reading_per_receipt(
    spark: SparkSession, solution: Any
) -> None:
    receipts = [
        ("c000", 601, 703, "Unavailable", "2026-09-01 10:00:00", None, None, None),
        ("c005", 601, 703, "Unavailable", "2026-09-01 10:05:00", None, None, None),
    ]
    assert_rows(
        _readings(spark, solution, receipts, [("c000", 601), ("c005", 601)]),
        [(703, "2026-09-01 10:00:00", True, 1), (703, "2026-09-01 10:05:00", True, 1)],
        columns=["ride_id", "source_identity_at", "source_timestamp_missing", "poll_count"],
        rule="Rule 2: with no source time, the reading's time is the receipt's own",
        hint="Rule 2, Hint 1",
    )


def test_rule_2_one_sourceless_reading_at_one_instant(spark: SparkSession, solution: Any) -> None:
    receipts = [
        ("k-b", 603, 852, "Wheel B", "2026-09-01 12:00:00", None, None, None),
        ("k-a", 603, 852, "Wheel A", "2026-09-01 12:00:00", None, None, None),
    ]
    assert_rows(
        _readings(spark, solution, receipts, [("k-a", 603), ("k-b", 603)]),
        [(852, "Wheel A", 2)],
        columns=["ride_id", "ride_name", "poll_count"],
        rule="Rules 2 and 3: two receipts at one instant are one reading, first receipt k-a "
        "(by cycle_id)",
        hint="Rule 3, Hint 1",
    )


def test_rule_1_incomplete_polls_add_nothing(spark: SparkSession, solution: Any) -> None:
    receipts = [
        ("c000", 601, 704, "Echo", "2026-09-01 10:00:00", "2026-09-01 09:59:00", 5, True),
        ("c075", 601, 704, "Echo", "2026-09-01 11:15:00", "2026-09-01 09:59:00", 40, True),
    ]
    assert_rows(
        _readings(spark, solution, receipts, [("c000", 601)]),
        [(704, 1, 5, False)],
        columns=["ride_id", "poll_count", "wait_minutes", "source_conflict"],
        rule="Rule 1: only rows of complete polls count",
        hint="Rule 1, Hint 1",
    )


def test_types_2c(spark: SparkSession, solution: Any) -> None:
    frame = _readings(spark, solution, ALPHA[:1], ALPHA_POLLS[:1])
    wanted = dict(FIRST_RECEIPT)
    assert sorted(frame.columns) == sorted(wanted), "Types: wait_readings' columns but the two keys"
    kinds = dict(frame.dtypes)
    differ = {name: (kinds[name], kind) for name, kind in wanted.items() if kinds[name] != kind}
    assert not differ, f"Types: (yours, expected) by column: {differ}"


def test_rule_5_one_shuffle(spark: SparkSession, solution: Any) -> None:
    facts = plan_facts(_readings(spark, solution, ALPHA, ALPHA_POLLS))
    assert facts.shuffles == 1, (
        f"Rule 5: {facts.shuffles} shuffles: every reading-level value comes from windows over "
        "one partition, so one Exchange serves them all"
    )


def test_plan_card_2c(spark: SparkSession, solution: Any) -> None:
    card = need(solution.PLAN_CARD_2C, "PLAN_CARD_2C")
    facts = plan_facts(_readings(spark, solution, ALPHA, ALPHA_POLLS))
    assert card == {"shuffles": facts.shuffles, "windows": facts.windows}, (
        "Plan card 2C: first_receipts' Exchange nodes and Window nodes"
    )


def test_house_rules_2c(spark: SparkSession, solution: Any) -> None:
    wait_polls = tripwire(typed(values(spark, WAITS, ALPHA), "wait_polls"))
    complete = tripwire(values(spark, POLLS, ALPHA_POLLS))
    assert_lazy(lambda: solution.first_receipts(wait_polls, complete), rule="Only plans")
    frame = _readings(spark, solution, ALPHA, ALPHA_POLLS)
    assert_no_python_udf(frame, rule="House rules: no Python UDF")


@pytest.mark.exam
def test_exam_matches_fact_wait_observation(
    spark: SparkSession, solution: Any, edge_warehouse: Path, tmp_path: Path
) -> None:
    wait_polls = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    complete = dbt_frame(spark, edge_warehouse, "complete_polls", tmp_path)
    names = [name for name, _ in FIRST_RECEIPT]
    expected = dbt_frame(spark, edge_warehouse, "wait_readings", tmp_path).select(*names)
    assert_same_rows(
        solution.first_receipts(wait_polls, complete),
        expected.distinct(),
        names,
        rule="Exam: your readings equal fact_wait_observation's (dbt repeats a reading once "
        "per ride version that holds it, so its rows are taken distinct)",
    )


@pytest.mark.stretch
def test_stretch_observation_key_matches_duckdb(spark: SparkSession, solution: Any) -> None:
    readings = values(
        spark,
        "ride_id bigint, source_updated_at timestamp, observed_at timestamp",
        [
            (5, "2026-09-01 10:00:00.12", "2026-09-01 10:05:00"),
            (6, None, "2026-09-01 10:05:00.000001"),
        ],
    )
    keyed = solution.with_observation_key(readings).select("ride_id", "observation_key")
    mine = {row["ride_id"]: row["observation_key"] for row in keyed.collect()}
    sql = (
        "SELECT md5(cast(?::BIGINT AS varchar) || ':' || coalesce(cast(?::TIMESTAMPTZ AS "
        "varchar), 'receipt:' || cast(?::TIMESTAMPTZ AS varchar)))"
    )
    cases = (
        (5, "2026-09-01 10:00:00.12+00", "2026-09-01 10:05:00+00"),
        (6, None, "2026-09-01 10:05:00.000001+00"),
    )
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        expected = {
            ride: db.execute(sql, [ride, source, seen]).fetchone()[0]
            for ride, source, seen in cases
        }
    assert mine == expected, (
        "Stretch: md5 of the ride and the time as DuckDB writes it: Spark's string cast plus "
        "'+00', or 'receipt:' and the receipt's time"
    )
