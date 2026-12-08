"""Step 2b's grader: int_complete_polls, the complete polls numbered per park."""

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
from practice._kit.data import values
from practice._kit.dbt import dbt_frame

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

LOG = (
    "cycle_id string, park_id bigint, observed_at timestamp, http_status bigint, "
    "ride_count bigint, duration_ms double, error string, is_demo boolean"
)
RIDES = "cycle_id string, park_id bigint, ride_id bigint"
COMPLETE_POLLS = [
    ("cycle_id", "string"),
    ("park_id", "bigint"),
    ("observed_at", "timestamp"),
    ("http_status", "bigint"),
    ("ride_count", "bigint"),
    ("duration_ms", "double"),
    ("error", "string"),
    ("is_demo", "boolean"),
    ("poll_sequence", "bigint"),
]
AT = "2026-09-01 11:00:00"


def _log(
    cycle: str | None,
    at: str | None,
    count: int | None,
    *,
    park: int = 601,
    status: int | None = 200,
    error: str | None = None,
) -> tuple[Any, ...]:
    return (cycle, park, at, status, count, 1.0, error, True)


def _complete(spark: SparkSession, solution: Any, logs: list[Any], rides: list[Any]) -> DataFrame:
    frame: DataFrame = solution.complete(values(spark, LOG, logs), values(spark, RIDES, rides))
    return frame


def _all(spark: SparkSession, solution: Any, logs: list[Any], rides: list[Any]) -> DataFrame:
    frame: DataFrame = solution.complete_polls(
        values(spark, LOG, logs), values(spark, RIDES, rides)
    )
    return frame


def test_rule_1_a_failed_poll_is_not_complete(spark: SparkSession, solution: Any) -> None:
    logs = [
        _log("c010", "2026-09-01 10:10:00", 1),
        _log("c020", "2026-09-01 10:20:00", 0, status=503, error="failure"),
    ]
    assert_rows(
        _complete(spark, solution, logs, [("c010", 601, 1)]),
        [("c010",)],
        columns=["cycle_id"],
        rule="Rule 1: a complete poll succeeded: HTTP 200",
        hint="Rule 1, Hint 1",
    )


def test_rule_1_an_error_makes_a_poll_incomplete(spark: SparkSession, solution: Any) -> None:
    logs = [_log("c030", "2026-09-01 10:30:00", 1, error="late")]
    assert_rows(
        _complete(spark, solution, logs, [("c030", 601, 1)]),
        [],
        columns=["cycle_id"],
        rule="Rule 1: a poll with an error is not complete, whatever its status",
        hint="Rule 1, Hint 1",
    )


def test_rule_1_a_missing_ride_makes_a_poll_incomplete(spark: SparkSession, solution: Any) -> None:
    logs = [_log("c075", "2026-09-01 11:15:00", 3), _log("c076", "2026-09-01 11:16:00", 2)]
    rides = [("c075", 601, 1), ("c075", 601, 2), ("c076", 601, 1), ("c076", 601, 2)]
    assert_rows(
        _complete(spark, solution, logs, rides),
        [("c076",)],
        columns=["cycle_id"],
        rule="Rule 1: ride_count must equal the poll's wait_polls rows (c075 logged 3, sent 2)",
        hint="Rule 1, Hint 2",
    )


def test_rule_1_a_poll_with_no_rides_can_be_complete(spark: SparkSession, solution: Any) -> None:
    assert_rows(
        _complete(spark, solution, [_log("c085", "2026-09-01 11:25:00", 0)], []),
        [("c085",)],
        columns=["cycle_id"],
        rule="Rule 1: a poll with no wait_polls rows has 0 rides, so ride_count 0 is complete",
        hint="Rule 1, Hint 2",
    )


def test_rule_1_wait_times_without_a_log_row_make_no_poll(
    spark: SparkSession, solution: Any
) -> None:
    logs = [_log("c079", "2026-09-01 11:19:00", 1)]
    assert_rows(
        _complete(spark, solution, logs, [("c079", 601, 1), ("c080", 601, 1)]),
        [("c079",)],
        columns=["cycle_id"],
        rule="Rule 1: a poll is a log row; wait times without one make no poll",
    )


def test_rule_2_a_null_count_or_status_drops_the_poll(spark: SparkSession, solution: Any) -> None:
    logs = [
        _log("n1", "2026-09-01 10:00:00", None),
        _log("n2", "2026-09-01 10:05:00", 1, status=None),
    ]
    assert_rows(
        _complete(spark, solution, logs, [("n1", 601, 1), ("n2", 601, 1)]),
        [],
        columns=["cycle_id"],
        rule="Rule 2: a NULL ride_count or http_status makes the test NULL, which drops the poll",
        hint="Rule 2, Hint 1",
    )


def test_rule_3_a_null_cycle_id_matches_nothing(spark: SparkSession, solution: Any) -> None:
    logs = [
        _log(None, "2026-09-01 10:00:00", 1, park=601),
        _log(None, "2026-09-01 10:00:00", 0, park=602),
    ]
    assert_rows(
        _complete(spark, solution, logs, [(None, 601, 1)]),
        [(None, 602)],
        columns=["cycle_id", "park_id"],
        rule="Rule 3: polls match on column names (SQL's USING), so a NULL cycle_id matches "
        "nothing: park 601's logged ride is never counted; park 602 logged none",
        hint="Rule 3, Hint 1",
    )


def test_rule_4_equal_times_number_by_cycle(spark: SparkSession, solution: Any) -> None:
    logs = [
        _log("k-b", "2026-09-01 12:00:00", 2, park=603),
        _log("k-a", "2026-09-01 12:00:00", 2, park=603),
        _log("k0", "2026-09-01 11:00:00", 2, park=603),
    ]
    numbered = solution.number_polls(values(spark, LOG, logs))
    assert_rows(
        numbered,
        [("k-a", 2), ("k-b", 3), ("k0", 1)],
        columns=["cycle_id", "poll_sequence"],
        rule="Rule 4: each park's polls numbered by observed_at, then cycle_id",
        hint="Rule 4, Hint 1",
    )


def test_rule_4_a_timeless_log_is_numbered_last(spark: SparkSession, solution: Any) -> None:
    logs = [_log("c010", None, 1, park=605), _log("c005", "2026-09-01 10:05:00", 2, park=605)]
    assert_rows(
        solution.number_polls(values(spark, LOG, logs)),
        [("c005", 1), ("c010", 2)],
        columns=["cycle_id", "poll_sequence"],
        rule="Rule 4: NULLs last: a log without a time is numbered last",
        hint="Rule 4, Hint 1",
    )


def test_rule_4_incomplete_polls_take_no_number(spark: SparkSession, solution: Any) -> None:
    logs = [
        _log("c1", "2026-09-01 10:00:00", 1),
        _log("c2", "2026-09-01 10:05:00", 1, status=503),
        _log("c3", "2026-09-01 10:10:00", 1),
    ]
    rides = [("c1", 601, 1), ("c2", 601, 1), ("c3", 601, 1)]
    assert_rows(
        _all(spark, solution, logs, rides),
        [("c1", 1), ("c3", 2)],
        columns=["cycle_id", "poll_sequence"],
        rule="Rule 4: filter first, then number: SQL's WHERE runs before window functions",
        hint="Rule 4, Hint 2",
    )


def test_rule_5_types(spark: SparkSession, solution: Any) -> None:
    frame = _all(spark, solution, [_log("c1", AT, 1)], [("c1", 601, 1)])
    assert_dtypes(
        frame,
        COMPLETE_POLLS,
        rule="Rule 5: the 8 log columns, then poll_sequence as a BIGINT (Spark's row_number "
        "is an INT)",
    )


def test_plan_card_2b(spark: SparkSession, solution: Any) -> None:
    card = need(solution.PLAN_CARD_2B, "PLAN_CARD_2B")
    facts = plan_facts(_all(spark, solution, [_log("c1", AT, 1)], [("c1", 601, 1)]))
    join = "broadcast" if facts.broadcast_joins else "sort-merge" if facts.sort_merge_joins else ""
    assert card == {"join": join, "shuffles": facts.shuffles}, (
        "Plan card 2B: complete_polls' join strategy and its Exchange nodes"
    )


def test_house_rules_2b(spark: SparkSession, solution: Any) -> None:
    logs = tripwire(values(spark, LOG, [_log("c1", AT, 1)]))
    rides = tripwire(values(spark, RIDES, [("c1", 601, 1)]))
    assert_lazy(lambda: solution.complete_polls(logs, rides), rule="House rules: only plans")
    frame = _all(spark, solution, [_log("c1", AT, 1)], [("c1", 601, 1)])
    assert_no_python_udf(frame, rule="House rules: no Python UDF")


@pytest.mark.exam
def test_exam_matches_int_complete_polls(
    spark: SparkSession, solution: Any, edge_warehouse: Path, tmp_path: Path
) -> None:
    poll_log = dbt_frame(spark, edge_warehouse, "poll_log", tmp_path)
    wait_polls = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    expected = dbt_frame(spark, edge_warehouse, "complete_polls", tmp_path)
    assert_same_rows(
        solution.complete_polls(poll_log, wait_polls),
        expected,
        [name for name, _ in COMPLETE_POLLS],
        rule="Exam: fed dbt's stg_collection_log and stg_wait_times, you build int_complete_polls",
    )
