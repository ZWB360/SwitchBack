"""Step 2a's grader: first rows, the row_number() of stg_wait_times and stg_collection_log.

dbt leaves two orders open on the edge-case dataset (poll c065's ride 731 and poll
c090's two log rows): the exams leave those groups out, and the literal tests below
pin silver's tie-breakers on copies of them.
"""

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
from practice._kit.data import raw_rows, values
from practice._kit.dbt import dbt_frame, drop_keys, tied_keys

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from ridequeues.config import Settings

WAITS = (
    "cycle_id string, park_id bigint, ride_id bigint, ride_name string, land_id bigint, "
    "land_name string, observed_at timestamp, source_updated_at timestamp, "
    "wait_minutes bigint, is_open boolean, is_demo boolean, payload_json string, "
    "_source_file string, _source_row bigint"
)
LOGS = (
    "cycle_id string, park_id bigint, observed_at timestamp, http_status bigint, "
    "ride_count bigint, duration_ms double, error string, is_demo boolean, "
    "_source_file string, _source_row bigint"
)
FIRST_LISTING = [
    ("cycle_id", "string"),
    ("park_id", "bigint"),
    ("ride_id", "bigint"),
    ("ride_name", "string"),
    ("land_id", "bigint"),
    ("land_name", "string"),
    ("observed_at", "timestamp"),
    ("source_updated_at", "timestamp"),
    ("wait_minutes", "bigint"),
    ("is_open", "boolean"),
    ("is_demo", "boolean"),
    ("raw_row_count", "bigint"),
]
LATEST_LOG = [
    ("cycle_id", "string"),
    ("park_id", "bigint"),
    ("observed_at", "timestamp"),
    ("http_status", "bigint"),
    ("ride_count", "bigint"),
    ("duration_ms", "double"),
    ("error", "string"),
    ("is_demo", "boolean"),
    ("observed_date_utc", "date"),
]
AT = "2026-09-01 11:00:00"
SOURCE = "2026-09-01 10:59:00"


def _wait(
    cycle: str,
    ride: int,
    name: str | None,
    wait: int,
    source: str | None = SOURCE,
    *,
    at: str = AT,
    land: tuple[int | None, str | None] = (None, None),
    file: str = "a.parquet",
    row: int = 0,
) -> tuple[Any, ...]:
    return (cycle, 601, ride, name, land[0], land[1], at, source, wait, True, True, None, file, row)


def _log(
    cycle: str,
    at: str | None,
    *,
    status: int = 200,
    error: str | None = None,
    file: str = "a.parquet",
    row: int = 0,
) -> tuple[Any, ...]:
    return (cycle, 601, at, status, 2, 1.0, error, True, file, row)


def _first(spark: SparkSession, solution: Any, rows: list[tuple[Any, ...]]) -> DataFrame:
    frame: DataFrame = solution.first_listing(values(spark, WAITS, rows))
    return frame


def _latest(spark: SparkSession, solution: Any, rows: list[tuple[Any, ...]]) -> DataFrame:
    frame: DataFrame = solution.latest_log_row(values(spark, LOGS, rows))
    return frame


def test_rule_1_one_row_per_poll_and_ride(spark: SparkSession, solution: Any) -> None:
    rows = [
        _wait("c060", 721, "A", 5, row=0),
        _wait("c060", 721, "A", 6, row=1),
        _wait("c061", 721, "A", 5, at="2026-09-01 11:05:00"),
        _wait("c060", 722, "B", 7, row=2),
    ]
    assert_rows(
        _first(spark, solution, rows),
        [("c060", 721), ("c060", 722), ("c061", 721)],
        columns=["cycle_id", "ride_id"],
        rule="Rule 1: one row per cycle_id, park_id and ride_id",
        hint="Rule 1, Hint 1",
    )


def test_rule_2_a_null_name_never_wins(spark: SparkSession, solution: Any) -> None:
    rows = [_wait("c060", 721, None, 6, row=0), _wait("c060", 721, "Named", 5, row=1)]
    assert_rows(
        _first(spark, solution, rows),
        [(721, "Named", 5)],
        columns=["ride_id", "ride_name", "wait_minutes"],
        rule="Rule 2: ride_name ascending, NULLs last, as DuckDB sorts (Spark puts NULLs "
        "first when ascending)",
        hint="Rule 2, Hint 1",
    )


def test_rule_2_a_known_source_time_beats_a_missing_one(spark: SparkSession, solution: Any) -> None:
    rows = [
        _wait("c060", 722, "Gamma", 5, None, row=0),
        _wait("c060", 722, "Gamma", 7, "2026-09-01 10:58:00", row=1),
    ]
    assert_rows(
        _first(spark, solution, rows),
        [(722, 7)],
        columns=["ride_id", "wait_minutes"],
        rule="Rule 2: source_updated_at descending, NULLs last",
        hint="Rule 2, Hint 1",
    )


def test_rule_2_the_earliest_receipt_wins(spark: SparkSession, solution: Any) -> None:
    rows = [
        _wait("c062", 723, "Delta", 8, at="2026-09-01 11:01:00", row=0),
        _wait("c062", 723, "Delta", 9, row=1),
    ]
    assert_rows(
        _first(spark, solution, rows),
        [(723, 9, 2)],
        columns=["ride_id", "wait_minutes", "raw_row_count"],
        rule="Rule 2: observed_at ascending comes first",
        hint="Rule 2, Hint 1",
    )


def test_rule_3_ties_go_to_the_first_file_then_row(spark: SparkSession, solution: Any) -> None:
    rows = [
        _wait("c065", 731, "Twin", 5, land=(1, "North"), file="b.parquet", row=0),
        _wait("c065", 731, "Twin", 5, land=(2, "South"), file="a.parquet", row=5),
        _wait("c065", 732, "Single", 5, land=(1, "North"), file="a.parquet", row=2),
        _wait("c065", 732, "Single", 5, land=(2, "South"), file="a.parquet", row=1),
    ]
    assert_rows(
        _first(spark, solution, rows),
        [(731, 2, "South"), (732, 2, "South")],
        columns=["ride_id", "land_id", "land_name"],
        rule="Rule 3: where dbt's order ties, the first _source_file, then the lowest "
        "_source_row, so every run keeps the same row",
        hint="Rule 3, Hint 1",
    )


def test_rule_4_raw_row_count_counts_every_raw_row(spark: SparkSession, solution: Any) -> None:
    rows = [
        _wait("c070", 741, "Replayed", 5, file="a.parquet", row=0),
        _wait("c070", 741, "Replayed", 5, file="b.parquet", row=0),  # the file landed twice
        _wait("c070", 742, "Single", 10, file="a.parquet", row=1),
        _wait("c070", 743, None, 6, file="a.parquet", row=2),
        _wait("c070", 743, "Named", 5, file="a.parquet", row=3),
    ]
    assert_rows(
        _first(spark, solution, rows),
        [(741, 2), (742, 1), (743, 2)],
        columns=["ride_id", "raw_row_count"],
        rule="Rule 4: raw_row_count counts every raw row of the poll and ride, replays and "
        "NULL names included: count(lit(1)), not count(column)",
        hint="Rule 4, Hint 1",
    )


def test_rule_5_upper_case_sorts_first(spark: SparkSession, solution: Any) -> None:
    rows = [_wait("c063", 751, "a", 5, row=0), _wait("c063", 751, "B", 6, row=1)]
    assert_rows(
        _first(spark, solution, rows),
        [(751, "B")],
        columns=["ride_id", "ride_name"],
        rule="Rule 5: strings compare byte by byte, so 'B' sorts before 'a'",
    )


def test_rule_2_the_latest_log_row_wins(spark: SparkSession, solution: Any) -> None:
    rows = [
        _log("c010", "2026-09-01 10:00:00", status=503, row=0),
        _log("c010", "2026-09-01 10:05:00", row=1),
    ]
    assert_rows(
        _latest(spark, solution, rows),
        [("c010", 200)],
        columns=["cycle_id", "http_status"],
        rule="Rule 2: a poll keeps its latest log row by observed_at",
        hint="Rule 2, Hint 1",
    )


def test_rule_2_a_log_row_without_a_time_loses(spark: SparkSession, solution: Any) -> None:
    rows = [_log("c011", None, row=0), _log("c011", "2026-09-01 10:00:00", status=503, row=1)]
    assert_rows(
        _latest(spark, solution, rows),
        [("c011", 503)],
        columns=["cycle_id", "http_status"],
        rule="Rule 2: observed_at descending, NULLs last",
        hint="Rule 2, Hint 1",
    )


def test_rule_3_log_ties_go_to_the_first_file(spark: SparkSession, solution: Any) -> None:
    rows = [
        _log("c090", "2026-09-01 11:30:00", status=503, error="timeout", file="b.parquet"),
        _log("c090", "2026-09-01 11:30:00", status=503, error="reset", file="a.parquet"),
    ]
    assert_rows(
        _latest(spark, solution, rows),
        [("c090", "reset")],
        columns=["cycle_id", "error"],
        rule="Rule 3: two log rows of a poll at one time: the first _source_file wins",
        hint="Rule 3, Hint 1",
    )


def test_observed_date_utc_is_the_utc_day(spark: SparkSession, solution: Any) -> None:
    rows = [_log("late", "2026-09-01 23:30:00"), _log("timeless", None)]
    assert_rows(
        _latest(spark, solution, rows),
        [("late", "2026-09-01"), ("timeless", None)],
        columns=["cycle_id", "observed_date_utc"],
        rule="observed_date_utc is the UTC date of observed_at (the session's zone is UTC)",
    )


def test_types_2a(spark: SparkSession, solution: Any) -> None:
    assert_dtypes(
        _first(spark, solution, [_wait("c1", 1, "A", 5)]),
        FIRST_LISTING,
        rule="Types: first_listing's columns in order; raw_row_count is a BIGINT",
    )
    assert_dtypes(
        _latest(spark, solution, [_log("c1", AT)]),
        LATEST_LOG,
        rule="Types: the eight log columns in order, then observed_date_utc, a DATE",
    )


def test_rule_6_one_shuffle_serves_both_windows(spark: SparkSession, solution: Any) -> None:
    facts = plan_facts(_first(spark, solution, [_wait("c1", 1, "A", 5), _wait("c1", 2, "B", 5)]))
    assert facts.shuffles == 1, (
        f"Rule 6: {facts.shuffles} shuffles; both windows partition by the same keys, so one "
        "Exchange can serve them"
    )
    assert sorted(facts.shuffle_keys[0]) == ["cycle_id", "park_id", "ride_id"], (
        f"Rule 6: the shuffle hashes on {facts.shuffle_keys[0]}"
    )


def test_plan_card_2a(spark: SparkSession, solution: Any) -> None:
    card = need(solution.PLAN_CARD_2A, "PLAN_CARD_2A")
    facts = plan_facts(_first(spark, solution, [_wait("c1", 1, "A", 5), _wait("c1", 2, "B", 5)]))
    keys = sorted(key for keys in facts.shuffle_keys for key in keys)
    mine = {"shuffles": card.get("shuffles"), "shuffle_keys": sorted(card.get("shuffle_keys", []))}
    assert mine == {"shuffles": facts.shuffles, "shuffle_keys": keys}, (
        "Plan card 2A: the Exchange nodes of first_listing's plan, and the columns they hash"
    )


def test_house_rules_2a(spark: SparkSession, solution: Any) -> None:
    waits = tripwire(values(spark, WAITS, [_wait("c1", 1, "A", 5)]))
    logs = tripwire(values(spark, LOGS, [_log("c1", AT)]))
    assert_lazy(lambda: solution.first_listing(waits), rule="House rules: first_listing only plans")
    assert_lazy(
        lambda: solution.latest_log_row(logs), rule="House rules: latest_log_row only plans"
    )
    assert_no_python_udf(_first(spark, solution, [_wait("c1", 1, "A", 5)]), rule="No Python UDF")


@pytest.mark.exam
def test_exam_first_listing_matches_stg_wait_times(
    spark: SparkSession, solution: Any, edge: Settings, edge_warehouse: Path, tmp_path: Path
) -> None:
    keys = ["cycle_id", "park_id", "ride_id"]
    tied = tied_keys(edge_warehouse, "wait_polls")
    mine = solution.first_listing(raw_rows(spark, edge.raw_dir, "wait_times"))
    dbt = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    assert_same_rows(
        drop_keys(spark, mine, tied, keys),
        drop_keys(spark, dbt, tied, keys),
        [name for name, _ in FIRST_LISTING],
        rule="Exam: first_listing equals stg_wait_times on every edge case (dbt's open tie aside)",
    )


@pytest.mark.exam
def test_exam_latest_log_row_matches_stg_collection_log(
    spark: SparkSession, solution: Any, edge: Settings, edge_warehouse: Path, tmp_path: Path
) -> None:
    keys = ["cycle_id", "park_id"]
    tied = tied_keys(edge_warehouse, "poll_log")
    mine = solution.latest_log_row(raw_rows(spark, edge.raw_dir, "collection_log"))
    dbt = dbt_frame(spark, edge_warehouse, "poll_log", tmp_path)
    assert_same_rows(
        drop_keys(spark, mine, tied, keys),
        drop_keys(spark, dbt, tied, keys),
        [name for name, _ in LATEST_LOG[:8]],
        rule="Exam: latest_log_row equals stg_collection_log on every edge case (dbt's open "
        "tie aside)",
    )
