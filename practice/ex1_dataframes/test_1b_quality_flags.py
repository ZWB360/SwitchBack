"""Step 1b's grader: stg_wait_times' quality flags (BRIEF.md, step 1b)."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from pyspark.sql import functions as F

from practice._kit.check import (
    assert_dtypes,
    assert_lazy,
    assert_no_python_udf,
    assert_rows,
    assert_same_rows,
    tripwire,
)
from practice._kit.data import values
from practice._kit.dbt import dbt_frame

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DDL = (
    "label string, observed_at timestamp, source_updated_at timestamp, wait_minutes bigint, "
    "is_open boolean"
)
FLAGS = ["source_age_minutes", "is_stale", "is_outlier", "is_unknown"]
BASE = [
    "cycle_id",
    "park_id",
    "ride_id",
    "observed_at",
    "source_updated_at",
    "wait_minutes",
    "is_open",
]
SEEN, SOURCE = "2026-09-01 10:00:00", "2026-09-01 09:59:00"


def _flags(solution: Any, rows: DataFrame) -> DataFrame:
    frame: DataFrame = solution.with_quality_flags(
        rows, stale_after_minutes=20, max_wait_minutes=600
    )
    return frame


def test_rule_1_the_age_counts_second_boundaries(spark: SparkSession, solution: Any) -> None:
    rows = values(
        spark,
        DDL,
        [
            ("boundary", "2026-09-09 10:00:01.1", "2026-09-09 10:00:00.9", 5, True),
            ("twenty minutes", "2026-09-09 10:20:00", "2026-09-09 10:00:00", 5, True),
            ("no source", "2026-09-09 10:00:00", None, 5, True),
        ],
    )
    assert_rows(
        _flags(solution, rows),
        [("boundary", 1 / 60), ("no source", None), ("twenty minutes", 20.0)],
        columns=["label", "source_age_minutes"],
        rule="Rule 1: whole second boundaries from source_updated_at to observed_at, over 60 "
        "as a DOUBLE (10:00:00.9 to 10:00:01.1 is one second); NULL without a source time",
        hint="Rule 1 (1b), Hint 1",
    )


def test_rule_2_stale_edges(spark: SparkSession, solution: Any) -> None:
    rows = values(
        spark,
        DDL,
        [
            ("1200 s old", "2026-09-01 10:20:00", "2026-09-01 10:00:00", 5, True),
            ("1201 s old", "2026-09-01 10:20:01", "2026-09-01 10:00:00", 5, True),
            ("299 s ahead", SEEN, "2026-09-01 10:04:59", 5, True),
            ("301 s ahead", SEEN, "2026-09-01 10:05:01", 5, True),
            ("no source", SEEN, None, 5, True),
        ],
    )
    assert_rows(
        _flags(solution, rows),
        [
            ("1200 s old", False),
            ("1201 s old", True),
            ("299 s ahead", False),
            ("301 s ahead", True),
            ("no source", True),
        ],
        columns=["label", "is_stale"],
        rule="Rule 2: stale above stale_after_minutes old or more than 5 minutes ahead; a "
        "NULL age is stale",
        hint="Rule 2 (1b), Hint 1",
    )


def test_rule_3_outlier_edges(spark: SparkSession, solution: Any) -> None:
    waits = [(f"wait {wait}", SEEN, SOURCE, wait, True) for wait in (-1, 0, 600, 601)]
    rows = values(spark, DDL, [*waits, ("no wait", SEEN, SOURCE, None, True)])
    assert_rows(
        _flags(solution, rows),
        [
            ("no wait", False),
            ("wait -1", True),
            ("wait 0", False),
            ("wait 600", False),
            ("wait 601", True),
        ],
        columns=["label", "is_outlier"],
        rule="Rule 3: a wait below 0 or above max_wait_minutes; a NULL wait is not an outlier",
        hint="Rule 3 (1b), Hint 1",
    )


def test_rule_4_unknown(spark: SparkSession, solution: Any) -> None:
    rows = values(
        spark,
        DDL,
        [
            ("all known", SEEN, SOURCE, 5, True),
            ("no wait", SEEN, SOURCE, None, True),
            ("no open state", SEEN, SOURCE, 5, None),
            ("no source", SEEN, None, 5, True),
        ],
    )
    assert_rows(
        _flags(solution, rows),
        [("all known", False), ("no open state", True), ("no source", True), ("no wait", True)],
        columns=["label", "is_unknown"],
        rule="Rule 4: unknown when the wait, the open state or the source time is NULL",
        hint="Rule 4 (1b), Hint 1",
    )


def test_rule_5_no_flag_is_ever_null(spark: SparkSession, solution: Any) -> None:
    rows = values(
        spark, DDL, [("all null", SEEN, None, None, None), ("all set", SEEN, SOURCE, 5, True)]
    )
    flags = _flags(solution, rows)
    nulls = flags.where(
        F.col("is_stale").isNull() | F.col("is_outlier").isNull() | F.col("is_unknown").isNull()
    )
    assert nulls.count() == 0, (
        "Rule 5: is_stale, is_outlier and is_unknown are never NULL: coalesce where dbt does"
    )


def test_types(spark: SparkSession, solution: Any) -> None:
    rows = values(spark, DDL, [("one", SEEN, SOURCE, 5, True)])
    assert_dtypes(
        _flags(solution, rows).select(*FLAGS),
        [
            ("source_age_minutes", "double"),
            ("is_stale", "boolean"),
            ("is_outlier", "boolean"),
            ("is_unknown", "boolean"),
        ],
        rule="Types: source_age_minutes is a DOUBLE, and the three flags BOOLEAN",
    )


def test_rule_6_the_input_columns_pass_through(spark: SparkSession, solution: Any) -> None:
    rows = values(spark, DDL, [("one", SEEN, SOURCE, 5, True), ("two", SEEN, None, None, None)])
    flags = _flags(solution, rows)
    assert flags.columns == rows.columns + FLAGS, (
        "Rule 6: the input's columns in place, then the four new ones, in order"
    )
    assert_same_rows(flags, rows, rows.columns, rule="Rule 6: the input columns are unchanged")


def test_house_rules_1b(spark: SparkSession, solution: Any) -> None:
    rows = values(spark, DDL, [("one", SEEN, SOURCE, 5, True)])
    assert_lazy(
        lambda: _flags(solution, tripwire(rows)), rule="House rules: with_quality_flags only plans"
    )
    assert_no_python_udf(_flags(solution, rows), rule="House rules: no Python UDF")


@pytest.mark.exam
def test_exam_matches_stg_wait_times(
    spark: SparkSession, solution: Any, edge_warehouse: Path, tmp_path: Path
) -> None:
    dbt = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    mine = _flags(solution, dbt.select(*BASE))
    keys = ["cycle_id", "park_id", "ride_id"]
    assert_same_rows(
        mine,
        dbt,
        keys + FLAGS,
        rule="Exam: your four columns equal stg_wait_times' on every edge-case row",
    )
