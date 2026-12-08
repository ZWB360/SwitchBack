"""Step 3b's grader: ride versions, dim_ride's SCD2 history (valid_to, lead, retired rows).

The scenarios and expected rows are those of tests/test_lakehouse_rules.py:264-422,
which pin module 3's own ride history.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from practice._kit.check import (
    assert_dtypes,
    assert_lazy,
    assert_no_python_udf,
    assert_rows,
    assert_same_rows,
    tripwire,
)
from practice._kit.dbt import dbt_frame
from practice.ex3_ride_history._polls import Listing, history_polls
from ridequeues.lakehouse.equivalence import TABLES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

SHOWN = [
    "ride_id",
    "ride_name",
    "land_id",
    "land_name",
    "valid_from",
    "valid_to",
    "is_retired",
    "is_current",
]
# dim_ride's ride_key, as dim_ride.sql line 27 writes it, over one row.
DBT_RIDE_KEY = (
    "SELECT md5(cast(park_id as varchar)||':'||cast(ride_id as varchar)||':'||"
    "cast(valid_from as varchar)||':'||cast(is_retired as varchar)) "
    "FROM (SELECT 1::BIGINT AS park_id, 30::BIGINT AS ride_id, "
    "?::TIMESTAMPTZ AS valid_from, ?::BOOLEAN AS is_retired)"
)


def _versions(
    spark: SparkSession, solution: Any, listings: list[Listing], **polls: Any
) -> DataFrame:
    waits, complete = history_polls(spark, listings, **polls)
    frame: DataFrame = solution.ride_versions(waits, complete)
    return frame


def test_a_null_name_starts_no_version(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 10, "A", None, None),
        (2, 10, None, None, None),
        (3, 10, "A", None, None),
    ]
    assert_rows(
        _versions(spark, solution, listings, polls=3),
        [
            (10, "A", None, None, "10:00:00", None, False, True),
            (10, None, None, None, "10:05:00", "10:10:00", False, False),
            (10, None, None, None, "10:10:00", None, True, True),
        ],
        columns=SHOWN,
        rule="Rules 1, 3 and 4: the NULL group ends at the next poll's log time, then retires "
        "(current, with no next start); the A group stays current",
        hint="Rule 3, Hint 1",
        time_format="HH:mm:ss",
    )


def test_versions_group_by_the_raw_values(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 11, "B", None, None),
        (2, 11, "B", -1, ""),
        (3, 11, "B", None, None),
        (1, 12, "C", 1, "North"),
        (2, 12, "C", 1, "North"),
        (3, 12, "C", 2, "North"),
    ]
    assert_rows(
        _versions(spark, solution, listings, polls=3),
        [
            (11, "B", None, None, "10:00:00", None, False, True),
            (11, "B", -1, "", "10:05:00", "10:10:00", False, False),
            (11, "B", -1, "", "10:10:00", None, True, True),
            (12, "C", 1, "North", "10:00:00", "10:10:00", False, False),
            (12, "C", 2, "North", "10:10:00", None, False, True),
        ],
        columns=SHOWN,
        rule="Rule 3: a version that ends as the next starts has no retired row (ride 12)",
        hint="Rule 3, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_1_valid_to_is_the_next_polls_log_time(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        *((poll, 20, "Back", None, None) for poll in (1, 2, 4)),
        *((poll, 21, "Gone", None, None) for poll in (1, 2, 3)),
        *((poll, 22, "Old", None, None) for poll in (1, 2)),
        *((poll, 22, "New", None, None) for poll in (3, 4)),
        *((poll, 23, "Before", None, None) for poll in (1, 2, 3)),
        *((poll, 23, "After", None, None) for poll in (4, 5)),
    ]
    assert_rows(
        _versions(spark, solution, listings, polls=5, logged={3: "10:09:30", 5: None}),
        [
            (20, "Back", None, None, "10:00:00", "10:09:30", False, False),
            (20, "Back", None, None, "10:09:30", "10:15:00", True, False),
            (20, "Back", None, None, "10:15:00", None, False, True),
            (21, "Gone", None, None, "10:00:00", "10:15:00", False, False),
            (21, "Gone", None, None, "10:15:00", None, True, True),
            (22, "New", None, None, "10:10:00", None, False, True),
            (22, "Old", None, None, "10:00:00", "10:09:30", False, False),
            (22, "Old", None, None, "10:09:30", "10:10:00", True, False),
            (23, "After", None, None, "10:15:00", None, False, True),
            (23, "Before", None, None, "10:00:00", "10:15:00", False, False),
        ],
        columns=SHOWN,
        rule="Rule 1: valid_to is the log time of the park's next complete poll (poll 3 is "
        "logged at 10:09:30; poll 5's log has no time, so 20 stays current); Rule 3: a retired "
        "row only with a known end before the next start",
        hint="Rule 1, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_2_versions_starting_at_one_instant(spark: SparkSession, solution: Any) -> None:
    listings: list[Listing] = [
        (1, 40, "A", None, None),
        (2, 40, "B", None, None),
        (3, 40, "C", None, None),
        (4, 40, "C", None, None),
        (1, 41, "A", None, None),
        (2, 41, None, None, None),
        (3, 41, "B", None, None),
        (4, 41, "B", None, None),
    ]
    same_time = {3: "10:05:00"}
    assert_rows(
        _versions(spark, solution, listings, polls=4, received=same_time, logged=same_time),
        [
            (40, "A", None, None, "10:00:00", "10:05:00", False, False),
            (40, "B", None, None, "10:05:00", "10:05:00", False, False),
            (40, "C", None, None, "10:05:00", None, False, True),
            (41, "A", None, None, "10:00:00", "10:05:00", False, False),
            (41, "B", None, None, "10:05:00", None, False, True),
            (41, None, None, None, "10:05:00", "10:05:00", False, False),
            (41, None, None, None, "10:05:00", None, True, True),
        ],
        columns=SHOWN,
        rule="Rule 2: groups starting at one instant follow their version, then their raw "
        "values, NULLs last (silver's tie-break of lead)",
        hint="Rule 2, Hint 1",
        time_format="HH:mm:ss",
    )


def test_rule_5_ride_key_matches_duckdb(spark: SparkSession, solution: Any) -> None:
    frame = _versions(
        spark,
        solution,
        [(1, 30, "Short", None, None)],
        polls=2,
        received={1: "10:00:00.120000"},
        logged={2: "10:05:00.000001"},
    )
    keys = {
        row["is_retired"]: row["ride_key"]
        for row in frame.select("is_retired", "ride_key").collect()
    }
    starts = {False: "2026-09-01 10:00:00.12+00", True: "2026-09-01 10:05:00.000001+00"}
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        dbt = {
            retired: db.execute(DBT_RIDE_KEY, [start, retired]).fetchone()[0]  # type: ignore[index]
            for retired, start in starts.items()
        }
    assert dbt == {
        retired: hashlib.md5(f"1:30:{start}:{str(retired).lower()}".encode()).hexdigest()
        for retired, start in starts.items()
    }
    assert keys == dbt, (
        "Rule 5: ride_key is the md5 of park:ride:valid_from:is_retired, with valid_from as "
        "DuckDB writes it (Spark's string cast plus +00) and 'true' or 'false'"
    )


def test_types_3b(spark: SparkSession, solution: Any) -> None:
    assert_dtypes(
        _versions(spark, solution, [(1, 10, "A", None, None)], polls=1),
        TABLES["ride_versions"].silver_dtypes(),
        rule="Types: silver's ride_versions columns and types, in order",
    )


def test_house_rules_3b(spark: SparkSession, solution: Any) -> None:
    waits, complete = history_polls(spark, [(1, 10, "A", None, None)], polls=1)
    assert_lazy(
        lambda: solution.ride_versions(tripwire(waits), tripwire(complete)),
        rule="House rules: ride_versions only plans",
    )
    assert_no_python_udf(solution.ride_versions(waits, complete), rule="House rules: no Python UDF")


@pytest.mark.exam
def test_exam_matches_dim_ride(
    spark: SparkSession, solution: Any, edge_warehouse: Path, tmp_path: Path
) -> None:
    waits = dbt_frame(spark, edge_warehouse, "wait_polls", tmp_path)
    complete = dbt_frame(spark, edge_warehouse, "complete_polls", tmp_path)
    expected = dbt_frame(spark, edge_warehouse, "ride_versions", tmp_path)
    assert_same_rows(
        solution.ride_versions(waits, complete),
        expected,
        [name for name, _ in TABLES["ride_versions"].silver_dtypes()],
        rule="Exam: your versions equal dim_ride's history (its source_ride_name and "
        "source_land_name are your ride_name and land_name)",
    )
