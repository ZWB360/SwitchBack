"""Step 5b's grader: keep poll_log current; an incremental refresh equals a full rebuild."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from delta.tables import DeltaTable

from practice._kit.check import assert_rows, assert_same_rows
from practice._kit.delta import commit_info, latest_version, log_versions
from practice.ex5_merge._tables import POLL_LOG_COLUMNS, full_rebuild, land, log_row, read

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from practice.ex5_merge.conftest import Lake

pytestmark = pytest.mark.stream


def test_rule_1_time_travel_sees_only_later_commits(
    spark: SparkSession, solution: Any, lake: Lake
) -> None:
    a = latest_version(lake.bronze)
    b = land(
        spark,
        lake.bronze,
        [
            log_row("p1", 1, "2026-09-01 10:30:00", file="b.parquet"),  # a late row for poll p1
            log_row("p4", 1, "2026-09-03 10:00:00", file="b.parquet", row=1),
        ],
    )
    c = land(spark, lake.bronze, [log_row("p5", 2, "2026-09-03 11:00:00", file="c.parquet")])
    for since, expected in ((a, [("p1", 1), ("p4", 1), ("p5", 2)]), (b, [("p5", 2)]), (c, [])):
        assert_rows(
            solution.changed_polls(spark, lake.bronze, since),
            expected,
            columns=["cycle_id", "park_id"],
            rule=f"Rule 1: after version {since}, the polls of the later commits only, each once",
            hint="Rule 1 (5b), Hint 1",
        )


def test_rule_5_incremental_equals_full(spark: SparkSession, solution: Any, lake: Lake) -> None:
    since = latest_version(lake.bronze)
    steps = (
        (
            "new polls",
            [
                log_row("p4", 1, "2026-09-03 10:00:00", file="s1.parquet"),
                log_row("p5", 2, "2026-09-03 10:05:00", file="s1.parquet", row=1),
            ],
        ),
        (
            "a late log row changes p1's latest row",
            [log_row("p1", 1, "2026-09-01 10:30:00", status=503, file="s2.parquet")],
        ),
        (
            "a poll with no cycle id, and a row with no time",
            [
                log_row(None, 3, "2026-09-02 12:00:00", file="s3.parquet"),
                log_row("p6", 1, None, file="s3.parquet", row=1, day="2026-09-03"),
            ],
        ),
        ("the same rows land twice", [log_row("p4", 1, "2026-09-03 10:00:00", file="s1.parquet")]),
    )
    for label, rows in steps:
        land(spark, lake.bronze, rows)
        since = solution.refresh_poll_log(spark, lake.bronze, lake.poll_log, since)
        assert since == latest_version(lake.bronze), f"{label}: return the bronze version you read"
        assert_same_rows(
            read(spark, lake.poll_log),
            full_rebuild(spark, lake.bronze),
            POLL_LOG_COLUMNS,
            rule=f"Rule 5 ({label}): poll_log must equal a full rebuild",
        )
    before = latest_version(lake.poll_log)
    bronze = DeltaTable.forPath(spark, lake.bronze.resolve().as_posix())
    bronze.optimize().where("_source_day = DATE'2026-09-03'").executeCompaction()
    assert commit_info(lake.bronze, latest_version(lake.bronze))["operation"] == "OPTIMIZE", (
        "Set-up: the OPTIMIZE of bronze's 2026-09-03 made a commit"
    )
    since = solution.refresh_poll_log(spark, lake.bronze, lake.poll_log, since)
    assert since == latest_version(lake.bronze), "Rule 4: return the bronze version you read"
    assert latest_version(lake.poll_log) == before, (
        "Rule 4: an OPTIMIZE of a bronze day adds no row, so poll_log gets no commit"
    )


def test_rule_4_a_no_op_makes_no_commit(spark: SparkSession, solution: Any, lake: Lake) -> None:
    since, before = latest_version(lake.bronze), latest_version(lake.poll_log)
    assert solution.refresh_poll_log(spark, lake.bronze, lake.poll_log, since) == since
    assert latest_version(lake.poll_log) == before, "Rule 4: nothing new, no commit"


def test_rule_3_one_merge_per_refresh(spark: SparkSession, solution: Any, lake: Lake) -> None:
    since = latest_version(lake.bronze)
    land(spark, lake.bronze, [log_row("p4", 1, "2026-09-03 10:00:00", file="h1.parquet")])
    since = solution.refresh_poll_log(spark, lake.bronze, lake.poll_log, since)
    land(
        spark, lake.bronze, [log_row("p1", 1, "2026-09-01 10:30:00", status=503, file="h2.parquet")]
    )
    solution.refresh_poll_log(spark, lake.bronze, lake.poll_log, since)
    operations = [
        commit_info(lake.poll_log, v)["operation"] for v in log_versions(lake.poll_log)[1:]
    ]
    assert operations == ["MERGE", "MERGE"], (
        f"Rule 3: after its first write, poll_log changes by one MERGE per refresh: {operations}"
    )


@pytest.mark.stretch
def test_stretch_a_delta_stream_finds_the_same_polls(
    spark: SparkSession, solution: Any, lake: Lake, tmp_path: Path
) -> None:
    since = latest_version(lake.bronze)
    land(
        spark,
        lake.bronze,
        [
            log_row("p4", 1, "2026-09-03 10:00:00", file="x.parquet"),
            log_row("p1", 1, "2026-09-01 10:30:00", file="x.parquet", row=1),
        ],
    )
    assert_rows(
        solution.changed_polls_streaming(spark, lake.bronze, since, tmp_path / "ck"),
        [("p1", 1), ("p4", 1)],
        columns=["cycle_id", "park_id"],
        rule="Stretch: a Delta stream with startingVersion = since + 1 (the start is inclusive)",
    )
