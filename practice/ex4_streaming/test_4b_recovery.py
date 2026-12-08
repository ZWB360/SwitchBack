"""Step 4b's grader: crash, restart, never twice."""

from __future__ import annotations

import os
import shutil
import time
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from practice._kit.delta import checkpoint_batches, checkpoint_id, drop_last_commit, latest_version
from practice.ex4_streaming._lake import (
    DAYS,
    Lake,
    land,
    make_lake,
    raw_rows_per_file,
    table_rows_per_file,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.stream


def _safely(spark: SparkSession, solution: Any, lake: Lake) -> int:
    rows: int = solution.land_parks_safely(spark, lake.raw, lake.table, lake.checkpoint)
    return rows


def test_rule_1_an_interrupted_run_resumes(spark: SparkSession, solution: Any, lake: Lake) -> None:
    for minute in range(4):
        land(
            lake.settings, DAYS[-1] + timedelta(minutes=10 + minute), [20 + minute], f"more{minute}"
        )
    expected = raw_rows_per_file(lake.raw)
    query = solution.start_parks_stream(
        spark, lake.raw, lake.table, lake.checkpoint, max_files_per_trigger=1
    )
    try:
        deadline = time.monotonic() + 300
        while query.isActive and (query.lastProgress is None or query.lastProgress.batchId < 1):
            assert time.monotonic() < deadline, "the query never reached its second micro-batch"
            time.sleep(0.05)
    finally:
        query.stop()
    landed = sum(table_rows_per_file(spark, lake.table).values())
    assert 0 < landed < sum(expected.values()), (
        "start_parks_stream must honour max_files_per_trigger, so the run stops part of the way"
    )
    _safely(spark, solution, lake)
    assert table_rows_per_file(spark, lake.table) == expected, (
        "Rule 1: a run stopped part of the way, run again, lands every file exactly once"
    )


def test_rule_2_a_replayed_batch_is_skipped(spark: SparkSession, solution: Any, lake: Lake) -> None:
    _safely(spark, solution, lake)
    version, rows = latest_version(lake.table), table_rows_per_file(spark, lake.table)
    dropped = drop_last_commit(lake.checkpoint)  # the sink committed; the checkpoint did not
    _safely(spark, solution, lake)
    assert latest_version(lake.table) == version, (
        "Rule 2: the replayed batch makes no Delta commit: the sink finds its txn"
    )
    assert table_rows_per_file(spark, lake.table) == rows, "Rule 2: no row lands twice"
    assert dropped in checkpoint_batches(lake.checkpoint), "Rule 2: the batch is recorded again"


def test_rule_3_a_lost_checkpoint_is_refused(
    spark: SparkSession, solution: Any, lake: Lake
) -> None:
    _safely(spark, solution, lake)
    rows = table_rows_per_file(spark, lake.table)
    shutil.rmtree(lake.checkpoint)
    with pytest.raises(solution.CheckpointLost):
        _safely(spark, solution, lake)
    assert table_rows_per_file(spark, lake.table) == rows, "Rule 3: nothing lands"
    assert spark.streams.active == [], "Rule 3: and no query is left running"


@pytest.mark.skipif(os.name != "nt", reason="only Windows names one folder with two spellings")
def test_rule_4_another_spelling_lands_nothing_again(
    spark: SparkSession, solution: Any, tmp_path: Path
) -> None:
    lake = make_lake(tmp_path / "Data")
    _safely(spark, solution, lake)
    rows = table_rows_per_file(spark, lake.table)

    def lower(path: Path) -> Path:
        return Path(str(path).lower())

    again = solution.land_parks_safely(
        spark, lower(lake.raw), lower(lake.table), lower(lake.checkpoint)
    )
    assert again == 0, (
        "Rule 4: the same folder in another letter case lands nothing again: give Spark the "
        "path as spelled on disk"
    )
    assert table_rows_per_file(spark, lake.table) == rows


def test_rule_5_the_query_keeps_its_id(spark: SparkSession, solution: Any, lake: Lake) -> None:
    first = solution.start_parks_stream(spark, lake.raw, lake.table, lake.checkpoint)
    assert first.awaitTermination(300), "the first run did not finish in 5 minutes"
    land(lake.settings, DAYS[-1] + timedelta(hours=2), [30], "another")
    second = solution.start_parks_stream(spark, lake.raw, lake.table, lake.checkpoint)
    assert second.awaitTermination(300), "the second run did not finish in 5 minutes"
    assert first.id == second.id == checkpoint_id(lake.checkpoint), (
        "Rule 5: the checkpoint keeps the query's id across runs"
    )
    assert first.runId != second.runId, "Rule 5: each run has a runId of its own"
