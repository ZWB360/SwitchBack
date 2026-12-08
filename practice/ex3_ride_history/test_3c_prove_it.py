"""Step 3c's grader: prove it. Your own chain, from raw files to ride versions, equals
dbt's dim_ride row for row, through module 3's own gate (equivalence.assert_equivalent).
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from practice._kit.check import assert_dtypes, assert_rows
from practice._kit.data import values
from practice._kit.delta import commit_info, log_versions
from ridequeues.lakehouse.equivalence import TABLES, assert_equivalent

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ridequeues.config import Settings


def test_rule_1_write_delta_replaces_the_table_in_one_commit(
    spark: SparkSession, solution: Any, tmp_path: Path
) -> None:
    table = tmp_path / "table"
    solution.write_delta(values(spark, "n bigint", [(1,), (2,)]), table)
    solution.write_delta(values(spark, "n bigint", [(3,)]), table)
    assert log_versions(table) == [0, 1], "Rule 1: each write_delta is one Delta commit"
    info = commit_info(table, 1)
    assert info["operation"] == "WRITE", "Rule 1: a write, not a merge or a delete"
    assert info["operationParameters"]["mode"] == "Overwrite", "Rule 1: it replaces the table"
    path = table.resolve().as_posix()
    assert_rows(
        spark.read.format("delta").load(path),
        [(3,)],
        columns=["n"],
        rule="Rule 1: the latest version holds only the new rows",
    )
    assert_rows(
        spark.read.format("delta").option("versionAsOf", 0).load(path),
        [(1,), (2,)],
        columns=["n"],
        rule="Rule 1: version 0 stays readable (time travel)",
    )


def test_rule_2_the_chain_returns_silvers_columns(
    spark: SparkSession, solution: Any, edge: Settings
) -> None:
    assert_dtypes(
        solution.ride_history(spark, edge.raw_dir),
        TABLES["ride_versions"].silver_dtypes(),
        rule="Rule 2: exactly silver's ride_versions columns and types",
    )


@pytest.mark.exam
def test_exam_your_chain_equals_dim_ride(
    spark: SparkSession, solution: Any, edge: Settings, edge_warehouse: Path, tmp_path: Path
) -> None:
    root = tmp_path / "mine"
    solution.write_delta(solution.ride_history(spark, edge.raw_dir), root / "ride_versions")
    difference = assert_equivalent(root, edge_warehouse, "ride_versions")
    assert difference.tied_groups == 0, (
        "Exam: no tied group either: dbt's open orders lie in incomplete polls"
    )
