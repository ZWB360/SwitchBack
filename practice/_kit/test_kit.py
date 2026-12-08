"""Tests of the grading kit itself. The pure ones need no JVM."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from practice._kit.check import as_text, parse_plan, sort_key, tripwire
from practice._kit.data import columns_of, literal, raw_rows, values
from practice._kit.lint import violations
from practice._kit.notebook import write_notebook

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ridequeues.config import Settings

SIMPLE = """== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Project [cycle_id#0, park_id#1L, ride_id#2L]
   +- Filter (_row#20 = 1)
      +- Window [row_number() windowspecdefinition(cycle_id#0) AS _row#20], [cycle_id#0]
         +- Window [count(1) windowspecdefinition(cycle_id#0) AS n#19L], [cycle_id#0]
            +- Sort [cycle_id#0 ASC NULLS FIRST, park_id#1L ASC NULLS FIRST], false, 0
               +- Exchange hashpartitioning(cycle_id#0, park_id#1L, ride_id#2L, 4), ENSURE_REQUIREMENTS, [plan_id=10]
                  +- BroadcastHashJoin [park_id#1L], [park_id#9L], LeftOuter, BuildRight, false
                     :- LocalTableScan [cycle_id#0, park_id#1L, ride_id#2L]
                     +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, bigint, true]),false), [plan_id=7]
                        +- *(1) BatchEvalPython [f(park_id#9L)#30], [pythonUDF0#31]
"""
FORMATTED = """(1) Scan parquet
Output [5]: [park_id#1L, ride_id#2L, observed_at#6, wait_minutes#8L, is_open#9]
Batched: true
Location: InMemoryFileIndex [file:/D:/x]
PushedFilters: [IsNotNull(is_open), EqualTo(is_open,true), GreaterThanOrEqual(wait_minutes,60)]
ReadSchema: struct<park_id:bigint,ride_id:bigint,observed_at:timestamp,wait_minutes:bigint,is_open:boolean>
"""


def test_plan_facts_count_shuffles_windows_joins_and_python() -> None:
    facts = parse_plan(SIMPLE, FORMATTED)
    assert facts.shuffles == 1
    assert facts.shuffle_keys == [["cycle_id", "park_id", "ride_id"]]
    assert facts.windows == 2
    assert facts.broadcast_joins == 1 and facts.sort_merge_joins == 0
    assert facts.python_udfs == 1
    assert "GreaterThanOrEqual(wait_minutes,60)" in facts.pushed_filters
    assert facts.read_schema == ["park_id", "ride_id", "observed_at", "wait_minutes", "is_open"]


def test_columns_of_keeps_types_with_commas() -> None:
    assert columns_of("a bigint, b decimal(10,2), c string") == [
        ("a", "bigint"),
        ("b", "decimal(10,2)"),
        ("c", "string"),
    ]
    with pytest.raises(ValueError, match="name type"):
        columns_of("a")


def test_literals_write_sql_and_refuse_python_datetimes() -> None:
    assert [literal(v) for v in (None, True, 3, 1.5, "it's")] == [
        "NULL",
        "true",
        "3",
        "1.5",
        "'it\\'s'",
    ]
    with pytest.raises(TypeError, match="UTC text"):
        literal(datetime(2026, 9, 1, tzinfo=UTC))


def test_sort_key_puts_nulls_last_in_every_column() -> None:
    rows = [(None, 1), (2, None), (1, 2), (1, None)]
    assert sorted(rows, key=sort_key) == [(1, 2), (1, None), (2, None), (None, 1)]


def test_lint_finds_udfs_rdds_conf_and_module_3(tmp_path: Path) -> None:
    code = tmp_path / "owner.py"
    code.write_text(
        "from pyspark.sql.functions import udf\n"
        "from ridequeues.lakehouse import silver\n"
        "from ridequeues.lakehouse.sources import SOURCES\n"
        "from practice.ex2_windows import answer_key\n"
        "def f(df, spark):\n"
        "    spark.conf.set('a', 'b')\n"
        "    return df.rdd, df.cache(), spark.sparkContext\n",
        encoding="utf-8",
    )
    found = "\n".join(violations(code, exercise=2))
    for word in (
        "udf",
        "silver",
        "sources",
        "answer key",
        "conf.set",
        "rdd",
        "cache",
        "sparkContext",
    ):
        assert word in found, word
    assert "sources" not in "\n".join(violations(code, exercise=4))


def test_notebooks_are_written_with_ids_and_no_outputs(tmp_path: Path) -> None:
    path = tmp_path / "n.ipynb"
    write_notebook(path, [("markdown", "# Title\nText"), ("code", "x = 1\nx")])
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["nbformat"] == 4 and data["nbformat_minor"] == 5
    code = data["cells"][1]
    assert code["id"] and code["outputs"] == [] and code["execution_count"] is None
    assert code["source"] == ["x = 1\n", "x"]


def test_grade_creates_missing_basetemp_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from practice._kit import grade as grade_mod

    grader = tmp_path / "practice" / "ex1_dataframes" / "test_1a_read_raw.py"
    grader.parent.mkdir(parents=True)
    grader.write_text("", encoding="utf-8")

    fake_conf = SimpleNamespace(get=lambda key, default=None: "same")
    fake_spark = SimpleNamespace(conf=fake_conf, newSession=lambda: SimpleNamespace(conf=fake_conf))
    monkeypatch.setattr("pyspark.sql.SparkSession.getActiveSession", lambda: fake_spark)
    monkeypatch.setattr(grade_mod, "repo_root", lambda: tmp_path)
    monkeypatch.setattr(grade_mod.guards, "tested_build_running", lambda _settings: False)

    seen_parent: list[bool] = []

    def fake_main(args: list[str]) -> int:
        basetemp_arg = next(a for a in args if a.startswith("--basetemp="))
        basetemp = Path(basetemp_arg.split("=", 1)[1])
        seen_parent.append(basetemp.parent.is_dir())
        return 0

    monkeypatch.setattr(pytest, "main", fake_main)
    assert grade_mod.grade("1a") == 0
    assert seen_parent == [True]


@pytest.mark.kit
def test_values_reads_times_as_utc_text(spark: SparkSession) -> None:
    frame = values(spark, "seen timestamp, n bigint", [("2026-09-01 10:00:00.12", 1), (None, None)])
    assert frame.dtypes == [("seen", "timestamp"), ("n", "bigint")]
    shown = as_text(frame, time_format="yyyy-MM-dd HH:mm:ss.SSS")
    assert shown == [("2026-09-01 10:00:00.120", 1), (None, None)]
    assert values(spark, "n bigint", []).dtypes == [("n", "bigint")]


@pytest.mark.kit
def test_the_tripwire_fires_on_an_action_only(spark: SparkSession) -> None:
    trapped = tripwire(values(spark, "n bigint", [(1,)]))
    trapped.select("n")  # building a plan runs nothing
    with pytest.raises(Exception, match="TRIPWIRE"):
        trapped.count()


@pytest.mark.kit
def test_raw_rows_reads_the_edge_case_files_with_their_positions(
    spark: SparkSession, edge: Settings
) -> None:
    frame = raw_rows(spark, edge.raw_dir, "wait_times")
    assert frame.columns[-2:] == ["_source_file", "_source_row"]
    assert frame.where("_source_row IS NULL").count() == 0
    assert frame.where("_source_file LIKE 'wait_times/park_id=%/dt=%/%.parquet'").count() == (
        frame.count()
    )
