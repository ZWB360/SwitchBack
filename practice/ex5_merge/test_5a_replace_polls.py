"""Step 5a's grader: delete then insert, in one MERGE (stg_collection_log's delete+insert)."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from practice._kit.check import assert_rows
from practice._kit.data import values
from practice._kit.delta import (
    MergeOutcome,
    commit_actions,
    commit_info,
    hidden,
    latest_version,
    merge_outcome,
)
from practice.ex5_merge._tables import KEYS, POLL_LOG, files_by_day, poll, read

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

pytestmark = pytest.mark.stream
THREE_DAYS = {date(2026, 9, 1), date(2026, 9, 2), date(2026, 9, 3)}
SHOWN = ["cycle_id", "park_id", "observed_at", "http_status", "ride_count"]


def _replace(
    spark: SparkSession,
    solution: Any,
    table: Path,
    deletes: list[tuple[Any, ...]],
    inserts: list[tuple[Any, ...]],
    days: set[date | None],
) -> MergeOutcome:
    outcome: MergeOutcome = solution.replace_polls(
        spark, table, values(spark, KEYS, deletes), values(spark, POLL_LOG, inserts), days
    )
    return outcome


def test_rule_1_each_keys_rows_are_replaced(
    spark: SparkSession, solution: Any, poll_log: Path
) -> None:
    inserts = [
        poll("a", 1, "2026-09-01 10:00:00", count=3),
        poll("b", 1, "2026-09-02 10:00:00"),
        poll("b", 1, "2026-09-02 10:01:00", status=503),
        poll("e", 1, "2026-09-02 09:00:00"),
    ]
    _replace(
        spark, solution, poll_log, [("a", 1), ("b", 1), ("c", 1), ("e", 1)], inserts, THREE_DAYS
    )
    assert_rows(
        read(spark, poll_log),
        [
            ("a", 1, "2026-09-01 10:00:00", 200, 3),
            ("b", 1, "2026-09-02 10:00:00", 200, 2),
            ("b", 1, "2026-09-02 10:01:00", 503, 2),
            ("d", 2, "2026-09-03 11:00:00", 200, 2),
            ("e", 1, "2026-09-02 09:00:00", 200, 2),
            ("t", 4, None, 200, 2),
            (None, 3, "2026-09-02 12:00:00", 200, 2),
        ],
        columns=SHOWN,
        rule="Rule 1: each key's rows are replaced by its inserts: a changed row (a), one row "
        "to two (b), one to none (c), a new poll (e); the others untouched",
        hint="Rule 1, Hint 1",
    )


def test_rule_2_a_null_key_matches_a_null(
    spark: SparkSession, solution: Any, poll_log: Path
) -> None:
    inserts = [poll(None, 3, "2026-09-02 12:00:00", status=503)]
    _replace(spark, solution, poll_log, [(None, 3)], inserts, {date(2026, 9, 2)})
    assert_rows(
        read(spark, poll_log).where("park_id = 3"),
        [(None, 3, 503)],
        columns=["cycle_id", "park_id", "http_status"],
        rule="Rule 2: a NULL in a key matches a NULL (<=>), so the old row goes",
        hint="Rule 2, Hint 1",
    )


def test_rule_4_the_null_day_is_a_day(spark: SparkSession, solution: Any, poll_log: Path) -> None:
    _replace(spark, solution, poll_log, [("t", 4)], [poll("t", 4, None, status=503)], {None})
    assert_rows(
        read(spark, poll_log).where("park_id = 4"),
        [("t", 4, 503)],
        columns=["cycle_id", "park_id", "http_status"],
        rule="Rule 4: the NULL day is a day: IS NULL, because IN (NULL) matches nothing",
        hint="Rule 4, Hint 1",
    )


def test_rule_3_other_days_are_neither_read_nor_rewritten(
    spark: SparkSession, solution: Any, poll_log: Path
) -> None:
    before = files_by_day(spark, poll_log)
    untouched = next((poll_log / "observed_date_utc=2026-09-03").glob("*.parquet"))
    try:
        with hidden(untouched):  # a file of a day the merge does not name: it must not open it
            _replace(
                spark,
                solution,
                poll_log,
                [("a", 1)],
                [poll("a", 1, "2026-09-01 10:00:00", count=3)],
                {date(2026, 9, 1)},
            )
    except Exception as error:
        first = (str(error).strip().splitlines() or [type(error).__name__])[0]
        pytest.fail(
            f"Rule 3: the merge read a file of a day it does not name ({first}): name the days "
            "in the merge condition, as literals",
            pytrace=False,
        )
    after = files_by_day(spark, poll_log)
    for day in ("2026-09-02", "2026-09-03", "__HIVE_DEFAULT_PARTITION__"):
        assert after[day] == before[day], f"Rule 3: the files of {day} were rewritten"
    actions = commit_actions(poll_log, latest_version(poll_log))
    removed = [action["remove"]["path"] for action in actions if "remove" in action]
    assert removed and all(path.startswith("observed_date_utc=2026-09-01/") for path in removed), (
        f"Rule 3: the merge removed {removed}"
    )


def test_rule_5_the_metrics_are_the_commits(
    spark: SparkSession, solution: Any, poll_log: Path
) -> None:
    before = latest_version(poll_log)
    inserts = [poll("b", 1, "2026-09-02 10:00:00"), poll("b", 1, "2026-09-02 10:01:00")]
    outcome = _replace(spark, solution, poll_log, [("b", 1)], inserts, {date(2026, 9, 2)})
    version = latest_version(poll_log)
    assert version == before + 1, "Rule 1: one commit"
    assert commit_info(poll_log, version)["operation"] == "MERGE", "Rule 1: one MERGE commit"
    assert outcome == merge_outcome(poll_log, version), (
        "Rule 5: return that commit's own metrics, from its operationMetrics"
    )


def test_rule_5_nothing_to_do_makes_no_commit(
    spark: SparkSession, solution: Any, poll_log: Path
) -> None:
    before = latest_version(poll_log)
    outcome = _replace(spark, solution, poll_log, [], [], {date(2026, 9, 2)})
    assert latest_version(poll_log) == before, "Rule 5: with nothing to do, no commit"
    assert outcome == MergeOutcome(None, 0, 0, 0, 0, 0), "Rule 5: and version None"
