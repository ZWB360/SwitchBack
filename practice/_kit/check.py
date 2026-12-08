"""Checks the graders share: rows as text, row-for-row comparisons, laziness, plans.

Rows are compared as text that Spark formats in the UTC session, never as Python
datetimes: ``collect()`` returns naive times in this PC's own zone (Pacific) and in
UTC on CI, so a comparison of Python datetimes would pass in one and fail in the other.
"""

from __future__ import annotations

import contextlib
import io
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

STRICT = False  # set from --strict-stubs by practice/conftest.py
TIME = "yyyy-MM-dd HH:mm:ss"
SAMPLE_ROWS = 20
TRIPWIRE = "TRIPWIRE: a Spark job ran while the function built its DataFrame"
_NODE = re.compile(r"^[\s:|+\-]*(?:\*\(\d+\)\s+)?([A-Za-z]+)")
_HASH = re.compile(r"hashpartitioning\((.*), \d+\)")
_ID = re.compile(r"#\d+L?$")
_PYTHON = ("BatchEvalPython", "ArrowEvalPython")


def need(value: Any, name: str) -> Any:
    """``value``, or "not started" when the owner has not set it yet (None, "" or {})."""
    if value is None or value == "" or value == {}:
        message = f"not started: {name}"
        if STRICT:
            pytest.fail(message, pytrace=False)
        pytest.skip(message)
    return value


def sort_key(row: Sequence[Any]) -> tuple[Any, ...]:
    """Rows in order with NULLs last, column by column."""
    return tuple((value is None, 0 if value is None else value) for value in row)


def as_text(
    frame: DataFrame, columns: Sequence[str] | None = None, *, time_format: str = TIME
) -> list[tuple[Any, ...]]:
    """The rows, sorted, with times and dates as text formatted by Spark (in UTC)."""
    from pyspark.sql import functions as F

    names = list(columns) if columns is not None else frame.columns
    kinds = dict(frame.dtypes)
    shown = []
    for name in names:
        if kinds[name] in ("timestamp", "timestamp_ntz"):
            shown.append(F.date_format(name, time_format).alias(name))
        elif kinds[name] == "date":
            shown.append(F.date_format(name, "yyyy-MM-dd").alias(name))
        else:
            shown.append(F.col(name))
    return sorted((tuple(row) for row in frame.select(*shown).collect()), key=sort_key)


def assert_rows(
    frame: DataFrame,
    expected: Sequence[Sequence[Any]],
    *,
    columns: Sequence[str],
    rule: str,
    hint: str = "",
    time_format: str = TIME,
) -> None:
    """``frame``'s ``columns`` hold exactly ``expected``, in any order; times as text."""
    actual = as_text(frame, columns, time_format=time_format)
    wanted = sorted((tuple(row) for row in expected), key=sort_key)
    stuck = f"\nStuck? BRIEF.md, {hint}" if hint else ""
    assert actual == wanted, f"{rule}\nColumns {', '.join(columns)}: yours, then expected{stuck}"


def assert_dtypes(frame: DataFrame, expected: Sequence[tuple[str, str]], *, rule: str) -> None:
    """``frame``'s columns and Spark types are exactly ``expected``, in order."""
    actual = list(frame.dtypes)
    wanted = [tuple(pair) for pair in expected]
    notes = [
        _type_lesson(name, mine, theirs)
        for (name, mine), (_, theirs) in zip(actual, wanted, strict=False)
        if mine != theirs
    ]
    assert actual == wanted, "\n".join([rule, *notes])


def _type_lesson(name: str, mine: str, wanted: str) -> str:
    if mine.startswith("decimal") and wanted == "double":
        return (
            f"{name} is a DECIMAL: SQL text such as 60.0 is a DECIMAL; divide by the Python "
            "float 60.0 in the DataFrame API for a DOUBLE"
        )
    if mine == "int" and wanted == "bigint":
        return f"{name} is an INT: Spark's row_number() is an INT and DuckDB's a BIGINT; cast it"
    return f"{name} is {mine}, not {wanted}"


def assert_same_rows(
    actual: DataFrame, expected: DataFrame, columns: Sequence[str], *, rule: str
) -> None:
    """Both frames hold the same multiset of rows over ``columns`` (exceptAll both ways)."""
    names = list(columns)
    mine, theirs = actual.select(*names), expected.select(*names)
    differ = [
        f"{name} is {a} in yours, {b} in the expected rows"
        for (name, a), (_, b) in zip(mine.dtypes, theirs.dtypes, strict=True)
        if a != b
    ]
    assert not differ, f"{rule}\n" + "; ".join(differ)
    only_mine, only_theirs = mine.exceptAll(theirs), theirs.exceptAll(mine)
    extra, missing = only_mine.count(), only_theirs.count()
    if extra or missing:
        raise AssertionError(
            f"{rule}\n{extra} rows only in yours, {missing} only in the expected rows "
            f"(columns {', '.join(names)}; at most {SAMPLE_ROWS} of each):\n"
            f"  yours:    {as_text(only_mine.limit(SAMPLE_ROWS))}\n"
            f"  expected: {as_text(only_theirs.limit(SAMPLE_ROWS))}"
        )


def tripwire(frame: DataFrame) -> DataFrame:
    """``frame`` with a trap: any Spark job that reads its rows fails with ``TRIPWIRE``."""
    from pyspark.sql import functions as F

    return frame.where(F.raise_error(F.lit(TRIPWIRE)).isNull())


def assert_lazy(build: Callable[[], object], *, rule: str) -> None:
    """``build()``, on tripwired inputs, must only plan: building a DataFrame runs no job."""
    try:
        build()
    except Exception as error:
        if TRIPWIRE in str(error):
            pytest.fail(
                f"{rule}\nYour function ran a Spark job while it built its DataFrame (an "
                "action such as collect, count, first, show, isEmpty, toPandas or "
                "checkpoint, or an explain()). Return the DataFrame; Spark runs it when the "
                "caller asks.",
                pytrace=False,
            )
        raise


@dataclass(frozen=True)
class PlanFacts:
    """What a DataFrame's physical plan does, read from ``explain()`` before it runs."""

    shuffles: int  # Exchange nodes (hash, range or single partition); not broadcasts
    shuffle_keys: list[list[str]] = field(default_factory=list)  # each hash Exchange's columns
    windows: int = 0
    broadcast_joins: int = 0
    sort_merge_joins: int = 0
    python_udfs: int = 0
    pushed_filters: str = ""
    read_schema: list[str] = field(default_factory=list)


def plan_text(frame: DataFrame, mode: str = "simple") -> str:
    """``explain()``'s text, captured (never through ``_jdf``, which Spark Connect lacks)."""
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        frame.explain(mode=mode)
    return buffer.getvalue()


def plan_facts(frame: DataFrame) -> PlanFacts:
    """The plan's facts: nodes from the simple plan, scan details from the formatted one.

    The simple plan cuts PushedFilters and ReadSchema at 100 characters
    (``spark.sql.maxMetadataStringLength``); the formatted plan prints them whole.
    """
    return parse_plan(plan_text(frame), plan_text(frame, "formatted"))


def parse_plan(simple: str, formatted: str) -> PlanFacts:
    shuffles = windows = broadcasts = merges = udfs = 0
    keys: list[list[str]] = []
    for line in simple.splitlines():
        match = _NODE.match(line)
        node = match.group(1) if match else ""
        if node == "Exchange":
            shuffles += 1
            hashed = _HASH.search(line)
            if hashed:
                keys.append([_ID.sub("", key.strip()) for key in hashed.group(1).split(",")])
        elif node == "Window":
            windows += 1
        elif node in ("BroadcastHashJoin", "BroadcastNestedLoopJoin"):
            broadcasts += 1
        elif node == "SortMergeJoin":
            merges += 1
        elif node in _PYTHON or node.endswith(("InPandas", "InArrow")):
            udfs += 1
    details = dict(
        line.split(": ", 1)
        for line in formatted.splitlines()
        if line.startswith(("PushedFilters: ", "ReadSchema: "))
    )
    schema = details.get("ReadSchema", "").removeprefix("struct<").removesuffix(">")
    fields = [part.split(":", 1)[0] for part in schema.split(",") if part]
    return PlanFacts(
        shuffles, keys, windows, broadcasts, merges, udfs, details.get("PushedFilters", ""), fields
    )


def assert_no_python_udf(frame: DataFrame, *, rule: str) -> None:
    """The plan runs no Python function on rows (no BatchEvalPython or ArrowEvalPython)."""
    assert plan_facts(frame).python_udfs == 0, (
        f"{rule}\nThe plan sends every row to a Python worker and back: use Spark's own "
        "functions (pyspark.sql.functions)"
    )
