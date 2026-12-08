"""Data for graders and notebooks: hand-made rows, the edge-case raw files, the demo.

Hand-made rows go through Spark SQL ``VALUES`` (``values``): times are written as UTC
text and read in the session's UTC zone, and no Python worker process starts
(``createDataFrame`` from Python rows starts one, about a second each on Windows).
"""

from __future__ import annotations

import hashlib
import importlib.util
import shutil
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

from practice._kit.session import practice_data, repo_root
from ridequeues.config import Settings

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

EDGE_FIXTURES = Path("tests") / "lakehouse_fixtures.py"
DEMO_END = datetime(2026, 9, 9, 14, tzinfo=UTC)
DEMO_DAYS = 3


def columns_of(ddl: str) -> list[tuple[str, str]]:
    """``"a bigint, b string"`` as ``[("a", "bigint"), ("b", "string")]``; types keep commas."""
    parts: list[str] = []
    depth, current = 0, []
    for char in ddl:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    columns = []
    for part in parts:
        name, _, kind = part.strip().partition(" ")
        if not name or not kind.strip():
            raise ValueError(f"Not a 'name type' column in {ddl!r}: {part!r}")
        columns.append((name, kind.strip()))
    return columns


def literal(value: Any) -> str:
    """A Python value as a Spark SQL literal. Times are text: ``"2026-09-01 10:00:00"``."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        raise TypeError(
            f"Write times as UTC text, such as '{value:%Y-%m-%d %H:%M:%S}': Spark reads a "
            "Python datetime in this PC's own zone"
        )
    if isinstance(value, date):
        return f"'{value.isoformat()}'"
    if isinstance(value, int | float):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    raise TypeError(f"No SQL literal for {value!r}")


def values(spark: SparkSession, ddl: str, rows: Sequence[Sequence[Any]]) -> DataFrame:
    """Hand-made rows, each column cast to its type in ``ddl`` (in the UTC session)."""
    from pyspark.sql import functions as F

    columns = columns_of(ddl)
    if not rows:
        return empty(spark, ddl)
    for row in rows:
        if len(row) != len(columns):
            raise ValueError(f"{row!r} has {len(row)} values; {ddl!r} names {len(columns)}")
    body = ", ".join("(" + ", ".join(literal(value) for value in row) + ")" for row in rows)
    names = ", ".join(name for name, _ in columns)
    frame = spark.sql(f"SELECT * FROM VALUES {body} AS t({names})")
    return frame.select(*(F.col(name).cast(kind).alias(name) for name, kind in columns))


def empty(spark: SparkSession, ddl: str) -> DataFrame:
    """No rows, with the columns and types of ``ddl``."""
    casts = ", ".join(f"CAST(NULL AS {kind}) AS {name}" for name, kind in columns_of(ddl))
    return spark.sql(f"SELECT {casts} WHERE false")


def typed(frame: DataFrame, table: str) -> DataFrame:
    """``frame`` with every column of silver ``table`` at silver's types; NULL where it has none.

    A copy of ``_typed`` in tests/test_lakehouse_rules.py: hand-made rows name only
    the columns a rule reads.
    """
    from pyspark.sql import functions as F

    from ridequeues.lakehouse.equivalence import TABLES

    return frame.select(
        *(
            (F.col(name) if name in frame.columns else F.lit(None)).cast(kind).alias(name)
            for name, kind in TABLES[table].silver_dtypes()
        )
    )


def raw_rows(
    spark: SparkSession, raw_dir: Path, dataset: str, *, ddl: str | None = None
) -> DataFrame:
    """Every raw row of a dataset as bronze reads it, as a batch read (step 1a's answer).

    The contract's columns, then ``_source_file`` (the file, relative to ``raw_dir``)
    and ``_source_row`` (the row's position in it), from Spark's hidden ``_metadata``
    column. Built from module 3's own pieces (bronze.py:447-472, 612-660): bronze's
    file filter, the globs that stop at ``dt=`` folders, and ``source_file_column``.
    """
    from pyspark.sql import functions as F

    from ridequeues.lakehouse import bronze
    from ridequeues.lakehouse.layout import _absolute
    from ridequeues.lakehouse.sources import SOURCES, arrow_to_spark, whole_glob

    source = SOURCES[dataset]
    root = Path(raw_dir).resolve()
    schema = ddl if ddl is not None else arrow_to_spark(source.schema)
    frame = (
        spark.read.schema(schema)
        .option("pathGlobFilter", bronze.SOURCE_OPTIONS["pathGlobFilter"])
        .parquet(f"{_absolute(str(root))}/{whole_glob(source)}")
    )
    return frame.select(
        *source.schema.names,
        bronze.source_file_column(F.col("_metadata.file_path"), root).alias("_source_file"),
        F.col("_metadata.row_index").alias("_source_row"),
    )


def _fixtures() -> ModuleType:
    """tests/lakehouse_fixtures.py, loaded by its path (tests/ is not a package)."""
    path = repo_root() / EDGE_FIXTURES
    spec = importlib.util.spec_from_file_location("practice_lakehouse_fixtures", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def edge_case_raw(folder: Path) -> Settings:
    """The edge-case raw dataset (parks 601 to 607, every trap), written under ``folder``."""
    settings: Settings = _fixtures().write_edge_case_raw(folder)
    return settings


def notebook_edge(*, warehouse: bool = False) -> Settings:
    """The edge-case dataset under data/practice/edge, written once; with its dbt warehouse."""
    folder = practice_data("edge")
    stamp = folder / ".practice-fixtures"
    digest = hashlib.sha256((repo_root() / EDGE_FIXTURES).read_bytes()).hexdigest()
    if not stamp.is_file() or stamp.read_text(encoding="utf-8") != digest:
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)
        edge_case_raw(folder)
        stamp.write_text(digest, encoding="utf-8")
    settings = Settings(_env_file=None, data_dir=folder, is_demo=True)
    if warehouse and not (settings.warehouse_dir / "current.json").is_file():
        from ridequeues.warehouse import build_warehouse

        build_warehouse(settings)
    return settings


def notebook_demo() -> Settings:
    """A 3-day demo (8 parks, about 190,000 raw rows) under data/practice/demo, made once."""
    from ridequeues.demo import generate_demo

    settings = Settings(_env_file=None, data_dir=practice_data("demo"), is_demo=True)
    generate_demo(settings, days=DEMO_DAYS, end_at=DEMO_END)
    return settings


def sandbox(name: str) -> Path:
    """A fresh folder under data/practice/sandbox for a notebook's streams and tables."""
    folder = practice_data("sandbox") / name
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    return folder
