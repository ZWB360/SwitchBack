"""dbt's side of the exams: the edge-case warehouse, and its relations as DataFrames.

An exam feeds a step dbt's own upstream relations and compares the result with dbt's
relation (spec Section 5). DuckDB exports a relation to Parquet in silver's names and
types (dbt's TIME as HH:mm:ss.SSSSSS text, as silver stores it), and Spark reads that
file. DuckDB runs in UTC, with two threads and a small memory limit.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb

from practice._kit.session import repo_root
from ridequeues.config import Settings
from ridequeues.lakehouse.equivalence import BIGINT, INTEGER, TABLES, TIME, Comparison, tied_groups

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DIM_RIDE = Path("dbt") / "models" / "core" / "dim_ride.sql"
GROUPS_END = "), active as ("
REFS = {
    "{{ ref('stg_wait_times') }}": "stg_wait_times",
    "{{ ref('int_complete_polls') }}": "int_complete_polls",
}


def build_edge_warehouse(settings: Settings) -> Path:
    """Build the edge-case dataset's dbt warehouse (about 20 s); return its database file."""
    from ridequeues.warehouse import build_warehouse, published_database

    build_warehouse(settings)
    return published_database(settings)


@contextlib.contextmanager
def connect(warehouse_db: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    """A read-only DuckDB connection to a published warehouse, in UTC, small.

    The catalog takes the file's own name: dbt's views name it (equivalence.compare).
    """
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.execute("SET threads = 2")
        db.execute("SET memory_limit = '512MB'")
        catalog = _name(warehouse_db.stem)
        db.execute(f"ATTACH {_text(warehouse_db)} AS {catalog} (READ_ONLY)")
        db.execute(f"USE {catalog}")
        yield db


def dbt_frame(spark: SparkSession, warehouse_db: Path, table: str, workdir: Path) -> DataFrame:
    """The dbt relation silver ``table`` mirrors, in silver's column names and types."""
    spec = TABLES[table]
    columns = ", ".join(f"{_dbt_value(spec, name)} AS {_name(name)}" for name in spec.columns)
    sql = f"SELECT {columns} FROM {spec.relation}"
    return dbt_query_frame(spark, warehouse_db, sql, workdir, f"dbt_{table}")


def dbt_query_frame(
    spark: SparkSession, warehouse_db: Path, sql: str, workdir: Path, name: str
) -> DataFrame:
    """Any query on the warehouse, exported to Parquet by DuckDB and read by Spark."""
    workdir.mkdir(parents=True, exist_ok=True)
    path = workdir / f"{name}.parquet"
    with connect(warehouse_db) as db:
        db.execute(f"COPY ({sql}) TO {_text(path)} (FORMAT parquet)")
    return spark.read.parquet(path.resolve().as_posix())


def tied_keys(warehouse_db: Path, table: str) -> list[tuple[Any, ...]]:
    """The keys of the groups whose order dbt leaves open (module 3's ``tied_groups``)."""
    spec = TABLES[table]
    with connect(warehouse_db) as db:
        if tied_groups(db, spec) == 0:
            return []
        return [tuple(row) for row in db.execute("SELECT * FROM temp.tied").fetchall()]


def drop_keys(
    spark: SparkSession, frame: DataFrame, keys: Sequence[Sequence[Any]], columns: Sequence[str]
) -> DataFrame:
    """``frame`` without the rows whose ``columns`` equal one of ``keys`` (NULL matches NULL)."""
    from pyspark.sql import functions as F

    from practice._kit.data import values

    if not keys:
        return frame
    kinds = dict(frame.dtypes)
    dropped = values(spark, ", ".join(f"{c} {kinds[c]}" for c in columns), keys).alias("_k")
    match = [F.col(f"_f.{c}").eqNullSafe(F.col(f"_k.{c}")) for c in columns]
    return frame.alias("_f").join(dropped, match, "left_anti")


def dim_ride_groups_sql() -> str:
    """dbt's own islands: dim_ride.sql's first three CTEs (lines 1-16), cut from the model."""
    text = (repo_root() / DIM_RIDE).read_text(encoding="utf-8")
    head, found, _ = text.partition(GROUPS_END)
    if not found:
        raise ValueError(f"{DIM_RIDE} no longer has {GROUPS_END!r}: update practice/_kit/dbt.py")
    for ref, relation in REFS.items():
        head = head.replace(ref, relation)
    if "{{" in head:
        raise ValueError(f"{DIM_RIDE}'s first CTEs use a ref this kit does not map")
    return (
        f"{head})\n"
        "SELECT park_id, ride_id, ride_name, land_id, land_name, is_demo,\n"
        "  CAST(version AS BIGINT) AS version, valid_from,\n"
        "  CAST(last_sequence AS BIGINT) AS last_sequence\n"
        "FROM groups"
    )


def dbt_sql(settings: Settings, query: str, rows: int = 50) -> None:
    """Print a read-only query's result on a dataset's dbt warehouse (notebooks)."""
    from ridequeues.warehouse import published_database

    with connect(published_database(settings)) as db:
        db.sql(query).show(max_rows=rows)


def _dbt_value(spec: Comparison, column: str) -> str:
    kind, name = spec.columns[column], _name(spec.dbt_column(column))
    if kind == TIME:
        return f"strftime(DATE '2000-01-01' + {name}, '%H:%M:%S.%f')"
    if kind == INTEGER:
        return f"CAST({name} AS INTEGER)"
    if kind == BIGINT:
        return f"CAST({name} AS BIGINT)"
    return name


def _name(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _text(path: Path) -> str:
    return "'" + path.resolve().as_posix().replace("'", "''") + "'"
