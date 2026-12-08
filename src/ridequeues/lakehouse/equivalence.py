"""Compare a silver table with the dbt relation it mirrors, in DuckDB.

Silver must hold exactly the rows of dbt's staging and core models (spec
Section 6). This module checks that the way a reviewer would by hand: DuckDB
reads the silver Delta table with its ``delta`` extension and the dbt relation
from the published warehouse, maps dbt's types to silver's (spec Section 3),
and runs two ``EXCEPT ALL`` queries, silver minus dbt and dbt minus silver.
``EXCEPT ALL`` is a difference of multisets: a row silver holds twice but dbt
once is left over once, so a duplicated row is caught as well as a changed one.
Silver matches when both differences are empty.

Two of dbt's sorts are not total (spec Section 5): when one ride is listed twice
in a payload with the same time and name, or two log rows of a poll share their
time, DuckDB itself may keep either row. For such a *tied group* the comparison
checks only the columns every candidate row agrees on, and reports how many
groups it saw. A third open order is not absorbed: when two versions of a ride
start at one instant, ``dim_ride``'s ``lead(valid_from)`` decides which retired
row the ride gets (part 3b's spec Section 4), so the fixture keeps renames away
from polls at equal times.

Module 3b's live check (``livecheck.py``) reuses this on tables of tens of
millions of rows, so DuckDB runs with a memory limit and two threads: the PC's
memory belongs to the live service first. It compares the same mapped rows
(``sides``) one *partition* at a time, each table split by ``Comparison.partition``
(the UTC day of a time, or each park), and runs ``EXCEPT ALL`` only on the
partitions whose row counts or hashes differ.
"""

from __future__ import annotations

import re
import tempfile
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from ridequeues.lakehouse import duckdb_delta

# dbt's column types, as DuckDB's DESCRIBE names them.
VARCHAR = "VARCHAR"
BIGINT = "BIGINT"
INTEGER = "INTEGER"
DOUBLE = "DOUBLE"
BOOLEAN = "BOOLEAN"
DATE = "DATE"
TIME = "TIME"
TIMESTAMPTZ = "TIMESTAMP WITH TIME ZONE"

# The type silver stores for each dbt type (spec Section 3), as Spark names it
# in ``DataFrame.dtypes``. Delta has no TIME type, so a time of day is text.
SILVER_TYPES = {
    TIMESTAMPTZ: "timestamp",  # an instant; shown in UTC because the session is UTC
    TIME: "string",  # HH:mm:ss.SSSSSS, always six fraction digits
    DATE: "date",
    VARCHAR: "string",
    BIGINT: "bigint",
    INTEGER: "int",
    DOUBLE: "double",  # same IEEE arithmetic on both sides: compared exactly
    BOOLEAN: "boolean",
}
SAMPLE_ROWS = 20
_MEMORY = re.compile(r"\d+(\.\d+)?\s*(KB|MB|GB|TB|KiB|MiB|GiB|TiB)", re.IGNORECASE)


@dataclass(frozen=True)
class Ties:
    """A dbt ``row_number()`` whose order can tie fully, so DuckDB may keep either row.

    ``raw`` is the raw table dbt ranks, ``order`` its ORDER BY term by term, as in
    the model. ``carried`` are the raw columns the kept row brings into the
    table: candidates that agree on all of them give the same row, so only
    groups whose top candidates differ there count as tied. ``stable`` are the
    table's columns that every candidate gives the same value (they follow from
    the keys and the ``order`` columns), so they are compared even then.
    """

    raw: str
    order: tuple[str, ...]
    carried: tuple[str, ...]
    stable: tuple[str, ...] = ()

    @property
    def order_columns(self) -> tuple[str, ...]:
        return tuple(term.split()[0] for term in self.order)


@dataclass(frozen=True)
class Comparison:
    """How one silver table is compared with the dbt relation it mirrors.

    ``columns`` names every compared column, in silver's order, with dbt's type;
    silver's columns have these names, typed by ``SILVER_TYPES``, and dbt's too,
    except those in ``renamed``, which gives the dbt name of a silver column
    (``ride_versions``' ``ride_name`` is ``dim_ride``'s ``source_ride_name``).
    ``omitted`` are the dbt columns, by dbt's names, that stay in dbt.

    ``keys`` sort and pair the rows a difference shows. ``unique`` says they are
    the table's grain, one row per key, which ``lakehouse check`` holds silver
    to; ``ride_versions`` has no such key, as dbt's versions can overlap.

    ``partition`` splits the table for the live check (part 3b's spec Section
    5): by the UTC day of a time column, or by the value of any other column
    (``parks``, one partition per park).
    """

    relation: str
    keys: tuple[str, ...]
    columns: Mapping[str, str]
    omitted: tuple[str, ...] = ()
    ties: Ties | None = None
    renamed: Mapping[str, str] = field(default_factory=dict)
    unique: bool = True
    partition: str = "observed_at"

    def __post_init__(self) -> None:
        unknown = [kind for kind in self.columns.values() if kind not in SILVER_TYPES]
        named = [*self.keys, *self.renamed, self.partition]
        if self.ties is not None:
            named += [*self.ties.order_columns, *self.ties.stable]
        missing = [column for column in named if column not in self.columns]
        if unknown or missing:
            raise ValueError(f"{self.relation}: unknown types {unknown}, columns {missing}")

    @property
    def by_day(self) -> bool:
        """Whether the table's partitions are days (of a time), not values."""
        return self.columns[self.partition] == TIMESTAMPTZ

    def partition_sql(self) -> str:
        """A row's partition in DuckDB SQL, on mapped rows: a UTC ``DATE``, or the value.

        A time's day is the UTC one because the comparison's session is in UTC.
        """
        name = _name(self.partition)
        return f"CAST({name} AS DATE)" if self.by_day else name

    def dbt_column(self, column: str) -> str:
        """The name the dbt relation gives silver's ``column``."""
        return self.renamed.get(column, column)

    def dbt_sql(self, column: str) -> str:
        """The dbt side of ``column`` in DuckDB SQL, mapped to silver's type."""
        kind, name = self.columns[column], _name(self.dbt_column(column))
        if kind == TIME:
            # A DATE plus a TIME is a timestamp, which strftime can format;
            # %f always writes six digits, as silver's text does.
            return f"strftime(DATE '2000-01-01' + {name}, '%H:%M:%S.%f')"
        if kind in (BIGINT, INTEGER):
            return f"CAST({name} AS BIGINT)"
        return name

    def silver_sql(self, column: str) -> str:
        """The silver side of ``column`` in DuckDB SQL: integers widen to BIGINT."""
        kind, name = self.columns[column], _name(column)
        return f"CAST({name} AS BIGINT)" if kind in (BIGINT, INTEGER) else name

    def silver_dtypes(self) -> list[tuple[str, str]]:
        """Each silver column with its Spark type, as ``DataFrame.dtypes`` lists them."""
        return [(column, SILVER_TYPES[kind]) for column, kind in self.columns.items()]


_POLL_COLUMNS = {
    "cycle_id": VARCHAR,
    "park_id": BIGINT,
    "observed_at": TIMESTAMPTZ,
    "http_status": BIGINT,
    "ride_count": BIGINT,
    "duration_ms": DOUBLE,
    "error": VARCHAR,
    "is_demo": BOOLEAN,
}
_LOCAL_COLUMNS = {
    "local_time": TIME,
    "observed_at_local": VARCHAR,
    "local_date": DATE,
    "day_of_week": INTEGER,
    "hour_of_day": INTEGER,
    "slot_index": INTEGER,
}
_WAIT_POLLS = {
    "cycle_id": VARCHAR,
    "park_id": BIGINT,
    "ride_id": BIGINT,
    "ride_name": VARCHAR,
    "land_id": BIGINT,
    "land_name": VARCHAR,
    "observed_at": TIMESTAMPTZ,
    "source_updated_at": TIMESTAMPTZ,
    "wait_minutes": BIGINT,
    "is_open": BOOLEAN,
    "is_demo": BOOLEAN,
    "raw_row_count": BIGINT,
    "source_age_minutes": DOUBLE,
    **_LOCAL_COLUMNS,
    "is_stale": BOOLEAN,
    "is_outlier": BOOLEAN,
    "is_unknown": BOOLEAN,
}

# The six silver tables, in the order silver builds them, and the dbt relation
# each mirrors: the five core tables (spec Section 5) and ride history (part 3b).
TABLES: dict[str, Comparison] = {
    "parks": Comparison(
        relation="stg_parks",
        keys=("park_id",),
        partition="park_id",
        columns={
            "park_id": BIGINT,
            "park_name": VARCHAR,
            "operator": VARCHAR,
            "operator_id": BIGINT,
            "country": VARCHAR,
            "continent": VARCHAR,
            "lat": DOUBLE,
            "lon": DOUBLE,
            "timezone": VARCHAR,
            "observed_at": TIMESTAMPTZ,
            "is_demo": BOOLEAN,
            "is_enabled": BOOLEAN,
            "is_available": BOOLEAN,
            "source_name": VARCHAR,
            "source_lat": DOUBLE,
            "source_lon": DOUBLE,
            "source_timezone": VARCHAR,
            "geography_flags_json": VARCHAR,
            "has_registry_entry": BOOLEAN,
        },
    ),
    "poll_log": Comparison(
        relation="stg_collection_log",
        keys=("cycle_id", "park_id"),
        columns=_POLL_COLUMNS,
        # Two log rows of one poll at the same time: dbt orders by observed_at only.
        ties=Ties(
            raw="raw_collection_log",
            order=("observed_at DESC",),
            carried=tuple(
                column for column in _POLL_COLUMNS if column not in ("cycle_id", "park_id")
            ),
        ),
    ),
    "wait_polls": Comparison(
        relation="stg_wait_times",
        keys=("cycle_id", "park_id", "ride_id"),
        columns=_WAIT_POLLS,
        # One ride listed twice in a payload with the same times and name.
        ties=Ties(
            raw="raw_wait_times",
            order=("observed_at", "source_updated_at DESC", "ride_name"),
            carried=(
                "ride_name",
                "land_id",
                "land_name",
                "observed_at",
                "source_updated_at",
                "wait_minutes",
                "is_open",
                "is_demo",
            ),
            stable=("raw_row_count", "source_age_minutes", *_LOCAL_COLUMNS, "is_stale"),
        ),
    ),
    "complete_polls": Comparison(
        relation="int_complete_polls",
        keys=("cycle_id", "park_id"),
        columns={**_POLL_COLUMNS, "poll_sequence": BIGINT},
    ),
    # The history part of dim_ride (part 3b's spec Section 4).
    "ride_versions": Comparison(
        relation="dim_ride",
        # ride_key's parts. dbt's versions can overlap and two can start at one
        # instant, so no key is unique, ride_key included: it is never held to be.
        keys=("park_id", "ride_id", "valid_from", "is_retired"),
        unique=False,
        partition="valid_from",
        columns={
            "park_id": BIGINT,
            "ride_id": BIGINT,
            "ride_name": VARCHAR,
            "land_id": BIGINT,
            "land_name": VARCHAR,
            "is_demo": BOOLEAN,
            "valid_from": TIMESTAMPTZ,
            "valid_to": TIMESTAMPTZ,
            "is_retired": BOOLEAN,
            "is_current": BOOLEAN,
            "ride_key": VARCHAR,
        },
        # Silver keeps the source's names; dim_ride's ride_name and land_name are
        # the curated ones, which stay in dbt with the rest of the curation (module
        # 4's dim_ride joins it to ride_versions), as does suggested_ride_type.
        renamed={"ride_name": "source_ride_name", "land_name": "source_land_name"},
        omitted=(
            "ride_name",
            "land_name",
            "ride_type",
            "classification_source",
            "include_in_comparison",
            "suggested_ride_type",
        ),
    ),
    "wait_readings": Comparison(
        relation="fact_wait_observation",
        keys=("ride_id", "source_timestamp_missing", "source_identity_at"),
        columns={
            "observation_key": VARCHAR,
            "ride_key": VARCHAR,
            "park_id": BIGINT,
            "ride_id": BIGINT,
            "ride_name": VARCHAR,
            "land_id": BIGINT,
            "land_name": VARCHAR,
            "source_updated_at": TIMESTAMPTZ,
            "source_identity_at": TIMESTAMPTZ,
            "source_timestamp_missing": BOOLEAN,
            "observed_at": TIMESTAMPTZ,
            "last_observed_at": TIMESTAMPTZ,
            "wait_minutes": BIGINT,
            "is_open": BOOLEAN,
            "poll_count": BIGINT,
            "source_conflict": BOOLEAN,
            "park_collision": BOOLEAN,
            "is_stale": BOOLEAN,
            "is_outlier": BOOLEAN,
            "is_unknown": BOOLEAN,
            "source_age_minutes": DOUBLE,
            "local_date": DATE,
            "local_time": TIME,
            "observed_at_local": VARCHAR,
            "day_of_week": INTEGER,
            "hour_of_day": INTEGER,
            "slot_index": INTEGER,
            "is_demo": BOOLEAN,
        },
    ),
}


@dataclass(frozen=True)
class Rows:
    """Rows one side holds and the other lacks: how many, and the first few by key.

    In a table with ``Ties``, each row has a ``_tied`` column, true for a row of
    a tied group; the columns not compared for it are NULL.
    """

    count: int
    samples: tuple[dict[str, Any], ...]


@dataclass(frozen=True)
class Difference:
    """The result of comparing one silver table with its dbt relation."""

    table: str
    relation: str
    keys: tuple[str, ...]
    only_in_silver: Rows
    only_in_dbt: Rows
    tied_groups: int  # groups compared on their keys, tie-break and stable columns only

    @property
    def empty(self) -> bool:
        """True when silver holds exactly dbt's rows."""
        return self.only_in_silver.count == 0 and self.only_in_dbt.count == 0

    def report(self) -> str:
        """The difference as text: per key, the changed columns or the whole row."""
        lines = [
            f"silver {self.table} differs from dbt {self.relation}: "
            f"{_rows(self.only_in_silver.count)} only in silver, "
            f"{_rows(self.only_in_dbt.count)} only in dbt"
        ]
        if self.tied_groups:
            lines.append(
                f"({self.tied_groups} tied groups compared on their keys, tie-break and "
                "stable columns only; their rows have _tied true)"
            )
        silver = _by_key(self.only_in_silver.samples, self.keys)
        dbt = _by_key(self.only_in_dbt.samples, self.keys)
        for key in dict.fromkeys([*silver, *dbt]):
            lines.append(
                "  " + ", ".join(f"{k}={_show(v)}" for k, v in zip(self.keys, key, strict=True))
            )
            ours, theirs = silver.get(key, []), dbt.get(key, [])
            # Rows with one key on both sides are paired in order; any extra is shown whole.
            for mine, other in zip(ours, theirs, strict=False):
                lines += [
                    f"    {column}: silver {_show(mine[column])}, dbt {_show(other[column])}"
                    for column in mine
                    if mine[column] != other[column]
                ]
            lines += [f"    only in silver: {_row(row)}" for row in ours[len(theirs) :]]
            lines += [f"    only in dbt: {_row(row)}" for row in theirs[len(ours) :]]
        shown = len(self.only_in_silver.samples) + len(self.only_in_dbt.samples)
        if self.only_in_silver.count + self.only_in_dbt.count > shown:
            lines.append(f"  (showing the first {SAMPLE_ROWS} rows of each side by key)")
        return "\n".join(lines)


def compare(
    silver_root: Path, warehouse_db: Path, table: str, *, memory_limit: str = "2GB"
) -> Difference:
    """Compare silver table ``table`` under ``silver_root`` with its dbt relation.

    ``warehouse_db`` is a published warehouse version, as ``published_database``
    returns it: dbt's views name that file's catalog, so a copy under another
    name (such as the ``parks.duckdb`` mirror) cannot be read this way.
    Read-only on both sides; DuckDB spills to a temporary folder it removes.
    """
    spec = TABLES[table]
    silver = Path(silver_root) / table
    warehouse = Path(warehouse_db)
    if not (silver / "_delta_log").is_dir():
        raise FileNotFoundError(f"No silver Delta table at {silver}")
    if not warehouse.is_file():
        raise FileNotFoundError(f"No dbt warehouse at {warehouse}")
    if not _MEMORY.fullmatch(memory_limit):
        raise ValueError(f"memory_limit must look like '2GB' or '512MB', not {memory_limit!r}")
    with (
        tempfile.TemporaryDirectory(prefix="rq-compare-", ignore_cleanup_errors=True) as spill,
        duckdb.connect() as db,
    ):
        db.execute("SET TimeZone = 'UTC'")  # timestamps come back as UTC instants
        db.execute("SET threads = 2")
        db.execute(f"SET memory_limit = '{memory_limit}'")
        db.execute(f"SET temp_directory = {_text(Path(spill))}")
        duckdb_delta.load(db)  # installed by `lakehouse setup`; never downloaded here
        catalog = _name(warehouse.stem)
        db.execute(f"ATTACH {_text(warehouse)} AS {catalog} (READ_ONLY)")
        db.execute(f"USE {catalog}")
        groups = tied_groups(db, spec)
        silver_side, dbt_side = sides(spec, f"delta_scan({_text(silver)})")
        for name, first, second in (
            ("only_in_silver", silver_side, dbt_side),
            ("only_in_dbt", dbt_side, silver_side),
        ):
            db.execute(
                f"CREATE TEMP TABLE {name} AS "
                f"SELECT * FROM ({first}) EXCEPT ALL SELECT * FROM ({second})"
            )
        return Difference(
            table=table,
            relation=spec.relation,
            keys=spec.keys,
            only_in_silver=_leftover(db, "temp.only_in_silver", sample_order(spec)),
            only_in_dbt=_leftover(db, "temp.only_in_dbt", sample_order(spec)),
            tied_groups=groups,
        )


def tied_groups(db: duckdb.DuckDBPyConnection, spec: Comparison) -> int:
    """Find the table's tied groups for ``sides``, in ``temp.tied``; return how many.

    ``db`` has the dbt warehouse in use. Run it before ``sides``' queries, once per
    table: each call replaces ``temp.tied``.
    """
    if spec.ties is None:
        return 0
    db.execute(f"CREATE OR REPLACE TEMP TABLE tied AS {_tied_groups(spec, spec.ties)}")
    return _count(db, "temp.tied")


def sides(spec: Comparison, silver: str) -> tuple[str, str]:
    """Silver's rows and dbt's, as two queries with the same columns in the same order.

    ``silver`` is the relation holding the silver table, such as a ``delta_scan``.
    Both sides are mapped to silver's types; a tied group's rows keep only the
    columns compared for it and carry ``_tied`` (``tied_groups`` runs first).
    """
    return _side(spec, silver, spec.silver_sql), _side(spec, spec.relation, spec.dbt_sql)


def sample_order(spec: Comparison) -> list[str]:
    """The order a difference's rows are shown in: the keys, then the other columns."""
    return [*spec.keys, *(column for column in spec.columns if column not in spec.keys)]


def assert_equivalent(
    silver_root: Path, warehouse_db: Path, table: str, *, memory_limit: str = "2GB"
) -> Difference:
    """Raise ``AssertionError`` with a readable diff unless silver matches dbt.

    Returns the (empty) difference, whose ``tied_groups`` says how many groups
    were compared on their stable columns only.
    """
    difference = compare(silver_root, warehouse_db, table, memory_limit=memory_limit)
    if not difference.empty:
        raise AssertionError(difference.report())
    return difference


def _tied_groups(spec: Comparison, ties: Ties) -> str:
    """The keys of groups whose first rows, in dbt's own order, tie but differ."""
    keys = ", ".join(_name(column) for column in spec.keys)
    carried = ", ".join(_name(column) for column in ties.carried)
    # Only a key with two or more raw rows can tie, so only those keys are ranked, each
    # with all of its rows: the rows whose hash of the keys two or more rows share. Equal
    # keys hash alike, a NULL part included, so every repeated key is there whole, and a
    # hash collision only adds a key of one row, which ranks as it would among all rows
    # and never ties: the result is exactly that of ranking every raw row. Ranking every
    # row sorted all 45 million raw wait rows in the live check's capped comparison child
    # (walkthrough K8); grouping one 64-bit hash needs about half the memory of grouping
    # the keys themselves, and IN on a hash never meets a NULL.
    repeated = (
        f"SELECT * FROM {ties.raw} WHERE hash({keys}) IN "
        f"(SELECT hash({keys}) FROM {ties.raw} GROUP BY ALL HAVING count(*) > 1)"
    )
    # rank() gives every row that ties with the first one rank 1; it runs in
    # DuckDB with dbt's ORDER BY, so NULLs sort exactly as they did for dbt.
    ranked = (
        f"SELECT *, rank() OVER (PARTITION BY {keys} ORDER BY {', '.join(ties.order)}) AS _rank "
        f"FROM ({repeated})"
    )
    return (
        f"SELECT {keys} FROM (SELECT DISTINCT {keys}, {carried} FROM ({ranked}) "
        "WHERE _rank = 1) GROUP BY ALL HAVING count(*) > 1"
    )


def _side(spec: Comparison, source: str, expression: Callable[[str], str]) -> str:
    """One side's rows, mapped to silver's types; tied groups keep only compared columns."""
    mapped = ", ".join(f"{expression(column)} AS {_name(column)}" for column in spec.columns)
    if spec.ties is None:
        return f"SELECT {mapped} FROM {source}"
    kept = {*spec.keys, *spec.ties.order_columns, *spec.ties.stable}
    outer = ", ".join(
        _name(column)
        if column in kept
        else f"CASE WHEN _tied THEN NULL ELSE {_name(column)} END AS {_name(column)}"
        for column in spec.columns
    )
    match = " AND ".join(f"t.{_name(key)} = x.{_name(key)}" for key in spec.keys)
    flagged = (
        f"SELECT {mapped}, EXISTS (SELECT 1 FROM temp.tied t WHERE {match}) AS _tied "
        f"FROM {source} AS x"
    )
    return f"SELECT {outer}, _tied FROM ({flagged})"


def _leftover(db: duckdb.DuckDBPyConnection, relation: str, order: list[str]) -> Rows:
    cursor = db.execute(
        f"SELECT * FROM {relation} ORDER BY {', '.join(map(_name, order))} LIMIT {SAMPLE_ROWS}"
    )
    names = [column[0] for column in cursor.description]
    samples = tuple(dict(zip(names, row, strict=True)) for row in cursor.fetchall())
    return Rows(count=_count(db, relation), samples=samples)


def _count(db: duckdb.DuckDBPyConnection, relation: str) -> int:
    row = db.execute(f"SELECT count(*) FROM {relation}").fetchone()
    return 0 if row is None else int(row[0])


def _by_key(
    rows: tuple[dict[str, Any], ...], keys: tuple[str, ...]
) -> dict[tuple[Any, ...], list[dict[str, Any]]]:
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(tuple(row[key] for key in keys), []).append(row)
    return grouped


def _row(row: dict[str, Any]) -> str:
    return ", ".join(f"{column}={_show(value)}" for column, value in row.items())


def _rows(count: int) -> str:
    return f"{count} row" if count == 1 else f"{count} rows"


def _show(value: Any) -> str:
    if value is None:
        return "NULL"
    return repr(value) if isinstance(value, str) else str(value)


def _name(identifier: str) -> str:
    """An SQL identifier, quoted (warehouse file names start with a digit)."""
    return '"' + identifier.replace('"', '""') + '"'


def _text(path: Path) -> str:
    """A path as an SQL string literal, with forward slashes."""
    return "'" + path.as_posix().replace("'", "''") + "'"
