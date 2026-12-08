"""Silver tables against the dbt models they mirror, on the edge-case dataset and a demo.

``build_edge_case_dataset`` lands every raw case where a translation of dbt's SQL
goes wrong and builds it with the real dbt pipeline. Bronze then lands the same
raw files, ``run_silver`` builds the six silver tables from bronze, and each must
hold exactly the rows of its dbt relation (spec Section 6; ride history, part 3b's
spec Section 4). The dataset and its warehouse are built once for this module:
dbt takes about 20 s and bronze about as long. A small generated demo is the
smoke test: the same comparison on ordinary data.

Part 3c adds what its incremental refresh needs from a full one: three tables
split by UTC day, and the ties dbt leaves open broken the same way whatever
order bronze's rows come in (3c spec Section 2).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb
import pytest
from lakehouse_fixtures import build_edge_case_dataset

from ridequeues.config import Settings
from ridequeues.demo import generate_demo
from ridequeues.lakehouse import duckdb_delta
from ridequeues.lakehouse.bronze import run_bronze
from ridequeues.lakehouse.equivalence import TABLES, assert_equivalent
from ridequeues.lakehouse.layout import Lakehouse
from ridequeues.lakehouse.maintenance import check
from ridequeues.lakehouse.silver import (
    SilverReport,
    build_wait_readings,
    read_bronze,
    run_silver,
    write_table,
)
from ridequeues.warehouse import build_warehouse, published_database

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.spark

# The dataset's first day, as bronze's "today": no day is old enough to seal, so
# bronze runs only its ingestion queries (sealing is bronze's concern, not silver's).
FIRST_DAY = date(2026, 8, 31)
# Poll c070 of park 601 landed its wait times file and its log file twice.
REPLAYED_POLL = "cycle_id = 'c070' AND park_id = 601"
REPLAYED_RIDES = "ride_id IN (741, 742)"
# Poll c065 of park 601 lists ride 731 twice, in two lands, and ride 732 once.
DOUBLE_LISTING_POLL = "cycle_id = 'c065' AND park_id = 601"
DOUBLE_LISTING_RIDES = "ride_id IN (731, 732)"
# The demo's last poll; bronze runs on that day, so again nothing is sealed.
DEMO_END = datetime(2026, 9, 9, 14, tzinfo=UTC)
# The readings dbt's fact holds more than once: one per ride version holding them.
REPEATED_READINGS = """
    SELECT count(*) FROM (SELECT observation_key FROM fact_wait_observation
      GROUP BY ALL HAVING count(*) > 1)"""
# The tables silver splits by UTC day, and the column holding each one's day (3c spec
# Section 2): a poll's observed_at, and a reading's first receipt.
PARTITIONED = {
    "poll_log": "observed_date_utc",
    "wait_polls": "observed_date_utc",
    "wait_readings": "first_receipt_date_utc",
}
# Poll k1830 of park 603 is received at 18:30 UTC on 2026-09-01: midnight in Kolkata.
KOLKATA_MIDNIGHT = "cycle_id = 'k1830' AND park_id = 603"
SHUFFLE_SEED = 3


@pytest.fixture(scope="module")
def silver_run(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> tuple[Settings, SilverReport]:
    """The edge-case dataset with its dbt warehouse, bronze, and all six silver tables."""
    settings = build_edge_case_dataset(tmp_path_factory.mktemp("edge"))
    report = run_bronze(settings, spark, today=FIRST_DAY)
    assert report.failures == []
    return settings, run_silver(settings, spark)


@pytest.fixture(scope="module")
def edge_case(silver_run: tuple[Settings, SilverReport]) -> Settings:
    return silver_run[0]


@pytest.mark.integration
@pytest.mark.parametrize(
    ("table", "tied_groups"),
    [
        ("parks", 0),
        ("poll_log", 1),
        ("wait_polls", 1),
        ("complete_polls", 0),
        ("ride_versions", 0),
        ("wait_readings", 0),
    ],
)
def test_silver_matches_dbt(edge_case: Settings, table: str, tied_groups: int) -> None:
    difference = assert_equivalent(
        edge_case.lakehouse_dir / "silver", published_database(edge_case), table
    )
    # The failed poll logged twice at one time (poll_log) and the ride listed twice
    # with different lands (wait_polls) are the orderings dbt leaves open. Neither
    # poll is complete, so neither tie reaches complete_polls, ride_versions or
    # wait_readings.
    assert difference.tied_groups == tied_groups


@pytest.mark.integration
def test_silver_tables_have_silver_types(spark: SparkSession, edge_case: Settings) -> None:
    """dbt's columns at silver's types, then the day a partitioned table is split by."""
    for table, spec in TABLES.items():
        days = [(PARTITIONED[table], "date")] if table in PARTITIONED else []
        assert _silver(spark, edge_case, table).dtypes == [*spec.silver_dtypes(), *days], table


@pytest.mark.integration
def test_poll_tables_and_readings_are_split_by_their_utc_day(
    spark: SparkSession, edge_case: Settings
) -> None:
    """Three tables are partitioned by a UTC day; the other three are not.

    A Delta *partition* is a folder per value of the partition column, so a later
    ``MERGE`` that names its days rewrites only those folders' files. The day is
    UTC's, whatever the park's zone: Kolkata's midnight poll is on 2026-09-01 in
    UTC and on 2026-09-02 locally. A row without a time (park 605's last log) has
    no day either; its folder has a placeholder name and the log records NULL, so
    DuckDB, which module 4's readers use, reads the days as Spark does.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    layout = {}
    for table in TABLES:
        path = Lakehouse(edge_case).silver(table).as_posix()
        detail = DeltaTable.forPath(spark, path).detail().first()
        assert detail is not None
        layout[table] = list(detail["partitionColumns"])
    assert layout == {
        table: [PARTITIONED[table]] if table in PARTITIONED else [] for table in TABLES
    }
    days = {}
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")  # a timestamp's date is its UTC date
        duckdb_delta.load(db)
        for table, day in PARTITIONED.items():
            rows = _silver(spark, edge_case, table)
            spark_days = rows.where(~F.col(day).eqNullSafe(F.to_date("observed_at"))).count()
            path = Lakehouse(edge_case).silver(table).as_posix()
            counts = db.execute(
                f"SELECT count(*) FILTER ({day} IS DISTINCT FROM CAST(observed_at AS DATE)), "
                f"count(*) FILTER ({day} IS NULL) FROM delta_scan(?)",
                [path],
            ).fetchone()
            days[table] = (spark_days, *(counts or ()))
    # No day differs from observed_at's, in Spark or DuckDB; only poll_log has a NULL.
    assert days == {"poll_log": (0, 0, 1), "wait_polls": (0, 0, 0), "wait_readings": (0, 0, 0)}
    midnight = _silver(spark, edge_case, "wait_polls").where(KOLKATA_MIDNIGHT).first()
    assert midnight is not None
    assert (midnight["observed_date_utc"], midnight["local_date"]) == (
        date(2026, 9, 1),
        date(2026, 9, 2),
    )


@pytest.mark.integration
def test_full_refreshes_agree_whatever_order_bronze_is_read_in(
    spark: SparkSession, edge_case: Settings, tmp_path: Path
) -> None:
    """Silver from bronze in a random order, and in its reverse, equals the fixture's.

    dbt leaves two of the dataset's orders open: poll c090's two log rows share their
    time, and poll c065 lists ride 731 twice with one time and name. Spark keeps
    whichever tied row comes first, so the rows' physical order would decide, and an
    incremental refresh, which reads fewer rows in another order, could keep the
    other one. Silver breaks those ties by bronze's own columns, so every one of
    the six tables is the same row for row (``EXCEPT ALL`` both ways is empty).
    """
    bronze = read_bronze(spark, edge_case)
    for direction in ("ascending", "descending"):
        reordered = _reordered(bronze, descending=direction == "descending")
        run_silver(edge_case, spark, bronze=reordered, root=tmp_path / direction)

    differences = {}
    for table in TABLES:
        fixture = _silver(spark, edge_case, table)
        ascending, descending = (
            spark.read.format("delta").load((tmp_path / direction / table).as_posix())
            for direction in ("ascending", "descending")
        )
        differences[table] = (*_except_all(fixture, ascending), *_except_all(ascending, descending))
    assert differences == dict.fromkeys(TABLES, (0, 0, 0, 0))


@pytest.mark.integration
def test_silver_keys_are_unique(spark: SparkSession, edge_case: Settings) -> None:
    """Each table holds one row per key, the grain spec Section 5 gives it, where dbt's does.

    ride_versions has no unique key: dbt's versions can overlap (part 3b's spec
    Section 4). Where they do, a reading can fall in two versions, and wait_readings,
    like dbt's fact, holds it once for each: park 607's NULL name and flipping land
    do that once each.
    """
    from pyspark.sql import functions as F

    unique = [table for table, spec in TABLES.items() if spec.unique]
    duplicated = {}
    for table in unique:
        per_key = _silver(spark, edge_case, table).groupBy(*TABLES[table].keys)
        rows = per_key.agg(F.count(F.lit(1)).alias("rows"))
        duplicated[table] = rows.where(F.col("rows") > 1).count()
    with duckdb.connect(str(published_database(edge_case)), read_only=True) as db:
        repeated = _scalar(db, REPEATED_READINGS)

    assert "ride_versions" not in unique
    assert repeated == 2
    assert duplicated == {**dict.fromkeys(unique, 0), "wait_readings": repeated}


@pytest.mark.integration
def test_run_silver_reports_one_commit_per_table(
    spark: SparkSession, silver_run: tuple[Settings, SilverReport]
) -> None:
    from delta.tables import DeltaTable

    settings, report = silver_run
    # Built in dependency order: each table is built from those before it.
    assert [result.table for result in report.tables] == list(TABLES)
    for result in report.tables:
        path = Lakehouse(settings).silver(result.table).as_posix()
        history = DeltaTable.forPath(spark, path).history().collect()
        assert [(row.version, row.operation) for row in history] == [(0, "WRITE")], result.table
        assert result.version == 0
        rows = spark.read.format("delta").load(path).count()
        assert rows > 0
        assert result.rows == report.rows(result.table) == rows, result.table


@pytest.mark.integration
def test_a_replayed_file_does_not_change_poll_count(
    spark: SparkSession, edge_case: Settings
) -> None:
    """An exact replay adds raw rows to its poll, not polls to its readings.

    Poll c070's files landed twice, byte for byte. ``wait_polls`` counts the
    replay in ``raw_row_count``, but it is still one complete poll, so each of
    its readings was seen in one poll: dbt's "exact replays of the same collector
    cycle do not increase poll_count" (docs/modeling_decisions.md).
    """
    polls = _silver(spark, edge_case, "wait_polls").where(REPLAYED_POLL).collect()
    readings = _silver(spark, edge_case, "wait_readings").where(REPLAYED_RIDES).collect()

    assert sorted((row.ride_id, row.raw_row_count) for row in polls) == [(741, 2), (742, 2)]
    assert _silver(spark, edge_case, "complete_polls").where(REPLAYED_POLL).count() == 1
    assert sorted((row.ride_id, row.poll_count) for row in readings) == [(741, 1), (742, 1)]


@pytest.mark.integration
def test_the_double_listing_stays_out_of_the_core_tables(
    spark: SparkSession, edge_case: Settings
) -> None:
    """The ride listed twice in one payload: an order dbt leaves open (spec Section 5).

    The collector logs every listing (3 rides) and ``wait_polls`` keeps one row
    per ride (2), so the poll is incomplete for dbt and for silver alike. Neither
    ``complete_polls``, ``ride_versions`` nor ``wait_readings`` holds a row of it,
    so the tie stays in ``wait_polls`` and the tables built from complete polls
    match dbt with no tied group.
    """
    where = {
        "wait_polls": DOUBLE_LISTING_POLL,
        "complete_polls": DOUBLE_LISTING_POLL,
        "ride_versions": f"park_id = 601 AND {DOUBLE_LISTING_RIDES}",
        "wait_readings": DOUBLE_LISTING_RIDES,
    }
    with duckdb.connect(str(published_database(edge_case)), read_only=True) as db:
        dbt = {
            table: _scalar(db, f"SELECT count(*) FROM {TABLES[table].relation} WHERE {rows}")
            for table, rows in where.items()
        }
    silver = {
        table: _silver(spark, edge_case, table).where(rows).count() for table, rows in where.items()
    }
    assert (
        dbt
        == silver
        == {
            "wait_polls": 2,
            "complete_polls": 0,
            "ride_versions": 0,
            "wait_readings": 0,
        }
    )


def test_source_conflict_counts_a_null_as_a_value(spark: SparkSession) -> None:
    """More than one wait or open state is a conflict, NULL counting as a value.

    dbt compares ``coalesce(cast(wait_minutes as varchar), 'null')`` and
    ``coalesce(cast(is_open as integer), -1)`` across a reading's receipts. The
    fixture's conflicting waits hold no NULL, so hand-made rows pin the rule:
    each ride's reading (one source time) was received by complete polls a and b.
    """
    from pyspark.sql import functions as F

    receipts = spark.sql(
        """
        SELECT * FROM VALUES
          ('a', 1, 10, true), ('b', 1, 10, true),
          ('a', 2, NULL, true), ('b', 2, 10, true),
          ('a', 3, 10, NULL), ('b', 3, 10, false),
          ('a', 4, NULL, NULL), ('b', 4, NULL, NULL)
        AS receipts(cycle_id, ride_id, wait_minutes, is_open)
        """
    ).withColumns(
        {
            "park_id": F.lit(1),
            "observed_at": F.when(F.col("cycle_id") == "a", F.lit("2026-09-01 10:00:00"))
            .otherwise(F.lit("2026-09-01 10:05:00"))
            .cast("timestamp"),
            "source_updated_at": F.lit("2026-09-01 09:59:00").cast("timestamp"),
        }
    )
    # wait_polls' columns and types; those the rule does not read are NULL.
    wait_polls = receipts.select(
        *(
            (F.col(name) if name in receipts.columns else F.lit(None)).cast(kind).alias(name)
            for name, kind in TABLES["wait_polls"].silver_dtypes()
        )
    )
    # No ride history: every reading's ride_key is NULL, which this rule does not read.
    no_versions = spark.createDataFrame([], _schema("ride_versions"))
    complete_polls = wait_polls.select("cycle_id", "park_id").distinct()
    readings = build_wait_readings(wait_polls, complete_polls, no_versions)

    assert sorted(
        (row.ride_id, row.poll_count, row.source_conflict) for row in readings.collect()
    ) == [(1, 2, False), (2, 2, True), (3, 2, True), (4, 2, False)]


def test_check_never_holds_ride_key_unique(spark: SparkSession, tmp_path: Path) -> None:
    """``lakehouse check`` holds silver tables to their grain, but never ride_versions.

    dbt's ride versions can overlap, and two can start at one instant (part 3b's
    spec Section 4), so ride_key, the md5 of a version's ride, start and kind, may
    repeat: check only counts ride_versions' rows. A reading in two overlapping
    versions is repeated in wait_readings, and check reports that, as dbt's unique
    test on observation_key would.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path)
    lakehouse = Lakehouse(settings)
    twice = "('k1', 601, 701, TIMESTAMP '2026-09-01 10:00:00', false)"
    versions = spark.sql(
        f"SELECT * FROM VALUES {twice}, {twice} "
        "AS t(ride_key, park_id, ride_id, valid_from, is_retired)"
    )
    write_table(versions, lakehouse.silver("ride_versions"))
    reading = "(701, false, TIMESTAMP '2026-09-01 10:00:00')"
    readings = spark.sql(
        f"SELECT * FROM VALUES {reading}, {reading} "
        "AS t(ride_id, source_timestamp_missing, source_identity_at)"
    )
    write_table(readings, lakehouse.silver("wait_readings"))

    report = check(settings, spark)

    assert [(problem.table, problem.problem) for problem in report.problems] == [
        ("silver.wait_readings", "duplicate_keys")
    ]
    assert report.tables["silver.ride_versions"] == {"rows": 2, "duckdb_rows": 2}


@pytest.mark.integration
def test_demo_silver_matches_dbt(
    spark: SparkSession, tmp_path_factory: pytest.TempPathFactory
) -> None:
    """The smoke test: two days of two demo parks give dbt's rows in all six tables."""
    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("demo"), is_demo=True)
    generate_demo(settings, days=2, park_ids=(160, 64), ride_limit=8, end_at=DEMO_END)
    build_warehouse(settings)
    assert run_bronze(settings, spark, today=DEMO_END.date()).failures == []

    report = run_silver(settings, spark)

    database = published_database(settings)
    for table in TABLES:
        difference = assert_equivalent(settings.lakehouse_dir / "silver", database, table)
        assert difference.tied_groups == 0, table
        assert report.rows(table) > 0, table


def test_write_table_replaces_a_table_in_one_commit(spark: SparkSession, tmp_path: Path) -> None:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    path = tmp_path / "silver" / "numbers"
    write_table(spark.range(3), path)
    # A full refresh replaces the schema too, as a new silver column would.
    write_table(spark.range(2).withColumn("label", F.lit("new")), path)

    table = spark.read.format("delta").load(path.as_posix())
    assert sorted(tuple(row) for row in table.collect()) == [(0, "new"), (1, "new")]
    history = DeltaTable.forPath(spark, path.as_posix()).history().orderBy("version").collect()
    assert [(row.version, row.operation, row.operationParameters["mode"]) for row in history] == [
        (0, "WRITE", "Overwrite"),
        (1, "WRITE", "Overwrite"),
    ]


def test_write_table_repartitions_a_table_in_one_commit(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Part 3b's silver is not partitioned: the first full refresh of 3c splits it by day.

    The overwrite changes the table's layout and its schema in one commit, so a
    reader sees the old unpartitioned table or the new partitioned one.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    path = tmp_path / "silver" / "days"
    write_table(spark.range(3), path)
    first = F.lit("2026-09-01").cast("date")
    days = spark.range(4).withColumn("day", F.date_add(first, F.col("id").cast("int")))
    write_table(days, path, partition_by="day")

    table = DeltaTable.forPath(spark, path.as_posix())
    detail = table.detail().first()
    assert detail is not None
    assert list(detail["partitionColumns"]) == ["day"]
    assert table.toDF().count() == 4
    assert [row.version for row in table.history().collect()] == [1, 0]
    folders = sorted(folder.name for folder in path.iterdir() if folder.name.startswith("day="))
    assert folders == [f"day=2026-09-0{n}" for n in range(1, 5)]


def _silver(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    return spark.read.format("delta").load(Lakehouse(settings).silver(table).as_posix())


def _reordered(bronze: Mapping[str, DataFrame], *, descending: bool) -> dict[str, DataFrame]:
    """Each bronze table in one partition, in a random order or in its exact reverse.

    Each row draws its random key where it is read, before the rows meet in one
    partition, so both directions draw the same keys: any two tied rows come in one
    order ascending and in the other descending.
    """
    from pyspark.sql import functions as F

    key = F.col("_shuffle")
    order = key.desc() if descending else key.asc()
    return {
        name: frame.withColumn("_shuffle", F.rand(SHUFFLE_SEED))
        .repartition(1)
        .sortWithinPartitions(order)
        .drop("_shuffle")
        for name, frame in bronze.items()
    }


def _except_all(first: DataFrame, second: DataFrame) -> tuple[int, int]:
    """The rows of ``first`` missing from ``second``, and of ``second`` from ``first``."""
    return first.exceptAll(second).count(), second.exceptAll(first).count()


def _schema(table: str) -> str:
    """Silver ``table``'s columns and Spark types, as a DDL schema string."""
    return ", ".join(f"{column} {kind}" for column, kind in TABLES[table].silver_dtypes())


def _scalar(db: duckdb.DuckDBPyConnection, sql: str) -> int:
    row = db.execute(sql).fetchone()
    return 0 if row is None else int(row[0])
