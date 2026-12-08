"""Silver: dbt's staging and core tables, rebuilt from bronze by Spark.

Silver is the lakehouse's second layer: one cleaned row per real-world fact,
built from the rows bronze landed (spec Section 5). It mirrors dbt's staging and
core models exactly, so the two can be compared row for row (``equivalence``).
``run_silver`` builds six tables from bronze's, in this order, each from those
before it:

- ``parks``: one row per park, the catalogue's latest row with the owner's
  registry corrections (``stg_parks``)
- ``poll_log``: one row per poll, its latest log row (``stg_collection_log``)
- ``wait_polls``: one row per poll and ride, with local times and quality
  flags (``stg_wait_times``)
- ``complete_polls``: the polls whose rides all arrived, numbered per park
  (``int_complete_polls``)
- ``ride_versions``: each ride's history of names and lands, and the periods it
  was missing from the park's polls (the history part of ``dim_ride``; part
  3b's spec Section 4)
- ``wait_readings``: one row per value the source published for a ride, from
  the complete polls that received it, with the ride version it belongs to
  (``fact_wait_observation``)

Each builder returns a DataFrame, which is a *plan* for the table: Spark runs it
only when ``write_table`` saves it. De-duplication uses *window functions*: a
window splits the rows into groups (here, say, one poll and ride), and
``row_number()`` numbers each group's rows in a given order, so keeping row 1
keeps each group's first row, exactly as dbt's ``row_number() over (partition by
... order by ...) = 1``. Every order goes through ``rules.order_nulls_last``,
because Spark and DuckDB put NULLs in different places.

Where dbt's order can tie, DuckDB may keep either row, and Spark keeps whichever
reaches it first, which depends on how the rows happen to be stored. Part 3c's
incremental refresh reads fewer rows in another order, yet must keep exactly the
row a full refresh keeps, so silver ends such orders with tie-breakers of its own
(part 3c's spec Section 2, "Deterministic ties"): bronze's ``_source_file`` and
``_source_row``, the raw file a row came from and its position there, and, for
ride versions that start at one instant, their version number and raw values.
dbt's comparison accepts any row of a tied group, and its fixture starts no two
versions of a ride at one instant, so silver still matches dbt.

Every table is a full refresh: rebuilt from all of bronze, and written over the
previous version in one Delta commit, so a reader sees the old table or the new
one, never a mix. Three tables are *partitioned* (``PARTITIONS``): stored in one
folder per UTC day, ``poll_log`` and ``wait_polls`` by the day of
``observed_at``, ``wait_readings`` by that of its first receipt. A change that
names its days, as part 3c's refresh does, then rewrites only those folders.

Part 3c's incremental refresh (``refresh.py``) runs these same builders on just
the rows that can change, so it cannot drift from the full refresh: the halves
of ``build_complete_polls`` (``complete``, ``number_polls``), and
``build_wait_readings`` for some readings (``keys``).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse, _absolute
from ridequeues.lakehouse.rules import (
    LOCAL_COLUMNS,
    dbt_var,
    is_outlier,
    is_stale,
    is_unknown,
    local_fields,
    minutes_between,
    order_nulls_last,
    ts_key_text,
)
from ridequeues.lakehouse.sources import SOURCES, BronzeSource, arrow_to_spark

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession

LOGGER = logging.getLogger(__name__)

# The silver tables, in the order run_silver builds them: each from those before it.
TABLES = (
    "parks",
    "poll_log",
    "wait_polls",
    "complete_polls",
    "ride_versions",
    "wait_readings",
)
# The bronze tables silver is built from; the others stay in bronze for dbt (part 3b).
BRONZE_INPUTS = ("wait_times", "collection_log", "parks", "park_registry")
POLL = ("cycle_id", "park_id")
POLL_RIDE = (*POLL, "ride_id")
RIDE = ("park_id", "ride_id")
# What a ride version holds: dim_ride groups a ride's polls by these raw values.
VERSION_VALUES = ("ride_name", "land_id", "land_name", "is_demo")
# ride_versions' columns (part 3b's spec Section 4).
RIDE_VERSION_COLUMNS = (
    *RIDE,
    *VERSION_VALUES,
    "valid_from",
    "valid_to",
    "is_retired",
    "is_current",
    "ride_key",
)
# A reading: one value the source published for a ride, at its own time or, when
# it gave none, at the time it was received (fact_wait_observation's grain).
READING = ("ride_id", "source_timestamp_missing", "source_identity_at")
# Bronze's columns saying where a row came from, with their types: its raw file
# and its position there. Silver keeps them until a table has picked its rows, as
# the last tie-breakers of dbt's orders (part 3c's spec Section 2).
SOURCE_COLUMNS = {"_source_file": "string", "_source_row": "bigint"}
# The UTC day a partitioned table is split by (part 3c's spec Section 2): a poll's,
# from its observed_at, and a reading's, from its first receipt's.
POLL_DAY = "observed_date_utc"
RECEIPT_DAY = "first_receipt_date_utc"
PARTITIONS = {"poll_log": POLL_DAY, "wait_polls": POLL_DAY, "wait_readings": RECEIPT_DAY}
# stg_wait_times localizes the times of a park stg_parks does not know in UTC.
FALLBACK_ZONE = "UTC"
POLL_LOG_COLUMNS = (
    *POLL,
    "observed_at",
    "http_status",
    "ride_count",
    "duration_ms",
    "error",
    "is_demo",
)
# wait_readings' columns, in fact_wait_observation's order.
READING_COLUMNS = (
    "observation_key",
    "ride_key",
    "park_id",
    "ride_id",
    "ride_name",
    "land_id",
    "land_name",
    "source_updated_at",
    "source_identity_at",
    "source_timestamp_missing",
    "observed_at",
    "last_observed_at",
    "wait_minutes",
    "is_open",
    "poll_count",
    "source_conflict",
    "park_collision",
    "is_stale",
    "is_outlier",
    "is_unknown",
    "source_age_minutes",
    "local_date",
    "local_time",
    "observed_at_local",
    "day_of_week",
    "hour_of_day",
    "slot_index",
    "is_demo",
)


@dataclass(frozen=True)
class TableResult:
    """One silver table a run replaced."""

    table: str
    version: int  # the table version this run's commit made (0 for a new table)
    rows: int  # the rows the new version holds
    seconds: float


@dataclass
class SilverReport:
    """What one silver run wrote; the command turns it into the run record."""

    tables: list[TableResult] = field(default_factory=list)

    def rows(self, table: str) -> int:
        """The rows one silver table holds after this run."""
        for result in self.tables:
            if result.table == table:
                return result.rows
        raise KeyError(f"This silver run wrote no table {table!r}")


def run_silver(
    settings: Settings,
    spark: SparkSession,
    report: SilverReport | None = None,
    *,
    skip: Collection[str] = (),
    between_units: Callable[[TableResult], bool] | None = None,
    bronze: Mapping[str, DataFrame] | None = None,
    root: Path | None = None,
) -> SilverReport:
    """Rebuild the six silver tables from all of bronze: a full refresh.

    The tables are built in ``TABLES`` order. Each is written over its previous
    version in one Delta commit (split by day where ``PARTITIONS`` says), then
    read back, and the tables after it are built from what was written rather
    than from its plan. A DataFrame is only a plan, so ``wait_readings`` built
    from the plan of ``wait_polls`` would make Spark recompute ``wait_polls``
    from bronze once for each table that uses it.

    An error stops the run. The tables written before it keep their new
    versions and the others their old ones; the next run rebuilds all six
    anyway. Pass ``report`` to see those tables even when the run fails: each
    is added to it as soon as it is written. The caller holds the writer lock
    (``layout.writer_lock``).

    An isolated run's later child resumes where an earlier one stopped
    (``supervisor.py``): the tables in ``skip``, which an earlier child of the
    same run wrote, are read as they are instead of rebuilt. No bronze unit runs
    between them, so the tables still come from one state of bronze.
    ``between_units`` is called with each table's result once it is written, and
    returning True stops the run before the next table.

    The live check (``livecheck.py``) builds silver from exactly the raw files a
    warehouse version loaded: it passes ``bronze``, the bronze tables as
    ``read_bronze`` reads them with its ``files``, and ``root``, the folder its
    six tables go to instead of the lakehouse's ``silver/``.

    A run that reads bronze itself (no ``bronze``) *pins* it first (part 3c's
    spec Section 2): it reads each table of ``BRONZE_INPUTS`` at the version the
    table has as the run starts (``silver_state.pin``), so the six tables come
    from one state of bronze, and the state can say which. Building the
    lakehouse's own silver (no ``root``), the run that finishes the sixth table
    then records that state and publishes the release
    (``silver_state.record_full_refresh``); a run that stops earlier leaves both
    as they were.

    An incremental refresh stores its plan before it writes (``refresh.py``),
    naming the table versions it starts from. Any run that writes the
    lakehouse's own silver makes those stale, so it removes a stored plan before
    its first table: a refresh stopped part way is then finished by a full one.

    A pinned run's commits each record the fingerprint they ran under
    (``silver_state.tagged``). The run that finishes the sixth table records the
    state only when every table in ``skip`` was written under its own
    fingerprint: an earlier child that ran other code (edited in between) would
    make the six tables a mix of two versions' rows. Then it removes the state,
    so the next refresh is a full one, keeps the old release, and raises.
    """
    from ridequeues.lakehouse import silver_state  # silver_state imports this module

    unknown = sorted(set(skip) - set(TABLES))
    if unknown:
        raise ValueError(f"No silver table named {', '.join(unknown)}")
    lakehouse = Lakehouse(settings)
    report = SilverReport() if report is None else report

    def path_of(table: str) -> Path:
        return lakehouse.silver(table) if root is None else root / table

    def replace(table: str, frame: DataFrame) -> DataFrame:
        """Write ``table``, add it to the report, and return it as written."""
        path = path_of(table)
        started = time.monotonic()
        write_table(frame, path, PARTITIONS.get(table))
        version, rows = _last_write(spark, path)
        seconds = round(time.monotonic() - started, 3)
        LOGGER.info("Silver %s: %d rows in %.1f s (version %d)", table, rows, seconds, version)
        report.tables.append(TableResult(table, version, rows, seconds))
        return spark.read.format("delta").load(_absolute(str(path)))

    pinned = None
    if bronze is None:
        pinned = silver_state.pin(settings, spark)
        bronze = read_bronze(spark, settings, versions=pinned.versions)
    if root is None:
        lakehouse.silver_plan.unlink(missing_ok=True)
    written: dict[str, DataFrame] = {}
    builders: dict[str, Callable[[], DataFrame]] = {
        "parks": lambda: build_parks(bronze),
        "poll_log": lambda: build_poll_log(bronze),
        "wait_polls": lambda: build_wait_polls(bronze, written["parks"], settings),
        "complete_polls": lambda: build_complete_polls(written["poll_log"], written["wait_polls"]),
        "ride_versions": lambda: build_ride_versions(
            written["wait_polls"], written["complete_polls"]
        ),
        "wait_readings": lambda: build_wait_readings(
            written["wait_polls"], written["complete_polls"], written["ride_versions"]
        ),
    }
    assert tuple(builders) == TABLES
    fingerprint = None if pinned is None else silver_state.fingerprint(pinned.inputs)
    with nullcontext() if fingerprint is None else silver_state.tagged(spark, fingerprint):
        for table, build in builders.items():
            if table in skip:
                written[table] = spark.read.format("delta").load(_absolute(str(path_of(table))))
                continue
            written[table] = replace(table, build())
            if between_units is not None and between_units(report.tables[-1]):
                break
    if pinned is not None and root is None and len(written) == len(TABLES):
        mixed = [
            table
            for table in TABLES
            if table in skip and silver_state.written_under(spark, path_of(table)) != fingerprint
        ]
        if mixed:
            lakehouse.silver_state.unlink(missing_ok=True)
            raise RuntimeError(
                f"Silver {', '.join(mixed)} were written under another fingerprint than this "
                "run's (the code or a setting changed while the run went on), so silver's six "
                "tables would mix two versions' rows. No state was recorded, and the next "
                "refresh is a full one"
            )
        silver_state.record_full_refresh(settings, spark, pinned)
    return report


def read_bronze(
    spark: SparkSession,
    settings: Settings,
    files: DataFrame | None = None,
    *,
    versions: Mapping[str, int] | None = None,
) -> dict[str, DataFrame]:
    """Every bronze table by name: the raw contract's columns, then ``SOURCE_COLUMNS``.

    Bronze's own columns say where a row came from; silver, like dbt, builds its
    tables from the collector's. It keeps only ``_source_file`` and
    ``_source_row``, the raw file a row came from and its position in it, as the
    last tie-breakers of dbt's orders; each builder drops them once it has picked
    its rows. Bronze stores ``_source_row`` only when Spark gives each row's
    position (``bronze.file_counts``), as Spark 4.2 does; without it the column
    reads as NULL, and rows of one file still tie. A table bronze has not
    created, because no file of its dataset has landed yet (a park registry
    nobody has edited, say), reads as empty, as dbt reads the empty raw table
    that ``initialize_optional_raw`` prepares.

    ``files`` (``dataset``, ``_source_file``) keeps only the rows of those raw
    files: a *semi-join*, which keeps each bronze row whose file is listed, once,
    and adds no column. The live check reads bronze this way.

    ``versions`` reads each table it names as one commit left it: Delta's
    ``versionAsOf``, called *time travel*. Without it a table is read at its
    latest version each time a query on it runs, and silver writes its six
    tables with six queries, one after another.
    """
    from pyspark.sql import functions as F

    lakehouse = Lakehouse(settings)
    tables: dict[str, DataFrame] = {}
    for name, source in SOURCES.items():
        path = lakehouse.bronze(name)
        if (path / "_delta_log").is_dir():
            reader = spark.read.format("delta")
            if versions is not None and name in versions:
                reader = reader.option("versionAsOf", versions[name])
            table = reader.load(_absolute(str(path)))
            if files is not None:
                listed = files.where(F.col("dataset") == source.dataset).select("_source_file")
                table = table.join(listed, "_source_file", "left_semi")
        else:
            table = spark.createDataFrame([], arrow_to_spark(source.schema))
        tables[name] = bronze_columns(table, source)
    return tables


def bronze_columns(table: DataFrame, source: BronzeSource) -> DataFrame:
    """Bronze rows as silver reads them: the contract's columns, then ``SOURCE_COLUMNS``.

    A ``SOURCE_COLUMNS`` column bronze does not store reads as NULL (``read_bronze``).
    """
    from pyspark.sql import functions as F

    missing = {
        column: F.lit(None).cast(kind)
        for column, kind in SOURCE_COLUMNS.items()
        if column not in table.columns
    }
    if missing:
        table = table.withColumns(missing)
    return table.select(*source.schema.names, *SOURCE_COLUMNS)


def build_parks(bronze: Mapping[str, DataFrame]) -> DataFrame:
    """One row per park, as ``stg_parks`` builds it with ``stg_park_registry``.

    Each park's latest catalogue row (``observed_at desc, name``) is joined to
    its latest registry row (``observed_at desc, display_name``) with a full
    outer join, which keeps a park that either side knows. The registry holds
    the owner's corrections, so it wins column by column wherever it has a
    value; ``operator_id`` comes from the catalogue only. Without registry
    values a park is enabled and available and has no geography flags (``[]``).
    Two rows of one park at one time with one name tie in dbt's order; silver
    keeps the one from the first raw file by path, and the first row in it.
    """
    from pyspark.sql import functions as F

    def p(column: str) -> Column:  # the catalogue's column
        return F.col(f"p.{column}")

    def r(column: str) -> Column:  # the registry's column
        return F.col(f"r.{column}")

    def corrected(registry_column: str, catalogue_column: str, name: str) -> Column:
        return F.coalesce(r(registry_column), p(catalogue_column)).alias(name)

    catalogue = _first(bronze["parks"], ("park_id",), "-observed_at", "name", *SOURCE_COLUMNS)
    registry = _first(
        bronze["park_registry"], ("park_id",), "-observed_at", "display_name", *SOURCE_COLUMNS
    )
    same_park = p("park_id") == r("park_id")
    joined = catalogue.alias("p").join(registry.alias("r"), same_park, "full_outer")
    return joined.select(
        corrected("park_id", "park_id", "park_id"),
        corrected("display_name", "name", "park_name"),
        corrected("operator", "operator", "operator"),
        p("operator_id").alias("operator_id"),
        corrected("country", "country", "country"),
        corrected("continent", "continent", "continent"),
        corrected("lat", "lat", "lat"),
        corrected("lon", "lon", "lon"),
        corrected("timezone", "timezone", "timezone"),
        corrected("observed_at", "observed_at", "observed_at"),
        corrected("is_demo", "is_demo", "is_demo"),
        F.coalesce(r("enabled"), F.lit(True)).alias("is_enabled"),
        F.coalesce(r("available"), F.lit(True)).alias("is_available"),
        corrected("source_name", "name", "source_name"),
        corrected("source_lat", "lat", "source_lat"),
        corrected("source_lon", "lon", "source_lon"),
        corrected("source_timezone", "timezone", "source_timezone"),
        F.coalesce(r("geography_flags_json"), F.lit("[]")).alias("geography_flags_json"),
        r("park_id").isNotNull().alias("has_registry_entry"),
    )


def build_poll_log(bronze: Mapping[str, DataFrame]) -> DataFrame:
    """One row per poll (cycle and park): its latest log row, as ``stg_collection_log``.

    dbt orders a poll's log rows by ``observed_at desc`` alone, so two rows of
    one poll at the same time tie and DuckDB may keep either (spec Section 5,
    "Orderings dbt leaves open"); the comparison allows for such groups. Silver
    keeps the one from the first raw file by path, and the first row in it, so
    it keeps the same row whatever order bronze's rows come in. ``observed_date_utc``,
    the UTC day of ``observed_at``, is the day the table is partitioned by.
    """
    from pyspark.sql import functions as F

    latest = _first(bronze["collection_log"], POLL, "-observed_at", *SOURCE_COLUMNS)
    return latest.select(*POLL_LOG_COLUMNS, F.to_date("observed_at").alias(POLL_DAY))


def build_wait_polls(
    bronze: Mapping[str, DataFrame], parks: DataFrame, settings: Settings
) -> DataFrame:
    """One row per poll and ride, as ``stg_wait_times`` builds it.

    A payload can list a ride twice and a file can land twice, so each poll and
    ride keeps its first raw row by ``observed_at``, ``source_updated_at desc``,
    ``ride_name``, and ``raw_row_count`` counts every raw row it had, replays
    included. Two listings with one time and name tie in dbt's order; silver
    keeps the one from the first raw file by path, and the first row in it.
    Local fields use the park's time zone from ``parks`` (built by
    ``build_parks``), or UTC for a park it lacks. ``is_stale`` uses
    ``settings.stale_after_minutes``, which the warehouse passes to dbt, and
    ``is_outlier`` dbt's ``max_wait_minutes`` from ``dbt_project.yml``.
    ``observed_date_utc``, the UTC day of ``observed_at``, is the day the table
    is partitioned by.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # count(lit(1)) counts rows; count(column) would skip a NULL (rule 7).
    every_row = F.count(F.lit(1)).over(Window.partitionBy(*POLL_RIDE))
    counted = bronze["wait_times"].withColumn("raw_row_count", every_row)
    order = ("observed_at", "-source_updated_at", "ride_name", *SOURCE_COLUMNS)
    first = _first(counted, POLL_RIDE, *order)
    zones = parks.select("park_id", F.col("timezone").alias("_park_timezone"))
    zone = F.coalesce(F.col("_park_timezone"), F.lit(FALLBACK_ZONE))
    localized = local_fields(first.join(zones, "park_id", "left"), "observed_at", zone)
    age = minutes_between("source_updated_at", "observed_at")
    return localized.select(
        *POLL_RIDE,
        "ride_name",
        "land_id",
        "land_name",
        "observed_at",
        "source_updated_at",
        "wait_minutes",
        "is_open",
        "is_demo",
        "raw_row_count",
        age.alias("source_age_minutes"),
        *LOCAL_COLUMNS,
        is_stale(age, settings.stale_after_minutes).alias("is_stale"),
        is_outlier("wait_minutes", dbt_var("max_wait_minutes")).alias("is_outlier"),
        is_unknown("wait_minutes", "is_open", "source_updated_at").alias("is_unknown"),
        F.to_date("observed_at").alias(POLL_DAY),
    )


def build_complete_polls(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    """The polls whose rides all arrived, numbered per park, as ``int_complete_polls``.

    A poll is complete when it succeeded (HTTP 200, no error) and its log's
    ``ride_count`` equals the rows ``wait_polls`` has for it. Those are distinct
    rides, not raw rows: a replayed file leaves its poll complete, while a ride
    listed twice in one payload makes it incomplete, because the collector logs
    every listing. A poll without wait times has 0 rides (``coalesce``). A NULL
    ``ride_count`` or ``http_status`` makes the test NULL, and ``where`` drops
    the row, in Spark as in DuckDB.

    ``poll_sequence`` numbers each park's complete polls by ``observed_at``,
    then ``cycle_id``, NULLs last (rule 1). The filter comes first, as in dbt's
    SQL, where WHERE runs before window functions, so incomplete polls take no
    number. Part 3c's refresh runs the two halves apart (``complete`` and
    ``number_polls``): the test for the polls it recomputes, then the numbers
    over the whole table.
    """
    return number_polls(complete(poll_log, wait_polls))


def complete(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame:
    """The ``poll_log`` rows of the complete polls (``build_complete_polls``), unnumbered.

    A poll's test reads only its own rows of both tables, so the rows of some
    polls give exactly those polls' answers.
    """
    from pyspark.sql import functions as F

    # count(lit(1)) counts rows; count(column) would skip a NULL (rule 7).
    rides = wait_polls.groupBy(*POLL).agg(F.count(F.lit(1)).alias("_rides"))
    # Joining on column names is SQL's USING: a NULL key matches nothing, as in dbt.
    logged = poll_log.join(rides, list(POLL), "left")
    passed = logged.where(
        (F.col("http_status") == 200)
        & F.col("error").isNull()
        & (F.col("ride_count") == F.coalesce(F.col("_rides"), F.lit(0)))
    )
    return passed.select(*POLL_LOG_COLUMNS)


def number_polls(complete_polls: DataFrame) -> DataFrame:
    """Complete polls with their ``poll_sequence``: numbered per park by time, then cycle.

    One poll is one row of ``poll_log``, so no two of a park's polls share both
    ``observed_at`` and ``cycle_id``, and the numbers never depend on row order.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    by_time = Window.partitionBy("park_id").orderBy(*order_nulls_last("observed_at", "cycle_id"))
    # Spark's row_number() is an INT and DuckDB's a BIGINT: silver keeps dbt's type.
    sequence = F.row_number().over(by_time).cast("bigint")
    return complete_polls.select(*POLL_LOG_COLUMNS, sequence.alias("poll_sequence"))


def build_ride_versions(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame:
    """Each ride's history: the history part of ``dim_ride``, rule for rule.

    A *version* is a stretch of a park's consecutive complete polls in which a
    ride kept one name and land, from ``valid_from`` until ``valid_to`` (NULL
    while it lasts); a *retired* row is a stretch in which the ride was missing.
    Keeping every past version with its period, instead of overwriting the
    current one, is what warehouses call a type 2 slowly changing dimension
    (SCD2). The rules (part 3b's spec Section 4, from ``dim_ride.sql``):

    a. A version starts at a ride's first complete poll, after a complete poll
       of its park it missed (``poll_sequence`` not the previous one's + 1), or
       when its name, ``coalesce(land_name, '')`` or ``coalesce(land_id, -1)``
       differs from the previous poll's. SQL's ``<>`` is NULL when a side is,
       and NULL starts nothing, so a NULL name never starts a version (a
       null-safe comparison would).
    b. A ride's polls group by version and the *raw* name, land and
       ``is_demo``, so NULL and '' in one version are two rows, which overlap.
    c. ``valid_from`` is the group's first ``wait_polls.observed_at``;
       ``valid_to`` is the poll log's time (``complete_polls.observed_at``) of
       the park's next complete poll after the group's last. A NULL log time
       there leaves the version current.
    d. A retired row follows a version that has a ``valid_to`` before the ride's
       next version starts (or with no next version), from that ``valid_to``
       to the next start; it keeps the version's name, land and ``is_demo``.
    e. ``is_current`` is ``valid_to IS NULL``, retired rows included.
    f. ``ride_key`` is the md5 of park, ride, ``valid_from`` and ``is_retired``
       as text; times are written as DuckDB writes them (``ts_key_text``).
    g. Every order puts NULLs last, ``lag`` and ``lead`` included; the running
       sum that numbers versions grows row by row, as in DuckDB.

    ``lead(valid_from)`` orders a ride's groups by their start alone, so when
    two start at one instant dbt's choice is arbitrary, and it decides the
    retired rows. Silver orders such groups by version, then name, land id,
    land name and ``is_demo``, NULLs last, so every refresh makes the same
    choice (part 3c's spec Section 2). ``ride_key`` is never unique by rule.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # A ride's appearances: its rows in complete polls, with the poll's number.
    # Joining on column names is SQL's USING: a NULL key matches nothing.
    numbered = complete_polls.select(*POLL, "poll_sequence")
    appearances = wait_polls.join(numbered, list(POLL), "inner")
    by_poll = Window.partitionBy(*RIDE).orderBy(*order_nulls_last("poll_sequence"))
    land_name = F.coalesce(F.col("land_name"), F.lit(""))
    land_id = F.coalesce(F.col("land_id"), F.lit(-1))
    previous = appearances.withColumns(
        {
            "_previous_sequence": F.lag("poll_sequence").over(by_poll),
            "_previous_name": F.lag("ride_name").over(by_poll),
            "_previous_land_name": F.lag(land_name).over(by_poll),
            "_previous_land_id": F.lag(land_id).over(by_poll),
        }
    )
    starts = (
        F.col("_previous_sequence").isNull()
        | (F.col("poll_sequence") != F.col("_previous_sequence") + 1)
        | (F.col("ride_name") != F.col("_previous_name"))
        | (land_name != F.col("_previous_land_name"))
        | (land_id != F.col("_previous_land_id"))
    )
    # when() treats a NULL test as false, as SQL's CASE does (rule a). A window
    # with an order sums from the first row to the current one: the version
    # number so far.
    labeled = previous.withColumn("_version", F.sum(F.when(starts, 1).otherwise(0)).over(by_poll))
    groups = labeled.groupBy(*RIDE, *VERSION_VALUES, "_version").agg(
        F.min("observed_at").alias("valid_from"),
        F.max("poll_sequence").alias("_last_sequence"),
    )
    following = complete_polls.select(
        F.col("park_id").alias("_next_park_id"),
        F.col("poll_sequence").alias("_next_sequence"),
        F.col("observed_at").alias("valid_to"),
    )
    after_last = (F.col("_next_park_id") == F.col("park_id")) & (
        F.col("_next_sequence") == F.col("_last_sequence") + 1
    )
    # dbt orders by valid_from alone; the version and raw values break its ties.
    by_start = Window.partitionBy(*RIDE).orderBy(
        *order_nulls_last("valid_from", "_version", *VERSION_VALUES)
    )
    active = groups.join(following, after_last, "left").withColumn(
        "_next_start", F.lead("valid_from").over(by_start)
    )
    versions = active.select(
        *RIDE, *VERSION_VALUES, "valid_from", "valid_to", F.lit(False).alias("is_retired")
    )
    ends_before_next = F.col("valid_to").isNotNull() & (
        F.col("_next_start").isNull() | (F.col("valid_to") < F.col("_next_start"))
    )
    retired = active.where(ends_before_next).select(
        *RIDE,
        *VERSION_VALUES,
        F.col("valid_to").alias("valid_from"),
        F.col("_next_start").alias("valid_to"),
        F.lit(True).alias("is_retired"),
    )
    key = F.md5(
        F.concat(
            F.col("park_id").cast("string"),
            F.lit(":"),
            F.col("ride_id").cast("string"),
            F.lit(":"),
            ts_key_text("valid_from"),
            F.lit(":"),
            F.col("is_retired").cast("string"),  # 'true' or 'false', as in DuckDB
        )
    )
    history = versions.unionByName(retired).withColumns(
        {"is_current": F.col("valid_to").isNull(), "ride_key": key}
    )
    return history.select(*RIDE_VERSION_COLUMNS)


def with_reading(wait_polls: DataFrame) -> DataFrame:
    """``wait_polls`` rows with the reading they received: ``READING``'s last two columns.

    A reading is identified by the source's time or, when it gave none, by the
    time it was received, and ``source_timestamp_missing`` keeps the two apart.
    """
    from pyspark.sql import functions as F

    return wait_polls.withColumns(
        {
            "source_identity_at": F.coalesce("source_updated_at", "observed_at"),
            "source_timestamp_missing": F.col("source_updated_at").isNull(),
        }
    )


def build_wait_readings(
    wait_polls: DataFrame,
    complete_polls: DataFrame,
    ride_versions: DataFrame,
    *,
    keys: DataFrame | None = None,
) -> DataFrame:
    """One row per reading, as ``fact_wait_observation`` builds it.

    A *reading* is one value the source published for a ride, identified by the
    source's own time (``source_updated_at``) or, when it gave none, by the time
    it was received (``observed_at``); ``source_timestamp_missing`` keeps the two
    kinds apart. Consecutive polls often receive the same reading, so it is
    built from the rows of complete polls only, and keeps its first receipt by
    ``observed_at``, ``cycle_id``, ``park_id`` (NULLs last), with, over all its
    receipts:

    - ``poll_count``: the complete polls that received it; an exact replay is
      still one poll, so it adds nothing
    - ``last_observed_at``: its latest receipt
    - ``park_collision``: received from more than one park (one ride id used in
      two parks)
    - ``source_conflict``: more than one wait, or more than one open state, with
      NULL counting as a value of its own
    - ``observation_key``: the ``md5`` of the ride id and the reading's time as
      DuckDB writes it (rule 3), or ``receipt:`` and the receipt time when the
      source gave no time

    ``ride_key`` is the ride version the reading belongs to, from
    ``ride_versions`` (built by ``build_ride_versions``) with dbt's join: the
    version of the ride in the first receipt's park whose ``[valid_from,
    valid_to)`` holds the first receipt's ``observed_at``, retired rows aside.
    It is a plain left join, as dbt's: where dbt's versions overlap, a reading
    is held once for each version (``lakehouse check`` reports that, as dbt's
    unique test on ``observation_key`` would), and where none holds it, its
    ``ride_key`` is NULL.

    ``first_receipt_date_utc``, the UTC day of the first receipt's
    ``observed_at``, is the day the table is partitioned by: a reading whose
    first receipt changes moves to that receipt's day.

    ``keys`` (``READING``'s columns) builds only those readings, which part 3c's
    refresh recomputes: ``wait_polls`` must then hold every receipt of each, and
    a NULL in a key matches a NULL, as rows of one reading are grouped.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    keyed = with_reading(wait_polls)
    if keys is not None:
        keyed = semi_join(keyed, keys, READING)
    # An inner join keeps the rows of complete polls; complete_polls has one row
    # per poll, so it repeats none.
    readings = keyed.join(complete_polls.select(*POLL), list(POLL), "inner")
    reading = Window.partitionBy(*READING)
    first_receipt = reading.orderBy(*order_nulls_last("observed_at", "cycle_id", "park_id"))

    def differs(value: Column) -> Column:
        """Whether the reading's receipts hold more than one ``value``, as dbt asks it."""
        return F.min(value).over(reading) != F.max(value).over(reading)

    # dbt compares each reading's smallest and largest value; its coalesce turns
    # NULL into a value of its own, so a NULL wait and a wait of 10 conflict.
    wait = F.coalesce(F.col("wait_minutes").cast("string"), F.lit("null"))
    opened = F.coalesce(F.col("is_open").cast("int"), F.lit(-1))
    ranked = readings.withColumns(
        {
            "_receipt": F.row_number().over(first_receipt),
            # count(lit(1)) counts rows; count(column) would skip a NULL (rule 7).
            "poll_count": F.count(F.lit(1)).over(reading),
            "last_observed_at": F.max("observed_at").over(reading),
            "park_collision": differs(F.col("park_id")),
            "source_conflict": differs(wait) | differs(opened),
        }
    )
    source_text = F.coalesce(
        ts_key_text("source_updated_at"),
        F.concat(F.lit("receipt:"), ts_key_text("observed_at")),
    )
    key = F.md5(F.concat(F.col("ride_id").cast("string"), F.lit(":"), source_text))
    first = ranked.where(F.col("_receipt") == 1).withColumn("observation_key", key)
    # dbt tests "not d.is_retired" in the join's ON, which in a left join is the
    # same as leaving retired rows out of the right side first.
    versions = ride_versions.where(~F.col("is_retired")).select(
        F.col("park_id").alias("_version_park_id"),
        F.col("ride_id").alias("_version_ride_id"),
        F.col("valid_from").alias("_valid_from"),
        F.col("valid_to").alias("_valid_to"),
        "ride_key",
    )
    holds = (
        (F.col("_version_park_id") == F.col("park_id"))
        & (F.col("_version_ride_id") == F.col("ride_id"))
        & (F.col("observed_at") >= F.col("_valid_from"))
        & (F.col("_valid_to").isNull() | (F.col("observed_at") < F.col("_valid_to")))
    )
    day = F.to_date("observed_at").alias(RECEIPT_DAY)
    return first.join(versions, holds, "left").select(*READING_COLUMNS, day)


def write_table(frame: DataFrame, path: Path, partition_by: str | None = None) -> None:
    """Replace the Delta table at ``path`` with ``frame``, in one commit.

    ``overwrite`` writes the new data files, then one commit to the table's
    transaction log adds them and removes the old ones, so a reader sees the
    old table or the new one, never a mix. ``overwriteSchema`` lets a refresh
    change the columns too (a new silver column, say), and the layout:
    ``partition_by`` names a column whose every value gets a folder of its own,
    such as ``observed_date_utc=2026-09-01``, so part 3b's unpartitioned silver
    is split by day in the first full refresh of 3c. The old files stay on
    disk, for time travel, until ``VACUUM`` deletes them.
    """
    writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by is not None:
        writer = writer.partitionBy(partition_by)
    writer.save(_absolute(str(path)))


def semi_join(
    frame: DataFrame, keys: DataFrame, columns: Sequence[str], *, anti: bool = False
) -> DataFrame:
    """The rows of ``frame`` whose ``columns`` equal those of a row of ``keys``.

    A *semi-join* keeps each row at most once and adds no column; with ``anti``,
    an *anti-join*, it keeps the rows that match no key instead. Unlike a join on
    column names, a NULL matches a NULL here (``eqNullSafe``, SQL's ``<=>``), as
    window functions put NULLs in one group: a poll with no ``cycle_id`` is one
    group of rows, and one key.
    """
    from pyspark.sql import functions as F

    match = [F.col(f"_rows.{column}").eqNullSafe(F.col(f"_keys.{column}")) for column in columns]
    how = "left_anti" if anti else "left_semi"
    return frame.alias("_rows").join(keys.alias("_keys"), match, how)


def _first(frame: DataFrame, keys: Sequence[str], *order: str) -> DataFrame:
    """Each group's first row in ``order``: dbt's ``row_number() over (...) = 1``.

    ``order`` takes ``order_nulls_last`` specs, such as ``"-observed_at"``.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy(*keys).orderBy(*order_nulls_last(*order))
    numbered = frame.withColumn("_row", F.row_number().over(window))
    return numbered.where(F.col("_row") == 1).drop("_row")


def _last_write(spark: SparkSession, path: Path) -> tuple[int, int]:
    """The version a table's latest commit made, and the rows that commit wrote.

    Every Delta commit records what it did in the table's transaction log, which
    ``DESCRIBE HISTORY`` shows. A write records ``numOutputRows``, the rows it
    wrote (``0`` for an empty frame), so after an overwrite it is the number of
    rows in the table.
    """
    from delta.tables import DeltaTable

    commit = DeltaTable.forPath(spark, _absolute(str(path))).history(1).first()
    if commit is None:
        raise RuntimeError(f"The Delta table at {path} has no commit")
    return int(commit["version"]), int(commit["operationMetrics"]["numOutputRows"])
