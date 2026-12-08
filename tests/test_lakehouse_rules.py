"""The rules silver follows to give exactly dbt's DuckDB results (spec Section 5).

A straight translation of dbt's SQL into Spark differs from DuckDB in about a
dozen small ways: where NULLs sort, how the time between two instants is
counted, how a timestamp becomes text, which weekday is day 1, which time-zone
names are accepted. Each test here pins one rule on a small hand-made DataFrame
(chispa compares the columns); ``test_lakehouse_silver.py`` then compares whole
silver tables with dbt's on the edge-case dataset. The ride-history rules of part
3b's spec Section 4 (how ``dim_ride`` versions a ride) are pinned the same way,
on hand-made polls of one park.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pytest

from ridequeues.lakehouse.equivalence import TABLES
from ridequeues.lakehouse.rules import (
    LOCAL_COLUMNS,
    dbt_var,
    is_outlier,
    is_stale,
    is_unknown,
    iso_offset_suffix,
    local_fields,
    minutes_between,
    order_nulls_last,
    ts_key_text,
)
from ridequeues.lakehouse.silver import build_ride_versions

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

# Zones Java reads as a fixed offset, and DuckDB refuses or (UTC+05:30) misreads.
OFFSET_ZONES = ("+05:30", "-04:00", "Z", "UT", "GMT+5", "UT+05:30", "UTC+05:30")
REGION_ZONES = ("UTC", "GMT", "Etc/GMT+5", "Asia/Kolkata", "EST5EDT")
# The day of the ride-history tests' polls, all of park 1.
HISTORY_DAY = "2026-09-01"
# dim_ride's ride_key, as dim_ride.sql writes it, over one row of these columns.
DBT_RIDE_KEY = (
    "SELECT md5(cast(park_id as varchar)||':'||cast(ride_id as varchar)||':'||"
    "cast(valid_from as varchar)||':'||cast(is_retired as varchar)) "
    "FROM (SELECT 1::BIGINT AS park_id, 30::BIGINT AS ride_id, "
    "?::TIMESTAMPTZ AS valid_from, ?::BOOLEAN AS is_retired)"
)


def _assert_columns(frame: DataFrame, *columns: str) -> None:
    """Each named column equals its ``expected_<name>`` column, row by row."""
    from chispa import assert_column_equality

    for column in columns:
        assert_column_equality(frame, column, f"expected_{column}")


def _values(frame: DataFrame, column: str) -> list[Any]:
    return [row[column] for row in frame.collect()]


@pytest.mark.spark
def test_order_nulls_last_sorts_nulls_last_both_ways(spark: SparkSession) -> None:
    frame = spark.sql("SELECT * FROM VALUES (1, 'b'), (NULL, 'B'), (3, NULL), (2, 'a') AS t(n, s)")

    assert _values(frame.orderBy(*order_nulls_last("n")), "n") == [1, 2, 3, None]
    assert _values(frame.orderBy(*order_nulls_last("-n")), "n") == [3, 2, 1, None]
    # Strings sort by their bytes (rule 10), so upper case comes before lower case.
    assert _values(frame.orderBy(*order_nulls_last("s")), "s") == ["B", "a", "b", None]
    assert _values(frame.orderBy(*order_nulls_last("-s")), "s") == ["b", "a", "B", None]
    # Without the helper, Spark sorts NULL first when ascending; DuckDB never does.
    assert _values(frame.orderBy("n"), "n")[0] is None
    for spec in ("", "-"):
        with pytest.raises(ValueError, match="column"):
            order_nulls_last(spec)


@pytest.mark.spark
def test_minutes_between_counts_second_boundaries_as_a_double(spark: SparkSession) -> None:
    # 0.2 s apart across a second boundary: DuckDB's datediff('second') counts 1,
    # where Spark's timestampdiff would count the elapsed 0 seconds.
    frame = spark.sql(
        "SELECT TIMESTAMP '2026-09-09 10:00:00.9' AS a, TIMESTAMP '2026-09-09 10:00:01.1' AS b, "
        "CAST(NULL AS TIMESTAMP) AS missing"
    )
    result = frame.select(
        minutes_between("a", "b").alias("forward"),
        minutes_between("b", "a").alias("backward"),
        minutes_between("missing", "b").alias("unknown"),
    )

    assert result.dtypes == [("forward", "double"), ("backward", "double"), ("unknown", "double")]
    row = result.first()
    assert row is not None
    assert row.asDict() == {"forward": 1 / 60, "backward": -1 / 60, "unknown": None}


@pytest.mark.spark
def test_stale_means_old_far_ahead_or_unknown(spark: SparkSession) -> None:
    """Stale above 20 minutes old or more than 5 minutes ahead; no source time is stale."""
    frame = spark.sql(
        """
        SELECT * FROM VALUES
          (TIMESTAMP '2026-09-01 10:20:00', TIMESTAMP '2026-09-01 10:00:00', false), -- 1,200 s old
          (TIMESTAMP '2026-09-01 10:20:01', TIMESTAMP '2026-09-01 10:00:00', true),  -- 1,201 s old
          (TIMESTAMP '2026-09-01 10:00:00', TIMESTAMP '2026-09-01 10:05:00', false), -- 300 s ahead
          (TIMESTAMP '2026-09-01 10:00:00', TIMESTAMP '2026-09-01 10:05:01', true),  -- 301 s ahead
          (TIMESTAMP '2026-09-01 10:00:00', NULL, true)                              -- no source
        AS t(observed, source, expected_is_stale)
        """
    )
    age = minutes_between("source", "observed")

    _assert_columns(frame.withColumn("is_stale", is_stale(age, 20)), "is_stale")


@pytest.mark.spark
def test_outlier_and_unknown_flags(spark: SparkSession) -> None:
    """An outlier is outside 0 to max_wait_minutes (never NULL); unknown lacks any value."""
    frame = spark.sql(
        """
        SELECT * FROM VALUES
          (-1, true, TIMESTAMP '2026-09-01 10:00:00', true, false),
          (0, false, TIMESTAMP '2026-09-01 10:00:00', false, false),
          (600, true, TIMESTAMP '2026-09-01 10:00:00', false, false),
          (601, true, TIMESTAMP '2026-09-01 10:00:00', true, false),
          (NULL, true, TIMESTAMP '2026-09-01 10:00:00', false, true),
          (5, NULL, TIMESTAMP '2026-09-01 10:00:00', false, true),
          (5, true, NULL, false, true)
        AS t(wait, opened, source, expected_is_outlier, expected_is_unknown)
        """
    )
    result = frame.withColumns(
        {
            "is_outlier": is_outlier("wait", 600),
            "is_unknown": is_unknown("wait", "opened", "source"),
        }
    )

    _assert_columns(result, "is_outlier", "is_unknown")


@pytest.mark.spark
def test_key_text_is_duckdbs_text_of_a_utc_timestamp(spark: SparkSession) -> None:
    """Trailing zeros of the fraction are trimmed and '+00' added, as DuckDB writes it."""
    times = {
        "2026-09-09 10:00:00": "2026-09-09 10:00:00+00",
        "2026-09-09 10:00:00.5": "2026-09-09 10:00:00.5+00",
        "2026-09-09 10:00:00.120000": "2026-09-09 10:00:00.12+00",
        "2026-09-09 10:00:00.000001": "2026-09-09 10:00:00.000001+00",
    }
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        duckdb_text = {
            time: db.execute(f"SELECT CAST(TIMESTAMPTZ '{time}+00' AS VARCHAR)").fetchall()[0][0]
            for time in times
        }
    assert duckdb_text == times
    values = ", ".join(f"(TIMESTAMP '{time}', '{text}')" for time, text in times.items())
    frame = spark.sql(f"SELECT * FROM VALUES {values}, (NULL, NULL) AS t(ts, expected_key_text)")

    _assert_columns(frame.withColumn("key_text", ts_key_text("ts")), "key_text")


@pytest.mark.spark
def test_offset_suffix_keeps_the_sign_and_the_minutes(spark: SparkSession) -> None:
    frame = spark.sql(
        """
        SELECT * FROM VALUES (0, '+00:00'), (-240, '-04:00'), (330, '+05:30'), (345, '+05:45'),
                             (-570, '-09:30'), (NULL, NULL)
        AS t(minutes, expected_suffix)
        """
    )

    _assert_columns(frame.withColumn("suffix", iso_offset_suffix("minutes")), "suffix")


@pytest.mark.spark
def test_local_fields_derive_from_one_local_value(spark: SparkSession) -> None:
    """Every local field comes from the local wall time, never from another local field."""
    frame = spark.sql(
        """
        SELECT * FROM VALUES
          -- Sunday 2026-09-13 is ISO day 7 (Spark's dayofweek would say 1).
          (TIMESTAMP '2026-09-13 12:00:00', 'UTC',
           '12:00:00.000000', '2026-09-13T12:00:00.000000+00:00', DATE '2026-09-13', 7, 12, 48),
          -- New York's fall-back hour: 01:30 twice, first in daylight time.
          (TIMESTAMP '2026-11-01 05:30:00', 'America/New_York',
           '01:30:00.000000', '2026-11-01T01:30:00.000000-04:00', DATE '2026-11-01', 7, 1, 6),
          (TIMESTAMP '2026-11-01 06:30:00', 'America/New_York',
           '01:30:00.000000', '2026-11-01T01:30:00.000000-05:00', DATE '2026-11-01', 7, 1, 6),
          -- The binding trap: the local date comes from the local value (a day after
          -- UTC's here, a day before it next), not from the local_time text.
          (TIMESTAMP '2026-09-01 18:30:00.000001', 'Asia/Kolkata',
           '00:00:00.000001', '2026-09-02T00:00:00.000001+05:30', DATE '2026-09-02', 3, 0, 0),
          (TIMESTAMP '2026-09-02 03:00:00', 'America/New_York',
           '23:00:00.000000', '2026-09-01T23:00:00.000000-04:00', DATE '2026-09-01', 2, 23, 92),
          -- 53 minutes is slot 3 of its hour: floor(53 / 15), where rounding would give 4.
          (TIMESTAMP '2026-09-01 10:53:00.12', 'UTC',
           '10:53:00.120000', '2026-09-01T10:53:00.120000+00:00', DATE '2026-09-01', 2, 10, 43),
          (NULL, 'UTC', NULL, NULL, NULL, NULL, NULL, NULL)
        AS t(ts, tz, expected_local_time, expected_observed_at_local, expected_local_date,
             expected_day_of_week, expected_hour_of_day, expected_slot_index)
        """
    )
    result = local_fields(frame, "ts", "tz")

    # The temporary local value is gone; the fields have silver's types for dbt's.
    assert result.columns == [*frame.columns, *LOCAL_COLUMNS]
    silver_types = dict(TABLES["wait_polls"].silver_dtypes())
    assert result.dtypes[-len(LOCAL_COLUMNS) :] == [(c, silver_types[c]) for c in LOCAL_COLUMNS]
    _assert_columns(result, *LOCAL_COLUMNS)


@pytest.mark.spark
def test_local_fields_refuse_a_fixed_offset_zone(spark: SparkSession) -> None:
    """A zone dbt's DuckDB refuses (or misreads) fails silver too, naming the zone."""
    from pyspark.errors import PySparkException
    from pyspark.sql import functions as F

    frame = spark.sql("SELECT TIMESTAMP '2026-09-01 10:00:00' AS ts")
    for zone in OFFSET_ZONES:
        localized = local_fields(frame.withColumn("tz", F.lit(zone)), "ts", "tz")
        with pytest.raises(PySparkException, match=re.escape(f"Unknown TimeZone '{zone}'")):
            localized.collect()
    for zone in REGION_ZONES:  # region names pass, even one with a sign in it
        localized = local_fields(frame.withColumn("tz", F.lit(zone)), "ts", "tz")
        assert len(localized.collect()) == 1


def test_dbt_var_reads_the_project_dbt_builds_with(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = tmp_path / "dbt"
    project.mkdir()
    (project / "dbt_project.yml").write_text(
        "name: elsewhere\nvars:\n  max_wait_minutes: 90\n", encoding="utf-8"
    )
    monkeypatch.setenv("RQ_DBT_PROJECT_DIR", str(project))

    assert dbt_var("max_wait_minutes") == 90
    with pytest.raises(KeyError, match="no_such_var"):
        dbt_var("no_such_var")


def test_dbt_var_finds_the_repository_project(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RQ_DBT_PROJECT_DIR", raising=False)

    maximum = dbt_var("max_wait_minutes")

    assert isinstance(maximum, int) and maximum > 0


# --- ride history: how dim_ride versions a ride (part 3b, spec Section 4) ----------


@pytest.mark.spark
def test_a_null_name_starts_no_version(spark: SparkSession) -> None:
    """``ride_name <> previous`` is NULL when a name is NULL, and NULL starts nothing (rule a).

    Ride 10 is named A, then NULL, then A, in three consecutive complete polls. No
    version starts after the first poll, so all three are one version, which the
    grouping by raw values (rule b) splits in two: A over all three polls, and NULL
    over the second, ending in a retired row. A null-safe comparison (``IS DISTINCT
    FROM``) would start versions at the NULL and again at the second A, so A would
    end at 10:05 and start again at 10:10: rows dbt never builds.
    """
    listings = [(1, 10, "A", None, None), (2, 10, None, None, None), (3, 10, "A", None, None)]

    assert _versions(_ride_history(spark, listings, polls=3)) == [
        (10, "A", None, None, "10:00:00", None, False, True),
        (10, None, None, None, "10:05:00", "10:10:00", False, False),
        (10, None, None, None, "10:10:00", None, True, True),
    ]


@pytest.mark.spark
def test_versions_group_by_the_raw_values(spark: SparkSession) -> None:
    """Versions group by the raw name, land and is_demo, not the coalesced ones (rule b).

    Ride 11's land flips from NULL/NULL to ''/-1 and back. dbt compares lands
    through ``coalesce(land_name, '')`` and ``coalesce(land_id, -1)``, so the flip
    starts no version, but it groups by the raw values, so ''/-1 becomes a version
    of its own, overlapping the NULL one, as in dbt. Ride 12's land id really
    changes, which starts a version; the first ends as the second starts, so no
    retired row lies between them.
    """
    listings = [
        (1, 11, "B", None, None),
        (2, 11, "B", -1, ""),
        (3, 11, "B", None, None),
        (1, 12, "C", 1, "North"),
        (2, 12, "C", 1, "North"),
        (3, 12, "C", 2, "North"),
    ]

    assert _versions(_ride_history(spark, listings, polls=3)) == [
        (11, "B", None, None, "10:00:00", None, False, True),
        (11, "B", -1, "", "10:05:00", "10:10:00", False, False),
        (11, "B", -1, "", "10:10:00", None, True, True),
        (12, "C", 1, "North", "10:00:00", "10:10:00", False, False),
        (12, "C", 2, "North", "10:10:00", None, False, True),
    ]


@pytest.mark.spark
def test_a_version_retires_only_with_a_known_end_before_the_next_start(
    spark: SparkSession,
) -> None:
    """valid_to is the poll log's time of the poll after the version (rule c).

    A retired row needs that time, and needs it before the ride's next version
    starts (rule d); it is current when no version follows (rule e). Here poll 3's
    log is 30 s earlier than its wait times, and poll 5's log has no time (the last
    poll: int_complete_polls numbers a NULL time last).
    """
    listings = [
        *((poll, 20, "Back", None, None) for poll in (1, 2, 4)),
        *((poll, 21, "Gone", None, None) for poll in (1, 2, 3)),
        *((poll, 22, "Old", None, None) for poll in (1, 2)),
        *((poll, 22, "New", None, None) for poll in (3, 4)),
        *((poll, 23, "Before", None, None) for poll in (1, 2, 3)),
        *((poll, 23, "After", None, None) for poll in (4, 5)),
    ]
    history = _ride_history(spark, listings, polls=5, logged={3: "10:09:30", 5: None})

    assert _versions(history) == [
        # Missing from poll 3: retired from that poll's log time until it is back.
        (20, "Back", None, None, "10:00:00", "10:09:30", False, False),
        (20, "Back", None, None, "10:09:30", "10:15:00", True, False),
        # Missing from poll 5, whose log has no time: still current, never retired.
        (20, "Back", None, None, "10:15:00", None, False, True),
        # Gone for good after poll 3: retired from poll 4's log time, and current.
        (21, "Gone", None, None, "10:00:00", "10:15:00", False, False),
        (21, "Gone", None, None, "10:15:00", None, True, True),
        # Renamed at poll 3, logged 30 s before its wait times: retired in between.
        (22, "Old", None, None, "10:00:00", "10:09:30", False, False),
        (22, "Old", None, None, "10:09:30", "10:10:00", True, False),
        (22, "New", None, None, "10:10:00", None, False, True),
        # Renamed at poll 4: the old version ends as the new one starts, no retired row.
        (23, "Before", None, None, "10:00:00", "10:15:00", False, False),
        (23, "After", None, None, "10:15:00", None, False, True),
    ]


@pytest.mark.spark
def test_versions_starting_at_one_instant_follow_their_number_then_raw_values(
    spark: SparkSession,
) -> None:
    """A tie in dbt's ``lead(valid_from)`` is broken by version, then raw values (part 3c).

    Polls 2 and 3 are received and logged at one time (10:05), so two of a ride's
    groups start at one instant. dbt orders them by ``valid_from`` alone and may
    take either first, which decides the retired rows. Silver orders them by
    ``valid_from``, version, name, land id, land name and ``is_demo``, NULLs last,
    so an incremental refresh and a full one build the same rows (3c spec Section 2).
    Ride 40 is renamed at both polls: version 2 comes before version 3, so each ends
    as the next starts and none is retired. Ride 41's NULL name at poll 2 starts no
    version (rule a): its NULL group and its group named B start at one instant in
    one version, and B comes first, so the NULL group, with nothing after it, is
    retired from its end.
    """
    listings = [
        (1, 40, "A", None, None),
        (2, 40, "B", None, None),
        (3, 40, "C", None, None),
        (4, 40, "C", None, None),
        (1, 41, "A", None, None),
        (2, 41, None, None, None),
        (3, 41, "B", None, None),
        (4, 41, "B", None, None),
    ]
    same_time = {3: "10:05:00"}
    history = _ride_history(spark, listings, polls=4, received=same_time, logged=same_time)

    assert _versions(history) == [
        (40, "A", None, None, "10:00:00", "10:05:00", False, False),
        (40, "B", None, None, "10:05:00", "10:05:00", False, False),
        (40, "C", None, None, "10:05:00", None, False, True),
        (41, "A", None, None, "10:00:00", "10:05:00", False, False),
        (41, "B", None, None, "10:05:00", None, False, True),
        (41, None, None, None, "10:05:00", "10:05:00", False, False),
        (41, None, None, None, "10:05:00", None, True, True),
    ]


@pytest.mark.spark
def test_ride_key_writes_both_kinds_of_valid_from_as_duckdb_does(spark: SparkSession) -> None:
    """ride_key is dim_ride's md5 of park, ride, valid_from and is_retired (rule f).

    A version starts at its first wait time (10:00:00.12 here), a retired row at a
    poll log's time (10:05:00.000001). Both reach the key as DuckDB writes them
    (rule 3 of part 3a: trailing zeros trimmed, ``+00`` added), so silver's keys
    equal those dim_ride's own expression gives.
    """
    history = _ride_history(
        spark,
        [(1, 30, "Short", None, None)],
        polls=2,
        received={1: "10:00:00.120000"},
        logged={2: "10:05:00.000001"},
    )
    keys = {row.is_retired: row.ride_key for row in history.collect()}

    starts = {False: "2026-09-01 10:00:00.12+00", True: "2026-09-01 10:05:00.000001+00"}
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        dbt = {
            retired: db.execute(DBT_RIDE_KEY, [start, retired]).fetchall()[0][0]
            for retired, start in starts.items()
        }
    assert keys == dbt
    assert dbt == {
        retired: hashlib.md5(f"1:30:{start}:{str(retired).lower()}".encode()).hexdigest()
        for retired, start in starts.items()
    }


def _ride_history(
    spark: SparkSession,
    listings: Sequence[tuple[int, int, str | None, int | None, str | None]],
    *,
    polls: int,
    received: Mapping[int, str] | None = None,
    logged: Mapping[int, str | None] | None = None,
) -> DataFrame:
    """``build_ride_versions`` for park 1, from hand-made silver rows.

    Polls 1 to ``polls`` are the park's complete polls, numbered in order. Poll n is
    received at 10:00 + 5(n - 1) minutes, and its log has that time, unless
    ``received`` or ``logged`` gives another (``HH:MM:SS[.ffffff]``, or None for a
    log without a time). ``listings`` are ``(poll, ride_id, ride_name, land_id,
    land_name)``: one ``wait_polls`` row each. Other silver columns are NULL.
    """

    def at(poll: int, given: Mapping[int, str | None] | None) -> str:
        if given is not None and poll in given:
            time = given[poll]
            return "NULL" if time is None else f"TIMESTAMP '{HISTORY_DAY} {time}'"
        minutes = 10 * 60 + 5 * (poll - 1)
        return f"TIMESTAMP '{HISTORY_DAY} {minutes // 60:02d}:{minutes % 60:02d}:00'"

    numbered = ", ".join(
        f"('c{poll}', 1, {at(poll, logged)}, {poll})" for poll in range(1, polls + 1)
    )
    complete = spark.sql(
        f"SELECT * FROM VALUES {numbered} AS t(cycle_id, park_id, observed_at, poll_sequence)"
    )
    rows = ", ".join(
        f"('c{poll}', 1, {ride}, {_sql(name)}, {_sql(land_id)}, {_sql(land)}, {at(poll, received)})"
        for poll, ride, name, land_id, land in listings
    )
    waits = spark.sql(
        f"SELECT * FROM VALUES {rows} "
        "AS t(cycle_id, park_id, ride_id, ride_name, land_id, land_name, observed_at)"
    )
    return build_ride_versions(_typed(waits, "wait_polls"), _typed(complete, "complete_polls"))


def _typed(frame: DataFrame, table: str) -> DataFrame:
    """``frame`` with every column of silver ``table`` at silver's types; NULL where it has none."""
    from pyspark.sql import functions as F

    return frame.select(
        *(
            (F.col(name) if name in frame.columns else F.lit(None)).cast(kind).alias(name)
            for name, kind in TABLES[table].silver_dtypes()
        )
    )


def _versions(frame: DataFrame) -> list[tuple[Any, ...]]:
    """Each version as (ride, name, land id, land name, from, to, retired, current).

    Times are ``HH:mm:ss``; the rows come by ride, then start, then kind, then name.
    """
    from pyspark.sql import functions as F

    ordered = frame.orderBy(*order_nulls_last("ride_id", "valid_from", "is_retired", "ride_name"))
    shown = ordered.select(
        "ride_id",
        "ride_name",
        "land_id",
        "land_name",
        F.date_format("valid_from", "HH:mm:ss"),
        F.date_format("valid_to", "HH:mm:ss"),
        "is_retired",
        "is_current",
    )
    return [tuple(row) for row in shown.collect()]


def _sql(value: str | int | None) -> str:
    """A Python value as an SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)
