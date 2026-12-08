"""The edge-case dataset, and the harness that compares silver tables with dbt's.

Silver must hold exactly the rows dbt's staging and core models hold (spec
Section 6). The demo data never reaches the rules where a translation of the SQL
goes wrong, so the gate is a hand-built raw dataset (``lakehouse_fixtures.py``)
holding every such case, built here once with the real dbt pipeline. These tests
check that the dataset really holds each case; that the harness finds nothing
between dbt and an exact copy of dbt; that it finds, and shows, one changed
value; that its tie step finds exactly the groups whose first rows tie, though
it ranks only the keys with more than one raw row; and that Java's and DuckDB's
time-zone databases agree, because Spark localizes times with Java's and dbt
with DuckDB's.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import pyarrow as pa
import pytest
from lakehouse_fixtures import build_edge_case_dataset

from ridequeues.config import Settings
from ridequeues.ingestion.storage import COLLECTION_LOG_SCHEMA, WAIT_TIMES_SCHEMA
from ridequeues.lakehouse.equivalence import (
    TABLES,
    Comparison,
    _name,
    _tied_groups,
    assert_equivalent,
    compare,
    tied_groups,
)
from ridequeues.warehouse import published_database

if TYPE_CHECKING:
    from collections.abc import Iterator

    from pyspark.sql import SparkSession

# Each case the dataset must hold (spec Sections 5 and 6), as a query on the
# published dbt warehouse that counts the rows showing it.
CASES = {
    "a poll and ride with more than one raw row": (
        "SELECT count(*) FROM stg_wait_times WHERE raw_row_count > 1"
    ),
    "a NULL ride name losing its poll's tie-break to a named row": """
        SELECT count(*) FROM stg_wait_times w JOIN raw_wait_times r
          USING (cycle_id, park_id, ride_id, observed_at, source_updated_at)
        WHERE r.ride_name IS NULL AND w.ride_name IS NOT NULL""",
    "a NULL source time losing its poll's tie-break to a known one": """
        SELECT count(*) FROM stg_wait_times w JOIN raw_wait_times r
          USING (cycle_id, park_id, ride_id, observed_at)
        WHERE r.source_updated_at IS NULL AND w.source_updated_at IS NOT NULL""",
    "a catalogue row with a NULL name tied with a named one": """
        SELECT count(*) FROM raw_parks a JOIN raw_parks b USING (park_id, observed_at)
        WHERE a.name IS NULL AND b.name IS NOT NULL""",
    "a registry row with a NULL display name tied with a named one": """
        SELECT count(*) FROM raw_park_registry a JOIN raw_park_registry b
          USING (park_id, observed_at)
        WHERE a.display_name IS NULL AND b.display_name IS NOT NULL""",
    "a complete poll whose log has a NULL observed_at": (
        "SELECT count(*) FROM int_complete_polls WHERE observed_at IS NULL"
    ),
    "a ride listed twice in one payload with different lands": """
        SELECT count(*) FROM (
          SELECT cycle_id, park_id, ride_id FROM raw_wait_times GROUP BY ALL
          HAVING count(DISTINCT land_id) > 1 AND count(DISTINCT ride_name) = 1
             AND count(DISTINCT source_updated_at) = 1)""",
    "a time ending .12": """
        SELECT count(*) FROM stg_wait_times
        WHERE CAST(source_updated_at AS VARCHAR) LIKE '%.12+00'""",
    "a time ending .000001": """
        SELECT count(*) FROM stg_wait_times WHERE CAST(observed_at AS VARCHAR) LIKE '%.000001+00'""",
    "an age that crosses a second boundary in under a second": """
        SELECT count(*) FROM stg_wait_times
        WHERE datediff('second', source_updated_at, observed_at) = 1
          AND observed_at - source_updated_at < INTERVAL 1 SECOND""",
    "a source 4:59 in the future (not stale)": """
        SELECT count(*) FROM stg_wait_times
        WHERE datediff('second', source_updated_at, observed_at) = -299 AND NOT is_stale""",
    "a source 5:01 in the future (stale)": """
        SELECT count(*) FROM stg_wait_times
        WHERE datediff('second', source_updated_at, observed_at) = -301 AND is_stale""",
    "a source 1,200 s old (not stale)": """
        SELECT count(*) FROM stg_wait_times
        WHERE datediff('second', source_updated_at, observed_at) = 1200 AND NOT is_stale""",
    "a source 1,201 s old (stale)": """
        SELECT count(*) FROM stg_wait_times
        WHERE datediff('second', source_updated_at, observed_at) = 1201 AND is_stale""",
    "a wait above max_wait_minutes (an outlier)": (
        "SELECT count(*) FROM stg_wait_times WHERE wait_minutes > 600 AND is_outlier"
    ),
    "a negative wait (an outlier)": (
        "SELECT count(*) FROM stg_wait_times WHERE wait_minutes < 0 AND is_outlier"
    ),
    "a wait of exactly max_wait_minutes (not an outlier)": (
        "SELECT count(*) FROM stg_wait_times WHERE wait_minutes = 600 AND NOT is_outlier"
    ),
    "a missing source time seen in several polls": """
        SELECT count(*) FROM (SELECT ride_id FROM stg_wait_times
          WHERE source_updated_at IS NULL GROUP BY ride_id HAVING count(*) > 1)""",
    "one source-less reading received by two polls at the same time": """
        SELECT count(*) FROM fact_wait_observation
        WHERE source_timestamp_missing AND poll_count > 1""",
    "one ride id in two parks": "SELECT count(*) FROM fact_wait_observation WHERE park_collision",
    "conflicting waits for one source time": (
        "SELECT count(*) FROM fact_wait_observation WHERE source_conflict"
    ),
    "New York at 01:30 -04:00 on 2026-11-01": """
        SELECT count(*) FROM stg_wait_times
        WHERE observed_at_local = '2026-11-01T01:30:00.000000-04:00'""",
    "New York at 01:30 -05:00 on 2026-11-01, an hour later": """
        SELECT count(*) FROM stg_wait_times
        WHERE observed_at_local = '2026-11-01T01:30:00.000000-05:00'""",
    "a +05:30 offset": (
        "SELECT count(*) FROM stg_wait_times WHERE observed_at_local LIKE '%+05:30'"
    ),
    "a local date before the UTC date": (
        "SELECT count(*) FROM stg_wait_times WHERE local_date < CAST(observed_at AS DATE)"
    ),
    "a local date after the UTC date": (
        "SELECT count(*) FROM stg_wait_times WHERE local_date > CAST(observed_at AS DATE)"
    ),
    "a Sunday (ISO day 7)": "SELECT count(*) FROM stg_wait_times WHERE day_of_week = 7",
    "a registry row overriding a park's time zone": """
        SELECT count(*) FROM stg_parks p JOIN raw_parks c USING (park_id)
        WHERE p.has_registry_entry AND p.timezone <> c.timezone""",
    "a park only the registry lists": """
        SELECT count(*) FROM stg_parks p
        WHERE NOT EXISTS (SELECT 1 FROM raw_parks c WHERE c.park_id = p.park_id)""",
    "a park with no catalogue or registry row (local time in UTC)": """
        SELECT count(*) FROM stg_wait_times w
        WHERE w.observed_at_local LIKE '%+00:00'
          AND NOT EXISTS (SELECT 1 FROM stg_parks p WHERE p.park_id = w.park_id)""",
    "two complete polls of a park with equal observed_at": """
        SELECT count(*) FROM (SELECT park_id, observed_at FROM int_complete_polls
          GROUP BY ALL HAVING count(*) > 1)""",
    "two log rows of one poll tied on observed_at": """
        SELECT count(*) FROM (SELECT cycle_id, park_id, observed_at FROM raw_collection_log
          GROUP BY ALL HAVING count(DISTINCT error) > 1)""",
    "an incomplete poll (ride count mismatch)": """
        SELECT count(*) FROM stg_collection_log l
        WHERE http_status = 200 AND error IS NULL AND NOT EXISTS (
          SELECT 1 FROM int_complete_polls c
          WHERE c.cycle_id = l.cycle_id AND c.park_id = l.park_id)""",
    "a failed poll": (
        "SELECT count(*) FROM stg_collection_log WHERE http_status <> 200 AND error IS NOT NULL"
    ),
    "a complete poll with no rides": (
        "SELECT count(*) FROM int_complete_polls WHERE ride_count = 0"
    ),
    "a poll with wait times but no log row": """
        SELECT count(*) FROM (SELECT DISTINCT cycle_id, park_id FROM stg_wait_times) w
        WHERE NOT EXISTS (SELECT 1 FROM stg_collection_log l
          WHERE l.cycle_id = w.cycle_id AND l.park_id = w.park_id)""",
    # Ride history (part 3b's spec Section 4).
    "a complete poll whose only listing of a ride has a NULL name": """
        SELECT count(*) FROM stg_wait_times JOIN int_complete_polls USING (cycle_id, park_id)
        WHERE ride_name IS NULL AND raw_row_count = 1""",
    "a land flipping between NULL/NULL and ''/-1": """
        SELECT count(*) FROM (SELECT park_id, ride_id FROM stg_wait_times GROUP BY ALL
          HAVING bool_or(land_id IS NULL AND land_name IS NULL)
             AND bool_or(land_id = -1 AND land_name = ''))""",
    "a reading in two overlapping ride versions": """
        SELECT count(*) FROM (SELECT observation_key FROM fact_wait_observation
          GROUP BY ALL HAVING count(*) > 1)""",
    "a permanent disappearance (a current retired row)": (
        "SELECT count(*) FROM dim_ride WHERE is_retired AND is_current"
    ),
    "a gap: a retired row between two versions": (
        "SELECT count(*) FROM dim_ride WHERE is_retired AND NOT is_current"
    ),
    "a version left current by the next poll's NULL log time": """
        SELECT count(*) FROM dim_ride d JOIN int_complete_polls c
          ON c.park_id = d.park_id AND c.observed_at IS NULL
        WHERE NOT d.is_retired AND d.valid_to IS NULL AND NOT EXISTS (
          SELECT 1 FROM stg_wait_times w
          WHERE w.cycle_id = c.cycle_id AND w.park_id = c.park_id AND w.ride_id = d.ride_id)""",
    "a reading exactly at a version's valid_to": """
        SELECT count(*) FROM fact_wait_observation f JOIN dim_ride d
          ON d.park_id = f.park_id AND d.ride_id = f.ride_id
        WHERE NOT d.is_retired AND f.observed_at = d.valid_to""",
}
# Zones the time-zone test adds to the catalogue's: half-hour and 45-minute
# offsets, two southern-hemisphere DST rules that change often, and UTC, the
# zone silver falls back to.
EXTRA_ZONES = {
    "America/New_York",
    "Asia/Kolkata",
    "Asia/Kathmandu",
    "America/Asuncion",
    "America/Santiago",
    "UTC",
}
HOURS_IN_2026_AND_2027 = 2 * 365 * 24
# One value the changed-row test edits: ride 701's wait in the first poll of park 601.
CHANGED_ROW = "cycle_id = 'c000' AND park_id = 601 AND ride_id = 701"
# The ride listed twice with different lands, whose dbt order ties fully.
TIED_ROW = "cycle_id = 'c065' AND park_id = 601 AND ride_id = 731"
# A poll's time in the tie step's tests, and its source's time a minute earlier.
AT = datetime(2026, 10, 1, 12, tzinfo=UTC)
SOURCE_AT = AT - timedelta(minutes=1)
MICROSECOND = timedelta(microseconds=1)
TRIALS = 100  # random raw tables per table in the tie step's comparison with its old form
# The random trials' cycle ids. DuckDB keeps a string of up to 12 bytes inside its
# 16-byte header and stores a longer one apart, as it does the live ids (32 hex
# digits); the two long ones share their first 12 characters.
CYCLES = ["a", "b", "c", "0" * 12 + "1", "0" * 31 + "1"]


@pytest.fixture(scope="module")
def edge_case(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    """The edge-case dataset and its dbt warehouse, built once for this module (about 20 s)."""
    return build_edge_case_dataset(tmp_path_factory.mktemp("edge"))


@pytest.mark.integration
def test_fixture_builds_and_covers_every_case(edge_case: Settings) -> None:
    with duckdb.connect(str(published_database(edge_case)), read_only=True) as db:
        db.execute("SET TimeZone = 'UTC'")
        counts = {case: _count(db, query) for case, query in CASES.items()}
    assert [case for case, count in counts.items() if count <= 0] == []
    # An exact replay: the same file's bytes landed twice, under two names.
    landed = [
        path
        for path in (edge_case.raw_dir / "wait_times").rglob("*.parquet")
        if not path.name.startswith("_")
    ]
    digests = Counter(hashlib.sha256(path.read_bytes()).hexdigest() for path in landed)
    assert max(digests.values()) == 2


@pytest.mark.integration
def test_tables_list_every_dbt_column_with_its_type(edge_case: Settings) -> None:
    """Every dbt column is compared, under silver's name for it, or named as omitted."""
    with duckdb.connect(str(published_database(edge_case)), read_only=True) as db:
        for table, spec in TABLES.items():
            rows = db.execute(f"DESCRIBE {spec.relation}").fetchall()
            described = {row[0]: row[1] for row in rows}
            columns = {name: kind for name, kind in described.items() if name not in spec.omitted}
            compared = {spec.dbt_column(column): kind for column, kind in spec.columns.items()}
            assert columns == compared, table
            assert set(spec.omitted) <= set(described), table
            assert set(spec.keys) <= set(spec.columns), table
    # dim_ride's own ride_name and land_name are the curated names, which stay in
    # dbt; silver's are the source's, which dim_ride calls source_ride_name and
    # source_land_name.
    history = TABLES["ride_versions"]
    assert [history.dbt_column(column) for column in ("ride_name", "land_name")] == [
        "source_ride_name",
        "source_land_name",
    ]
    assert {"ride_name", "land_name"} <= set(history.omitted)


@pytest.mark.spark
@pytest.mark.integration
def test_harness_accepts_dbt_against_itself(
    spark: SparkSession, edge_case: Settings, tmp_path: Path
) -> None:
    database = published_database(edge_case)
    for table in TABLES:
        _copy_to_delta(spark, database, table, tmp_path)
    differences = {table: compare(tmp_path / "silver", database, table) for table in TABLES}
    assert {table: d.report() for table, d in differences.items() if not d.empty} == {}
    # The double listing (wait_polls) and the failed poll logged twice at one time
    # (poll_log) are the dataset's only orderings dbt leaves open.
    assert {table: d.tied_groups for table, d in differences.items()} == {
        "parks": 0,
        "poll_log": 1,
        "wait_polls": 1,
        "complete_polls": 0,
        "ride_versions": 0,
        "wait_readings": 0,
    }


@pytest.mark.spark
@pytest.mark.integration
def test_harness_reports_a_changed_row(
    spark: SparkSession, edge_case: Settings, tmp_path: Path
) -> None:
    database = published_database(edge_case)
    edited = f"CASE WHEN {CHANGED_ROW} THEN wait_minutes + 1 ELSE wait_minutes END"
    _copy_to_delta(spark, database, "wait_polls", tmp_path, edits={"wait_minutes": edited})

    difference = compare(tmp_path / "silver", database, "wait_polls")
    assert (difference.only_in_silver.count, difference.only_in_dbt.count) == (1, 1)
    [silver_row] = difference.only_in_silver.samples
    [dbt_row] = difference.only_in_dbt.samples
    assert (silver_row["wait_minutes"], dbt_row["wait_minutes"]) == (11, 10)
    assert [column for column in silver_row if silver_row[column] != dbt_row[column]] == [
        "wait_minutes"
    ]
    with pytest.raises(AssertionError) as raised:
        assert_equivalent(tmp_path / "silver", database, "wait_polls")
    message = str(raised.value)
    assert "1 row only in silver, 1 row only in dbt" in message
    assert "cycle_id='c000', park_id=601, ride_id=701" in message
    assert "wait_minutes: silver 11, dbt 10" in message


@pytest.mark.spark
@pytest.mark.integration
def test_harness_compares_a_tied_group_on_its_stable_columns(
    spark: SparkSession, edge_case: Settings, tmp_path: Path
) -> None:
    """Keeping the other listing of a tied ride is no difference; a wrong row count is."""
    database = published_database(edge_case)
    edits = {
        "land_name": f"CASE WHEN {TIED_ROW} THEN 'Elsewhere' ELSE land_name END",
        "raw_row_count": f"CASE WHEN {TIED_ROW} THEN raw_row_count + 1 ELSE raw_row_count END",
    }
    _copy_to_delta(spark, database, "wait_polls", tmp_path, edits=edits)

    difference = compare(tmp_path / "silver", database, "wait_polls")
    assert (difference.only_in_silver.count, difference.only_in_dbt.count) == (1, 1)
    [silver_row] = difference.only_in_silver.samples
    [dbt_row] = difference.only_in_dbt.samples
    assert silver_row["_tied"] and dbt_row["_tied"]
    assert [column for column in silver_row if silver_row[column] != dbt_row[column]] == [
        "raw_row_count"
    ]
    assert silver_row["land_name"] is None  # not compared for a tied group


def test_tied_groups_finds_each_kind_of_tie_and_no_other() -> None:
    """A group ties when its first rows in dbt's order differ in a column they carry.

    dbt keeps one row per key with ``row_number()``; when two rows share the first
    place, DuckDB may keep either. Rows that share it but carry the same values
    give the same row, and a NULL in an ORDER BY column sorts last, as in dbt.
    """
    waits = [
        # The same order values in another land: tied.
        _wait("tie"),
        _wait("tie", land=(2, "South")),
        # An exact replay: two first rows, one row kept either way.
        _wait("replay"),
        _wait("replay"),
        # Two first rows with other waits, and a third a microsecond later: tied.
        _wait("three"),
        _wait("three", minutes=10),
        _wait("three", observed=AT + MICROSECOND, minutes=0),
        # One first row, then two a microsecond later that tie with each other: not
        # tied, so a repeated key must reach the window with all of its rows.
        _wait("behind"),
        _wait("behind", observed=AT + MICROSECOND),
        _wait("behind", observed=AT + MICROSECOND, land=(2, "South")),
        # NULL source times are peers in the order: tied.
        _wait("nulls", source=None),
        _wait("nulls", source=None, minutes=10),
        # The newer source time comes first.
        _wait("broken"),
        _wait("broken", source=SOURCE_AT - timedelta(minutes=1), minutes=10),
        # A NULL key part: tied.
        _wait(None),
        _wait(None, land=(2, "South")),
        # A NULL ride name sorts last, after the named row.
        _wait("named", ride_name=None, minutes=10),
        _wait("named"),
        _wait("single"),
    ]
    logs = [
        # Two errors for one failed poll at one time: tied.
        _log("tie"),
        _log("tie", error="reset"),
        _log("replay"),
        _log("replay"),
        # dbt keeps the later row.
        _log("later"),
        _log("later", observed=AT + timedelta(seconds=1), error="reset"),
        # One first row (the order is DESC), then two that tie with each other: not tied.
        _log("ahead", observed=AT + timedelta(seconds=1)),
        _log("ahead"),
        _log("ahead", error="reset"),
        # Two log rows without a time: tied.
        _log("nulltime", observed=None),
        _log("nulltime", observed=None, error="reset"),
        # A row without a time sorts after the known one, though the order is DESC.
        _log("known", observed=None),
        _log("known", error="reset"),
        # A NULL key part: tied.
        _log("tie", park=None),
        _log("tie", park=None, error="reset"),
        _log("single"),
    ]
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        _raw(db, "raw_wait_times", waits, WAIT_TIMES_SCHEMA)
        _raw(db, "raw_collection_log", logs, COLLECTION_LOG_SCHEMA)

        assert tied_groups(db, TABLES["wait_polls"]) == 4
        assert _tied(db) == [("nulls", 1, 10), ("three", 1, 10), ("tie", 1, 10), (None, 1, 10)]
        assert tied_groups(db, TABLES["poll_log"]) == 3
        assert _tied(db) == [("nulltime", 1), ("tie", 1), ("tie", None)]


@pytest.mark.parametrize("table", ["poll_log", "wait_polls"])
def test_ranking_only_repeated_keys_finds_what_ranking_every_row_found(table: str) -> None:
    """The tie step finds exactly the groups that ranking every raw row found.

    The reference is the step as it was (``_ranking_every_row``). Each trial is a
    small raw table drawn from tiny domains, so keys repeat and ties are common:
    NULLs in key parts and in other columns, '' and -1 beside NULL, 0.0, -0.0 and
    NaN, times equal or a microsecond apart, replayed rows, and cycle ids short and
    as long as live ones (``CYCLES``). The counts at the end make sure the trials
    held the cases a wrong rewrite misses: a NULL key part (a join with '=' drops
    it) and tied keys of two raw rows (``count(*) > 2`` drops them) and of three or
    more; and tied keys with a long cycle id.
    """
    spec = TABLES[table]
    assert spec.ties is not None
    schema, draw = (
        (COLLECTION_LOG_SCHEMA, _random_log)
        if table == "poll_log"
        else (WAIT_TIMES_SCHEMA, _random_wait)
    )
    rng = random.Random(20261027)
    seen: Counter[str] = Counter()
    for _ in range(TRIALS):
        keys_null, others_null = rng.choice([0, 0.05, 0.3]), rng.choice([0, 0.1, 0.4])
        rows = [draw(rng, keys_null, others_null) for _ in range(rng.randint(0, 120))]
        replayed = bool(rows) and rng.random() < 0.5
        if replayed:
            rows += [dict(rng.choice(rows)) for _ in range(rng.randint(1, 3))]
        with duckdb.connect() as db:
            db.execute("SET TimeZone = 'UTC'")
            db.execute("SET threads = 2")
            _raw(db, spec.ties.raw, rows, schema)
            expected = sorted(db.execute(_ranking_every_row(spec)).fetchall(), key=_null_safe)

            assert tied_groups(db, spec) == len(expected)
            assert _tied(db) == expected
        raw_rows = Counter(tuple(row[key] for key in spec.keys) for row in rows)
        seen["tied with a NULL key part"] += sum(None in key for key in expected)
        seen["tied with two raw rows"] += sum(raw_rows[key] == 2 for key in expected)
        seen["tied with three or more"] += sum(raw_rows[key] >= 3 for key in expected)
        seen["tied with a long cycle id"] += sum(len(key[0] or "") > 12 for key in expected)
        seen["trials with replays"] += replayed
    assert all(count > 0 for count in seen.values()), seen


@pytest.mark.parametrize("table", ["poll_log", "wait_polls"])
def test_the_tie_step_ranks_only_the_rows_of_repeated_keys(table: str) -> None:
    """Its window gets every row of each key with two or more raw rows, and no other row.

    The groups found cannot tell this from ranking every raw row, which sorted about
    45 million rows in the live check's capped comparison child (walkthrough G2,
    decision B18), so DuckDB's profile counts the rows the window ranked. The
    repeated keys include one of three rows and one with a NULL part.
    """
    spec = TABLES[table]
    assert spec.ties is not None
    if table == "poll_log":
        schema = COLLECTION_LOG_SCHEMA
        rows = [_log(f"once {number}") for number in range(200)]
        rows += [_log("twice"), _log("twice", error="reset")]
        rows += [_log("thrice", observed=AT + timedelta(seconds=step)) for step in range(3)]
        rows += [_log("no park", park=None), _log("no park", park=None)]
    else:
        schema = WAIT_TIMES_SCHEMA
        rows = [_wait(f"once {number}") for number in range(200)]
        rows += [_wait("twice"), _wait("twice", land=(2, "South"))]
        rows += [_wait("thrice", minutes=minutes) for minutes in (0, 5, 10)]
        rows += [_wait(None), _wait(None)]
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        _raw(db, spec.ties.raw, rows, schema)
        [(_, profile)] = db.execute(
            f"EXPLAIN (ANALYZE, FORMAT JSON) {_tied_groups(spec, spec.ties)}"
        ).fetchall()
    operators = _operators(json.loads(profile))
    [window] = [node for node in operators if node.get("operator_type") == "WINDOW"]
    keys = Counter(tuple(row[key] for key in spec.keys) for row in rows)
    assert window["operator_cardinality"] == sum(n for n in keys.values() if n > 1) == 7


@pytest.mark.spark
def test_time_zone_databases_agree(spark: SparkSession, tmp_path: Path) -> None:
    """Java (Spark's ``convert_timezone``) and DuckDB (``timezone()``) agree hour by hour."""
    zones = sorted(_catalogue_zones() | EXTRA_ZONES)
    assert all(zone.replace("/", "").replace("_", "").isalpha() for zone in zones)
    values = ", ".join(f"('{zone}')" for zone in zones)
    # Spark writes its local wall times to Parquet and DuckDB compares them with
    # its own, so half a million rows never pass through Python.
    spark.sql(
        f"""
        SELECT tz, ts, date_format(convert_timezone('UTC', tz, CAST(ts AS TIMESTAMP_NTZ)),
                                   'yyyy-MM-dd HH:mm:ss') AS java_local
        FROM VALUES {values} AS zones(tz)
        LATERAL VIEW explode(sequence(TIMESTAMP '2026-01-01 00:00:00',
                                      TIMESTAMP '2027-12-31 23:00:00', INTERVAL 1 HOUR)) AS ts
        """
    ).write.parquet(str(tmp_path / "java"))
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.execute("SET threads = 2")
        db.execute("SET memory_limit = '512MB'")
        # A view cannot take a prepared parameter, so the path is an SQL literal.
        files = (tmp_path / "java" / "*.parquet").as_posix().replace("'", "''")
        db.execute(
            "CREATE VIEW compared AS SELECT tz, ts, java_local, "
            "strftime(timezone(tz, ts), '%Y-%m-%d %H:%M:%S') AS duckdb_local "
            f"FROM read_parquet('{files}')"
        )
        hours = _count(db, "SELECT count(*) FROM compared")
        differ = db.execute(
            "SELECT * FROM compared WHERE java_local IS DISTINCT FROM duckdb_local "
            "ORDER BY tz, ts LIMIT 10"
        ).fetchall()
    assert hours == len(zones) * HOURS_IN_2026_AND_2027
    assert differ == []


def _count(db: duckdb.DuckDBPyConnection, query: str) -> int:
    row = db.execute(query).fetchone()
    assert row is not None
    return int(row[0])


def _raw(
    db: duckdb.DuckDBPyConnection, name: str, rows: list[dict[str, Any]], schema: pa.Schema
) -> None:
    """A raw table as dbt reads it: the collector's rows in the collector's Arrow schema."""
    db.register("_rows", pa.Table.from_pylist(rows, schema=schema))
    db.execute(f"CREATE TABLE {name} AS SELECT * FROM _rows")
    db.unregister("_rows")


def _tied(db: duckdb.DuckDBPyConnection) -> list[tuple[Any, ...]]:
    """The keys of ``temp.tied`` (``tied_groups``), sorted with NULLs last."""
    return sorted(db.execute("SELECT * FROM temp.tied").fetchall(), key=_null_safe)


def _null_safe(row: tuple[Any, ...]) -> tuple[tuple[bool, Any], ...]:
    """A sort key that puts NULLs last and never compares None with a value."""
    return tuple((value is None, value) for value in row)


def _operators(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    """Every node of a DuckDB query profile (``EXPLAIN (ANALYZE, FORMAT JSON)``), top down."""
    yield node
    for child in node.get("children", []):
        yield from _operators(child)


def _ranking_every_row(spec: Comparison) -> str:
    """The tie step as it was until 2026-10-27, kept as the reference: ranks every raw row."""
    assert spec.ties is not None
    keys = ", ".join(_name(column) for column in spec.keys)
    carried = ", ".join(_name(column) for column in spec.ties.carried)
    ranked = (
        f"SELECT *, rank() OVER (PARTITION BY {keys} ORDER BY {', '.join(spec.ties.order)}) "
        f"AS _rank FROM {spec.ties.raw}"
    )
    return (
        f"SELECT {keys} FROM (SELECT DISTINCT {keys}, {carried} FROM ({ranked}) "
        "WHERE _rank = 1) GROUP BY ALL HAVING count(*) > 1"
    )


def _wait(
    cycle: str | None,
    *,
    ride_name: str | None = "A",
    land: tuple[int, str] = (1, "North"),
    observed: datetime | None = AT,
    source: datetime | None = SOURCE_AT,
    minutes: int = 5,
) -> dict[str, Any]:
    """A raw wait times row of park 1's ride 10, as the collector writes it."""
    return {
        "cycle_id": cycle,
        "park_id": 1,
        "ride_id": 10,
        "ride_name": ride_name,
        "land_id": land[0],
        "land_name": land[1],
        "observed_at": observed,
        "source_updated_at": source,
        "wait_minutes": minutes,
        "is_open": True,
        "is_demo": False,
        "payload_json": None,
    }


def _log(
    cycle: str, *, park: int | None = 1, observed: datetime | None = AT, error: str = "timeout"
) -> dict[str, Any]:
    """A raw collection log row of a failed poll, as the collector writes it."""
    return {
        "cycle_id": cycle,
        "park_id": park,
        "observed_at": observed,
        "http_status": 500,
        "ride_count": 0,
        "duration_ms": 1.0,
        "error": error,
        "is_demo": False,
    }


def _random_wait(rng: random.Random, keys_null: float, others_null: float) -> dict[str, Any]:
    """A raw wait times row from tiny domains, each value NULL with the given chance."""
    times = [AT, AT + MICROSECOND]
    return {
        "cycle_id": _maybe(rng, keys_null, CYCLES),
        "park_id": _maybe(rng, keys_null, [1, 2]),
        "ride_id": _maybe(rng, keys_null, [10, 11]),
        "ride_name": _maybe(rng, others_null, ["X", ""]),
        "land_id": _maybe(rng, others_null, [-1, 5]),
        "land_name": _maybe(rng, others_null, ["L", ""]),
        "observed_at": _maybe(rng, others_null, times),
        "source_updated_at": _maybe(rng, others_null, times),
        "wait_minutes": _maybe(rng, others_null, [0, 5]),
        "is_open": _maybe(rng, others_null, [True, False]),
        "is_demo": _maybe(rng, others_null, [True, False]),
        "payload_json": None,
    }


def _random_log(rng: random.Random, keys_null: float, others_null: float) -> dict[str, Any]:
    """A raw collection log row from tiny domains, each value NULL with the given chance."""
    return {
        "cycle_id": _maybe(rng, keys_null, CYCLES),
        "park_id": _maybe(rng, keys_null, [1, 2]),
        "observed_at": _maybe(rng, others_null, [AT, AT + MICROSECOND]),
        "http_status": _maybe(rng, others_null, [200, 500]),
        "ride_count": _maybe(rng, others_null, [-1, 3]),
        "duration_ms": _maybe(rng, others_null, [0.0, -0.0, 1.5, math.nan]),
        "error": _maybe(rng, others_null, ["timeout", ""]),
        "is_demo": _maybe(rng, others_null, [True, False]),
    }


def _maybe(rng: random.Random, null: float, values: list[Any]) -> Any:
    """NULL with chance ``null``, otherwise one of ``values``."""
    return None if rng.random() < null else rng.choice(values)


def _catalogue_zones() -> set[str]:
    """Every time zone of the real park catalogue the tests carry."""
    catalogue = Path(__file__).parent / "fixtures" / "parks.json"
    groups = json.loads(catalogue.read_text(encoding="utf-8"))
    return {park["timezone"] for group in groups for park in group["parks"]}


def _copy_to_delta(
    spark: SparkSession,
    database: Path,
    table: str,
    root: Path,
    *,
    edits: dict[str, str] | None = None,
) -> None:
    """Copy a dbt relation to ``root/silver/<table>`` as Delta, typed as silver is.

    DuckDB writes the relation to Parquet with dbt's ``TIME`` as silver's text
    (spec Section 3); Spark reads it, casts every column to its silver type and
    writes the Delta table. ``edits`` replaces a column's SQL on the way.
    """
    from pyspark.sql import functions as F

    spec = TABLES[table]
    edits = edits or {}
    columns = ", ".join(
        f"{edits.get(column, spec.dbt_sql(column))} AS {column}" for column in spec.columns
    )
    parquet = root / "parquet" / f"{table}.parquet"
    parquet.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database), read_only=True) as db:
        db.execute("SET TimeZone = 'UTC'")
        db.execute(
            f"COPY (SELECT {columns} FROM {spec.relation}) TO '{parquet.as_posix()}' "
            "(FORMAT parquet)"
        )
    typed = spark.read.parquet(str(parquet)).select(
        [F.col(column).cast(kind).alias(column) for column, kind in spec.silver_dtypes()]
    )
    assert typed.dtypes == spec.silver_dtypes()
    typed.write.format("delta").mode("overwrite").save(str(root / "silver" / table))
