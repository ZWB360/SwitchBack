"""Offline SQL integration cases exercise behavior rather than mirror SQL text."""

from __future__ import annotations

import json
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from jinja2 import Environment, StrictUndefined

from ridequeues.config import Settings
from ridequeues.ingestion.contracts import OPTIONAL_SCHEMAS, initialize_optional_raw
from ridequeues.ingestion.storage import (
    COLLECTION_LOG_SCHEMA,
    PARKS_SCHEMA,
    WAIT_TIMES_SCHEMA,
    initialize_raw,
)
from ridequeues.warehouse import build_warehouse, published_database


@pytest.fixture(scope="module")
def modeled(tmp_path_factory: pytest.TempPathFactory) -> tuple[Settings, Path]:
    settings = Settings(data_dir=tmp_path_factory.mktemp("modeling"), is_demo=True)
    initialize_raw(settings)
    base = datetime(2026, 11, 1, 13, tzinfo=UTC)
    parks = [
        {
            "park_id": park_id,
            "name": f"Fixture park {park_id}",
            "operator": "Fixture",
            "operator_id": 1,
            "country": "Fixture",
            "continent": "Fixture",
            "lat": 40.0,
            "lon": -74.0,
            "timezone": "America/New_York" if park_id < 3 else "UTC",
            "observed_at": base,
            "is_demo": True,
        }
        for park_id in (1, 2, 3, 4, 5)
    ]
    rows: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []

    def add_poll(
        park_id: int, at: datetime, rides: list[dict[str, Any]], *, failed: bool = False
    ) -> None:
        cycle = f"{park_id}-{at.isoformat()}"
        for ride in rides:
            rows.append(
                {
                    "cycle_id": cycle,
                    "park_id": park_id,
                    "ride_id": ride["id"],
                    "ride_name": ride.get("name", f"Ride {ride['id']}"),
                    "land_id": None,
                    "land_name": None,
                    "observed_at": at,
                    "source_updated_at": ride.get("source", at),
                    "wait_minutes": ride.get("wait", 10),
                    "is_open": ride.get("open", True),
                    "is_demo": True,
                    "payload_json": None,
                }
            )
        logs.append(
            {
                "cycle_id": cycle,
                "park_id": park_id,
                "observed_at": at,
                "http_status": 503 if failed else 200,
                "ride_count": len(rides),
                "duration_ms": 1.0,
                "error": "Injected failure" if failed else None,
                "is_demo": True,
            }
        )

    for minute in (0, 5, 10, 15, 50, 55, 60):
        at = base + timedelta(minutes=minute)
        source = base if minute <= 10 else at
        source = base - timedelta(minutes=60) if minute == 55 else source
        wait = {0: 10, 5: 10, 10: 20, 15: 30, 50: 40, 55: 50, 60: 725}[minute]
        rides = [
            {"id": 101, "wait": wait, "source": source},
            {"id": 102, "open": minute not in (10, 15, 55)},
            {"id": 103, "open": False},
            {"id": 17522, "name": "CARGO GLOBAL EATS Street food"},
        ]
        if minute != 10:
            rides.append({"id": 104, "name": "Old name" if minute < 15 else "New name"})
        add_poll(1, at, rides)
    add_poll(1, base + timedelta(minutes=20), [], failed=True)
    # An exact raw replay must not inflate the distinct-source poll_count.
    rows.append(dict(rows[0]))
    add_poll(4, base, [{"id": 401, "open": None, "wait": None}])
    add_poll(
        4, base + timedelta(minutes=5), [{"id": 401, "open": True, "wait": 10, "source": base}]
    )
    for hour in (5, 6):
        add_poll(2, datetime(2026, 11, 1, hour, 30, tzinfo=UTC), [{"id": 201}])
    # Previous local day at UTC midnight, distinct from the DST overlap test.
    add_poll(2, datetime(2026, 11, 1, 0, 5, tzinfo=UTC), [{"id": 202}])
    for day in range(28):
        at = datetime(2026, 10, 5, 14, tzinfo=UTC) + timedelta(days=day)
        wait = 140 if day == 27 else (at.weekday() + 1) * 10
        add_poll(3, at, [{"id": 301, "wait": wait}])
    # Constant Sunday histories whose raw DuckDB statistics round outside the sample:
    # percentile_cont(0.1) of three 3.0s is 3.0000000000000004, and avg of seven 5/3s
    # is one ULP below 5/3. Ride 502's daily average comes from three polls (1, 2, 2).
    for week in range(7):
        sunday = datetime(2026, 10, 25, 14, tzinfo=UTC) - timedelta(weeks=week)
        for minute, wait in ((0, 1), (5, 2), (10, 2)):
            rides = [{"id": 502, "wait": wait}]
            if week < 3 and minute == 0:
                rides.append({"id": 501, "wait": 3})
            add_poll(5, sunday + timedelta(minutes=minute), rides)
    # Global ride/source grain is retained even if a provider ID appears in two parks.
    collision_source = datetime(2026, 10, 5, 14, tzinfo=UTC)
    add_poll(2, collision_source + timedelta(minutes=1), [{"id": 301, "source": collision_source}])
    # An uncommitted parquet fragment must not appear in published facts.
    rows.append({**rows[0], "cycle_id": "incomplete", "ride_id": 9999})
    for name, records, schema in (
        ("parks", parks, PARKS_SCHEMA),
        ("wait_times", rows, WAIT_TIMES_SCHEMA),
        ("collection_log", logs, COLLECTION_LOG_SCHEMA),
    ):
        pq.write_table(
            pa.Table.from_pylist(records, schema=schema),
            settings.raw_dir / name / "fixture.parquet",
        )
    return settings, build_warehouse(settings)


def fetch(modeled: tuple[Settings, Path], sql: str) -> list[Any]:
    with duckdb.connect(str(modeled[1]), read_only=True) as connection:
        return connection.execute(sql).fetchall()


@pytest.mark.integration
def test_dedup_keeps_first_and_flags_conflicting_state(modeled: tuple[Settings, Path]) -> None:
    row = fetch(
        modeled,
        """select wait_minutes,poll_count,source_conflict,observed_at,last_observed_at
        from fact_wait_observation where ride_id=101 and source_updated_at='2026-11-01T13:00:00Z'""",
    )[0]
    assert row[:3] == (10, 3, True)
    assert (row[4] - row[3]).total_seconds() == 600
    assert fetch(modeled, "select count(*) from fact_wait_observation where ride_id=9999") == [(0,)]


@pytest.mark.integration
def test_stale_and_outliers_are_preserved_but_not_averaged(modeled: tuple[Settings, Path]) -> None:
    assert fetch(
        modeled, "select count(*) from fact_wait_observation where ride_id=101 and is_stale"
    ) == [(1,)]
    assert fetch(
        modeled, "select wait_minutes from fact_wait_observation where ride_id=101 and is_outlier"
    ) == [(725,)]
    assert fetch(modeled, "select avg_wait_minutes from mart_ride_daily where ride_id=101") == [
        (35.0,)
    ]


@pytest.mark.integration
def test_downtime_is_censored_at_gaps_and_all_day_closures(modeled: tuple[Settings, Path]) -> None:
    episodes = fetch(
        modeled,
        "select estimated_downtime_minutes from mart_downtime_episodes where ride_id=102 order by started_at",
    )
    assert episodes == [(5.0,)]
    assert fetch(
        modeled,
        "select estimated_downtime_minutes,seasonally_closed from mart_ride_daily where ride_id=103",
    ) == [(0.0, True)]
    assert fetch(
        modeled,
        "select estimated_downtime_minutes from int_ride_intervals where ride_id=102 and is_gap",
    ) == [(0.0,)]


@pytest.mark.integration
def test_park_open_heuristic_excludes_curated_food_and_stale_rides(
    modeled: tuple[Settings, Path],
) -> None:
    assert fetch(
        modeled,
        "select rides_seen,open_rides,park_is_open from int_park_polls where park_id=1 and observed_at='2026-11-01T13:10:00Z'",
    ) == [(3, 1, True)]
    assert fetch(
        modeled,
        "select open_rides,park_is_open from int_park_polls where park_id=1 and observed_at='2026-11-01T13:55:00Z'",
    ) == [(1, False)]


@pytest.mark.integration
def test_scd_retirement_readdition_and_failure_are_distinct(modeled: tuple[Settings, Path]) -> None:
    versions = fetch(
        modeled,
        "select ride_name,is_retired,is_current,valid_from,valid_to from dim_ride where ride_id=104 order by valid_from",
    )
    assert [row[:3] for row in versions] == [
        ("Old name", False, False),
        ("Old name", True, False),
        ("New name", False, True),
    ]
    assert versions[0][4] == versions[1][3]
    assert versions[1][4] == versions[2][3]
    assert fetch(modeled, "select count(*) from dim_ride where ride_id=103") == [(1,)]


@pytest.mark.integration
def test_dst_overlap_keeps_distinct_utc_instants_and_correct_local_dates(
    modeled: tuple[Settings, Path],
) -> None:
    rows = fetch(
        modeled,
        "select observed_at,local_time,slot_index,observed_at_local from fact_wait_observation where ride_id=201 order by observed_at",
    )
    assert rows[0][1] == rows[1][1] == time(1, 30)
    assert rows[0][2] == rows[1][2] == 6
    assert (rows[1][0] - rows[0][0]).total_seconds() == 3600
    assert rows[0][0].tzinfo is not None
    assert rows[0][3] == "2026-11-01T01:30:00.000000-04:00"
    assert rows[1][3] == "2026-11-01T01:30:00.000000-05:00"
    for row in rows:
        parsed = datetime.fromisoformat(row[3])
        assert parsed.tzinfo is not None
        assert parsed.astimezone(UTC) == row[0]
    assert fetch(
        modeled,
        "select observed_at_local from fct_wait_observation where ride_id=201 order by observed_at",
    ) == [(rows[0][3],), (rows[1][3],)]
    assert (
        str(fetch(modeled, "select local_date from fact_wait_observation where ride_id=202")[0][0])
        == "2026-10-31"
    )


@pytest.mark.integration
def test_backtest_never_trains_on_future_dates(modeled: tuple[Settings, Path]) -> None:
    row = fetch(
        modeled,
        "select observed_wait_minutes,predicted_wait_minutes,latest_training_date,training_days from int_backtest_predictions where ride_id=301 and local_date='2026-11-01'",
    )[0]
    assert row[:2] == (140.0, 70.0)
    assert str(row[2]) == "2026-10-25"
    assert row[3] == 3
    assert fetch(
        modeled,
        "select count(*) from int_backtest_predictions where latest_training_date>=local_date",
    ) == [(0,)]
    assert fetch(modeled, "select count(*) from mart_forecast where support_count<3") == [(0,)]
    assert fetch(modeled, "select count(*) from mart_forecast where ride_id=102") == [(0,)]


@pytest.mark.integration
def test_forecast_quality_gate_accepts_constant_training_history(
    modeled: tuple[Settings, Path],
) -> None:
    # Execute the actual dbt quality test; only dbt ref/var resolution is stubbed.
    test_path = Path(__file__).resolve().parents[1] / "dbt/tests/assert_forecast_valid.sql"
    sql = (
        Environment(undefined=StrictUndefined)
        .from_string(test_path.read_text())
        .render(ref=lambda name: name, var=lambda name: {"max_wait_minutes": 600}[name])
    )
    assert fetch(modeled, sql) == []
    # A constant history forecasts exactly that value, with a zero-width band.
    assert fetch(
        modeled,
        "select ride_id,support_count,predicted_wait_minutes,lower_wait_minutes,upper_wait_minutes from mart_forecast where park_id=5 and forecast_local_date='2026-11-01' order by ride_id",
    ) == [(501, 3, 3.0, 3.0, 3.0), (502, 7, 5 / 3, 5 / 3, 5 / 3)]


@pytest.mark.integration
def test_materialized_models_do_not_store_naive_datetimes(modeled: tuple[Settings, Path]) -> None:
    assert (
        fetch(
            modeled,
            """select c.table_name,c.column_name,c.data_type
        from information_schema.columns c join information_schema.tables t
        using(table_catalog,table_schema,table_name)
        where t.table_type='BASE TABLE' and c.data_type in ('TIMESTAMP','TIMESTAMP_MS','TIMESTAMP_NS','TIMESTAMP_S')""",
        )
        == []
    )


@pytest.mark.integration
def test_unknown_state_is_preserved_and_conflicts_with_later_known_state(
    modeled: tuple[Settings, Path],
) -> None:
    assert fetch(
        modeled,
        "SELECT is_open,wait_minutes,is_unknown,is_outlier,source_conflict,poll_count FROM fact_wait_observation WHERE ride_id=401",
    ) == [(None, None, True, False, True, 2)]
    assert fetch(
        modeled,
        "SELECT sum(interval_minutes),sum(estimated_downtime_minutes) FROM int_ride_intervals WHERE ride_id=401",
    ) == [(0.0, 0.0)]
    assert fetch(modeled, "SELECT count(*) FROM int_forecast_training WHERE ride_id=401") == [(0,)]


@pytest.mark.integration
def test_crowd_percentile_handles_ties_and_fixed_basket(modeled: tuple[Settings, Path]) -> None:
    assert fetch(
        modeled, "select historical_percentile from int_ride_wait_distribution where ride_id=102"
    ) == [(50.0,)]
    assert fetch(modeled, "select count(*) from int_comparison_basket where ride_id=17522") == [
        (0,)
    ]
    assert fetch(
        modeled, "select count(*) from mart_park_daily where crowd_index not between 0 and 100"
    ) == [(0,)]


@pytest.mark.integration
def test_cross_park_id_collision_retains_requested_grain(modeled: tuple[Settings, Path]) -> None:
    assert fetch(
        modeled,
        """select park_id,poll_count,park_collision from fact_wait_observation
        where ride_id=301 and source_updated_at='2026-10-05T14:00:00Z'""",
    ) == [(3, 2, True)]
    assert fetch(
        modeled,
        "select count(*) from int_forecast_training where ride_id=301 and local_date='2026-10-05'",
    ) == [(0,)]


def test_failed_build_never_replaces_published_snapshot(
    modeled: tuple[Settings, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    settings, published = modeled
    pointer_before = (settings.warehouse_dir / "current.json").read_bytes()

    def fail(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("injected dbt failure")

    monkeypatch.setattr("ridequeues.warehouse._run_dbt", fail)
    with pytest.raises(RuntimeError, match="injected"):
        build_warehouse(settings)
    assert (settings.warehouse_dir / "current.json").read_bytes() == pointer_before
    assert published_database(settings) == published
    assert published.is_file()


def test_pointer_rejects_path_traversal(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path)
    settings.warehouse_dir.mkdir()
    (settings.warehouse_dir / "current.json").write_text(
        json.dumps({"database": "../escape.duckdb"}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Invalid"):
        published_database(settings)


FRESHNESS_TEST = Path(__file__).resolve().parents[1] / "dbt/tests/assert_fresh_collection.sql"
NO_OBSERVATIONS = "No ride observations in warehouse"
PARK_BEHIND = "Collection missing or more than 30 minutes behind the newest attempt"
COLLECTION_STOPPED = "Newest collection attempt is more than 3 hours older than the build clock"


def freshness_failures(connection: duckdb.DuckDBPyConnection) -> list[tuple[int | None, str]]:
    # Execute the actual dbt test SQL; only dbt relation/config resolution is stubbed.
    sql = (
        Environment(undefined=StrictUndefined)
        .from_string(FRESHNESS_TEST.read_text())
        .render(ref=lambda name: name, config=lambda **kwargs: "")
    )
    rows = connection.execute(sql).fetchall()
    return sorted(rows, key=lambda row: (row[0] is None, row[0] or 0, row[1]))


# Each park: (park_id, minutes its last success is behind the build's newest attempt or None
# if never collected, minutes from that newest attempt to the build clock, expected_poll).
@pytest.mark.parametrize(
    ("has_observation", "parks", "expected"),
    [
        pytest.param(False, [], [(None, NO_OBSERVATIONS)], id="empty-warehouse"),
        pytest.param(False, [(1, 0, 0, True)], [(None, NO_OBSERVATIONS)], id="no-observations"),
        pytest.param(True, [(1, None, 0, True)], [(1, PARK_BEHIND)], id="never-collected"),
        pytest.param(True, [(1, 31, 0, True)], [(1, PARK_BEHIND)], id="31-minutes-behind"),
        pytest.param(True, [(1, 30, 0, True)], [], id="30-minutes-behind"),
        # A long build: everything was fresh when raw was snapshotted an hour earlier.
        pytest.param(True, [(1, 0, 60, True), (2, 5, 60, True)], [], id="60-minutes-old-at-build"),
        pytest.param(
            True, [(1, 0, 5, True), (2, 45, 5, True)], [(2, PARK_BEHIND)], id="one-park-behind"
        ),
        pytest.param(
            True,
            [(1, 0, 240, True), (2, 0, 240, True)],
            [(None, COLLECTION_STOPPED)],
            id="collector-stopped",
        ),
        pytest.param(True, [(1, 0, 180, True)], [], id="exactly-3-hours"),
        pytest.param(True, [(1, 0, 5, True), (2, 45, 5, False)], [], id="paused-park-ignored"),
        pytest.param(True, [(1, 45, 240, False)], [], id="only-paused-parks-stopped"),
    ],
)
def test_freshness_guard_measures_parks_against_the_builds_newest_collection(
    has_observation: bool,
    parks: list[tuple[int, int | None, int, bool]],
    expected: list[tuple[int | None, str]],
) -> None:
    newest = datetime(2026, 11, 1, 12, tzinfo=UTC)
    with duckdb.connect() as connection:
        connection.execute(
            "CREATE TABLE mart_data_health (park_id BIGINT, last_collected_at TIMESTAMPTZ, collection_age_minutes DOUBLE, minutes_behind_newest DOUBLE, snapshot_age_minutes DOUBLE, expected_poll BOOLEAN)"
        )
        connection.execute("CREATE TABLE fact_wait_observation (ride_id BIGINT)")
        if has_observation:
            connection.execute("INSERT INTO fact_wait_observation VALUES (101)")
        for park_id, behind, snapshot_age, expected_poll in parks:
            collected = None if behind is None else newest - timedelta(minutes=behind)
            # Wall-clock age, which the guard must not use: it grows while a build runs.
            age = None if behind is None else behind + snapshot_age
            connection.execute(
                "INSERT INTO mart_data_health VALUES (?, ?, ?, ?, ?, ?)",
                [park_id, collected, age, behind, snapshot_age, expected_poll],
            )
        assert freshness_failures(connection) == expected


def live_health_build(
    data_dir: Path, newest_minutes_ago: int, behind: dict[int, int], *, failing: bool = False
) -> Path:
    """Build on the wall clock (not demo) with the newest poll this many minutes old.

    Park 3 is paused in the registry; every park in `behind` gets one successful poll
    that many minutes before the newest one. With `failing`, the source is down but the
    collector keeps running: every 5 minutes after that success, up to the newest poll,
    the park gets a failed HTTP 503 poll.
    """
    settings = Settings(data_dir=data_dir)
    initialize_raw(settings)
    initialize_optional_raw(settings)
    newest = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=newest_minutes_ago)
    park = {
        "operator": "Fixture",
        "operator_id": 1,
        "country": "Fixture",
        "continent": "Fixture",
        "lat": 40.0,
        "lon": -74.0,
        "timezone": "UTC",
        "observed_at": newest - timedelta(days=1),
        "is_demo": False,
    }
    parks = [{**park, "park_id": park_id, "name": f"Live park {park_id}"} for park_id in (1, 2, 3)]
    rows: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    for park_id, minutes in behind.items():
        at = newest - timedelta(minutes=minutes)
        cycle = f"{park_id}-{at.isoformat()}"
        rows.append(
            {
                "cycle_id": cycle,
                "park_id": park_id,
                "ride_id": park_id * 100 + 1,
                "ride_name": f"Ride {park_id}",
                "land_id": None,
                "land_name": None,
                "observed_at": at,
                "source_updated_at": at,
                "wait_minutes": 10,
                "is_open": True,
                "is_demo": False,
                "payload_json": None,
            }
        )
        logs.append(
            {
                "cycle_id": cycle,
                "park_id": park_id,
                "observed_at": at,
                "http_status": 200,
                "ride_count": 1,
                "duration_ms": 1.0,
                "error": None,
                "is_demo": False,
            }
        )
        failed_at = at + timedelta(minutes=5)
        while failing and failed_at <= newest:
            logs.append(
                {
                    "cycle_id": f"{park_id}-{failed_at.isoformat()}",
                    "park_id": park_id,
                    "observed_at": failed_at,
                    "http_status": 503,
                    "ride_count": 0,
                    "duration_ms": 1.0,
                    "error": "HTTPStatusError: 503 Service Unavailable",
                    "is_demo": False,
                }
            )
            failed_at += timedelta(minutes=5)
    registry = {
        "park_id": 3,
        "source_name": "Live park 3",
        "display_name": "Paused live park",
        "operator": "Fixture",
        "country": "Fixture",
        "continent": "Fixture",
        "lat": 40.0,
        "lon": -74.0,
        "timezone": "UTC",
        "source_lat": 40.0,
        "source_lon": -74.0,
        "source_timezone": "UTC",
        "enabled": False,
        "available": True,
        "geography_flags_json": "[]",
        "observed_at": newest - timedelta(days=1),
        "is_demo": False,
    }
    for name, records, schema in (
        ("parks", parks, PARKS_SCHEMA),
        ("wait_times", rows, WAIT_TIMES_SCHEMA),
        ("collection_log", logs, COLLECTION_LOG_SCHEMA),
        ("park_registry", [registry], OPTIONAL_SCHEMAS["park_registry"]),
    ):
        pq.write_table(
            pa.Table.from_pylist(records, schema=schema),
            settings.raw_dir / name / "fixture.parquet",
        )
    return build_warehouse(settings)


@pytest.mark.integration
def test_live_health_survives_a_long_build_and_flags_the_lagging_park(tmp_path: Path) -> None:
    # Raw was snapshotted an hour before dbt ran: park 1 was current, park 2 lagged 45 minutes.
    database = live_health_build(tmp_path, 60, {1: 0, 2: 45, 3: 45})
    with duckdb.connect(str(database), read_only=True) as connection:
        health = connection.execute(
            """select park_id,minutes_behind_newest,snapshot_age_minutes,collection_age_minutes,
            collection_status from mart_data_health order by park_id"""
        ).fetchall()
        assert [(row[0], row[1], row[4]) for row in health] == [
            # The live board still ages readings by the wall clock, so park 1's rides are stale.
            (1, 0.0, "Source stale"),
            (2, 45.0, "Collection overdue"),
            (3, 45.0, "Paused or unavailable"),
        ]
        for _, behind, snapshot_age, collection_age, _ in health:
            assert 60 <= snapshot_age < 75
            assert collection_age == pytest.approx(behind + snapshot_age, abs=1 / 60)
        assert freshness_failures(connection) == [(2, PARK_BEHIND)]


@pytest.mark.integration
def test_live_health_flags_every_park_when_every_poll_fails(tmp_path: Path) -> None:
    # The source has been down for 90 minutes while the collector kept polling, and raw was
    # snapshotted an hour before dbt ran. Failed polls still advance the newest attempt, so
    # both parks fall behind it; measuring against the newest success would hide the outage.
    database = live_health_build(tmp_path, 60, {1: 90, 2: 90}, failing=True)
    with duckdb.connect(str(database), read_only=True) as connection:
        health = connection.execute(
            """select park_id,minutes_behind_newest,failed_polls,collection_status,
            snapshot_age_minutes from mart_data_health where expected_poll order by park_id"""
        ).fetchall()
        assert [row[:4] for row in health] == [
            (1, 90.0, 18, "Collection overdue"),
            (2, 90.0, 18, "Collection overdue"),
        ]
        assert all(60 <= row[4] < 75 for row in health)
        assert freshness_failures(connection) == [(1, PARK_BEHIND), (2, PARK_BEHIND)]


@pytest.mark.integration
def test_live_health_reports_a_stopped_collector_once(tmp_path: Path) -> None:
    database = live_health_build(tmp_path, 240, {1: 0, 2: 0, 3: 0})
    with duckdb.connect(str(database), read_only=True) as connection:
        assert connection.execute(
            "select park_id,collection_status from mart_data_health order by park_id"
        ).fetchall() == [
            (1, "Collection stopped"),
            (2, "Collection stopped"),
            (3, "Paused or unavailable"),
        ]
        assert freshness_failures(connection) == [(None, COLLECTION_STOPPED)]
