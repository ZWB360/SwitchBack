"""Lossless compaction and incremental/full rebuild equivalence on late data."""

from __future__ import annotations

import hashlib
import shutil
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ridequeues.compaction import compact_raw, compacted_batches, verify_batch
from ridequeues.config import Settings
from ridequeues.ingestion.contracts import OPTIONAL_SCHEMAS, initialize_optional_raw
from ridequeues.ingestion.storage import (
    COLLECTION_LOG_SCHEMA,
    PARKS_SCHEMA,
    WAIT_TIMES_SCHEMA,
    initialize_raw,
)
from ridequeues.warehouse import build_warehouse

BASE = datetime(2026, 9, 1, 10, tzinfo=UTC)
SCHEMAS = {
    "parks": PARKS_SCHEMA,
    "wait_times": WAIT_TIMES_SCHEMA,
    "collection_log": COLLECTION_LOG_SCHEMA,
    **OPTIONAL_SCHEMAS,
}


def _write(settings: Settings, dataset: str, label: str, rows: list[dict[str, Any]]) -> Path:
    path = settings.raw_dir / dataset / f"{label}.parquet"
    assert not path.exists()
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[dataset]), path)
    return path


def _park(settings: Settings) -> None:
    initialize_raw(settings)
    _write(
        settings,
        "parks",
        "catalogue",
        [
            {
                "park_id": 601,
                "name": "Fixture park",
                "operator": "Fixture",
                "operator_id": 1,
                "country": "Fixture",
                "continent": "Fixture",
                "lat": 1.0,
                "lon": 1.0,
                "timezone": "UTC",
                "observed_at": BASE,
                "is_demo": settings.is_demo,
            }
        ],
    )


def _poll(
    settings: Settings,
    minute: int,
    rides: list[tuple[int, str, bool | None, int | None, int | None]],
    *,
    audit: bool = True,
    failed: bool = False,
) -> None:
    at = BASE + timedelta(minutes=minute)
    if rides:
        _write(
            settings,
            "wait_times",
            f"poll-{minute}",
            [
                {
                    "cycle_id": f"cycle-{minute}",
                    "park_id": 601,
                    "ride_id": ride_id,
                    "ride_name": name,
                    "land_id": None,
                    "land_name": None,
                    "observed_at": at,
                    "source_updated_at": BASE + timedelta(minutes=source)
                    if source is not None
                    else None,
                    "wait_minutes": wait,
                    "is_open": opened,
                    "is_demo": settings.is_demo,
                    "payload_json": None,
                }
                for ride_id, name, opened, wait, source in rides
            ],
        )
    if audit:
        _audit(settings, minute, len(rides), failed=failed)


def _audit(settings: Settings, minute: int, count: int, *, failed: bool = False) -> None:
    _write(
        settings,
        "collection_log",
        f"audit-{minute}",
        [
            {
                "cycle_id": f"cycle-{minute}",
                "park_id": 601,
                "observed_at": BASE + timedelta(minutes=minute),
                "http_status": 503 if failed else 200,
                "ride_count": count,
                "duration_ms": 1.0,
                "error": "failure" if failed else None,
                "is_demo": settings.is_demo,
            }
        ],
    )


def _rows(database: Path, table: str) -> list[Any]:
    with duckdb.connect(str(database), read_only=True) as connection:
        connection.execute("SET TimeZone='UTC'")
        return connection.execute(f"SELECT * FROM {table} ORDER BY ALL").fetchall()


def test_compaction_preserves_poll_rows_provenance_and_late_files(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path, is_demo=True, compaction_batch_files=2)
    _park(settings)
    _poll(settings, 0, [(701, "Ride", True, 10, 0)])
    _poll(settings, 5, [(701, "Ride", True, 10, 0)])
    originals = {
        p: hashlib.sha256(p.read_bytes()).hexdigest() for p in settings.raw_dir.rglob("*.parquet")
    }
    first = compact_raw(settings)
    assert first["new_files"] == len(originals)
    assert compact_raw(settings)["new_files"] == 0
    with sqlite3.connect(first["manifest"]) as manifest:
        assert manifest.execute("SELECT count(*) FROM source_files").fetchone()[0] == len(originals)
    batches = [
        b["absolute_path"] for b in compacted_batches(settings) if b["dataset"] == "wait_times"
    ]
    with duckdb.connect() as connection:
        assert connection.read_parquet(batches).count("*").fetchone()[0] == 2
    _poll(settings, 2, [(701, "Ride", True, 15, 2)])
    late = compact_raw(settings)
    assert late["new_files"] == 2
    assert late["new_rows"] == 2
    assert all(
        hashlib.sha256(p.read_bytes()).hexdigest() == digest for p, digest in originals.items()
    )


def test_compaction_rejects_mixed_demo_and_live_rows(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path, is_demo=True)
    _park(settings)
    other_mode = settings.model_copy(update={"is_demo": False})
    _poll(other_mode, 0, [(701, "Ride", True, 10, 0)])
    with pytest.raises(ValueError, match="another live/demo namespace"):
        compact_raw(settings)


def test_compaction_detects_modified_evidence_and_corrupted_batches(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path, is_demo=True)
    _park(settings)
    _poll(settings, 0, [(701, "Ride", True, 10, 0)])
    compact_raw(settings)
    batch = next(row for row in compacted_batches(settings) if row["row_count"] > 0)
    verify_batch(batch)
    batch_path = Path(batch["absolute_path"])
    batch_path.write_bytes(batch_path.read_bytes() + b"corrupted")
    with pytest.raises(ValueError, match="checksum"):
        verify_batch(batch)
    source = settings.raw_dir / "wait_times" / "poll-0.parquet"
    source.write_bytes(source.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="immutable source changed"):
        compact_raw(settings)


@pytest.mark.integration
def test_incremental_matches_full_after_conflict_retirement_and_late_audit(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "incremental", is_demo=True)
    _park(settings)
    _poll(
        settings,
        0,
        [
            (701, "Alpha", True, 10, 0),
            (702, "Beta", True, 20, 0),
            (703, "Unavailable", None, None, None),
        ],
    )
    _poll(
        settings,
        5,
        [
            (701, "Alpha", True, 10, 0),
            (702, "Beta", False, 0, 5),
            (703, "Unavailable", None, None, None),
        ],
    )
    first = build_warehouse(settings, refresh_history=True)
    _poll(settings, 10, [(701, "Alpha", True, 30, 0), (703, "Unavailable", True, None, None)])
    _poll(settings, 12, [(701, "Alpha", True, 25, 12), (702, "Renamed", True, 25, 12)], audit=False)
    _poll(settings, 15, [(701, "Alpha", True, 25, 15), (702, "Renamed", True, 25, 15)])
    _poll(settings, 20, [], failed=True)
    _poll(settings, 45, [(701, "Alpha", True, 40, 45), (702, "Renamed", True, 30, 45)])
    second = build_warehouse(settings, refresh_history=True)
    with duckdb.connect(str(second), read_only=True) as connection:
        assert connection.execute(
            "SELECT count(*),sum(poll_count) FROM fact_wait_observation WHERE ride_id=703 AND source_timestamp_missing AND is_unknown AND NOT is_outlier"
        ).fetchone() == (3, 3)
        assert connection.execute(
            "SELECT sum(interval_minutes),sum(estimated_downtime_minutes) FROM int_ride_intervals WHERE ride_id=703"
        ).fetchone() == (0.0, 0.0)
        assert connection.execute(
            "SELECT count(*) FROM int_ride_intervals WHERE ride_id=703 AND seasonally_closed"
        ).fetchone() == (0,)
        assert connection.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (
            True,
        )
        assert connection.execute(
            "SELECT count(*) FROM fact_wait_observation WHERE source_updated_at=?",
            [BASE + timedelta(minutes=12)],
        ).fetchone() == (0,)
        assert connection.execute(
            "SELECT poll_count,wait_minutes,source_conflict FROM fact_wait_observation WHERE ride_id=701 AND source_updated_at=?",
            [BASE],
        ).fetchone() == (3, 10, True)
    # Only the audit arrives now. It changes an earlier SCD boundary and existing fact FKs.
    _audit(settings, 12, 2)
    third = build_warehouse(settings, refresh_history=True)
    with duckdb.connect(str(third), read_only=True) as connection:
        assert connection.execute("SELECT files_loaded FROM warehouse_metadata").fetchone() == (1,)
    reference = settings.model_copy(update={"data_dir": tmp_path / "full"})
    shutil.copytree(settings.raw_dir, reference.raw_dir)
    full = build_warehouse(reference, refresh_history=True)
    for table in (
        "stg_wait_times",
        "stg_collection_log",
        "int_complete_polls",
        "dim_ride",
        "fact_wait_observation",
        "int_ride_intervals",
        "mart_downtime_episodes",
        "mart_ride_daily",
        "mart_park_daily",
        "mart_live_board",
    ):
        assert _rows(third, table) == _rows(full, table), table
    assert first.is_file() and second.is_file()
    no_change = build_warehouse(settings, refresh_history=False)
    with duckdb.connect(str(no_change), read_only=True) as connection:
        assert connection.execute(
            "SELECT files_loaded,raw_rows_loaded,incremental FROM warehouse_metadata"
        ).fetchone() == (0, 0, True)
    assert _rows(no_change, "fact_wait_observation") == _rows(third, "fact_wait_observation")


@pytest.mark.integration
def test_registry_correction_restates_local_time_and_curated_comparisons(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "incremental", is_demo=True)
    _park(settings)
    _poll(settings, 0, [(701, "Original", True, 10, 0), (702, "Other", True, 20, 0)])
    _poll(settings, 5, [(701, "Original", True, 10, 5), (702, "Other", True, 20, 5)])
    first = build_warehouse(settings)
    initialize_optional_raw(settings)
    registry = {
        "park_id": 601,
        "source_name": "Fixture park",
        "display_name": "Reviewed park",
        "operator": "Fixture",
        "country": "United States",
        "continent": "North America",
        "lat": 33.8,
        "lon": -117.9,
        "timezone": "America/Los_Angeles",
        "source_lat": 1.0,
        "source_lon": 1.0,
        "source_timezone": "UTC",
        "enabled": True,
        "available": True,
        "geography_flags_json": '["Coordinates reviewed"]',
        "observed_at": BASE + timedelta(minutes=3),
        "is_demo": True,
    }
    _write(
        settings,
        "park_registry",
        "edited",
        [
            registry,
            {**registry, "park_id": 602, "display_name": "Paused park", "enabled": False},
            {**registry, "park_id": 603, "display_name": "Never attempted"},
        ],
    )
    _write(
        settings,
        "ride_overrides",
        "edited",
        [
            {
                "park_id": 601,
                "ride_id": 701,
                "ride_name": "Reviewed ride",
                "land_name": "Reviewed land",
                "ride_type": "Separate queue",
                "include_in_comparison": False,
                "actor": "Fixture reviewer",
                "reason": "Confirmed alternate queue",
                "observed_at": BASE + timedelta(minutes=3),
                "is_demo": True,
            }
        ],
    )
    # An issue time after the warehouse clock must not become available early.
    weather = {
        "park_id": 601,
        "valid_at": BASE,
        "observed_at": BASE,
        "available_at": BASE,
        "source": "Fixture forecast",
        "dataset_kind": "forecast",
        "temperature_c": 20.0,
        "precipitation_mm": 0.0,
        "wind_speed_kph": 10.0,
        "weather_code": 0,
        "lat": 33.8,
        "lon": -117.9,
        "is_demo": True,
    }
    _write(
        settings,
        "weather",
        "forecast",
        [weather, {**weather, "temperature_c": 99.0, "available_at": BASE + timedelta(minutes=6)}],
    )
    _write(
        settings,
        "holidays",
        "calendar",
        [
            {
                "country_code": "US",
                "local_date": BASE.date(),
                "name": "Fixture holiday",
                "local_name": "Fixture holiday",
                "holiday_type": "Public",
                "is_national": True,
                "subdivisions_json": None,
                "observed_at": BASE,
                "available_at": BASE,
                "source": "Fixture calendar",
                "is_demo": True,
            }
        ],
    )
    _write(
        settings,
        "operating_hours",
        "schedule",
        [
            {
                "park_id": 601,
                "provider_entity_id": "fixture",
                "local_date": BASE.date(),
                "opens_at": BASE,
                "closes_at": BASE + timedelta(hours=8),
                "entry_type": "OPERATING",
                "timezone": "America/Los_Angeles",
                "source": "Fixture published schedule",
                "verified": True,
                "observed_at": BASE,
                "available_at": BASE,
                "is_demo": True,
            }
        ],
    )
    changed = build_warehouse(settings, refresh_history=False)
    with duckdb.connect(str(changed), read_only=True) as c:
        assert c.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (True,)
        assert c.execute(
            "SELECT distinct observed_at_local FROM fact_wait_observation WHERE observed_at=?",
            [BASE],
        ).fetchone() == ("2026-09-01T03:00:00.000000-07:00",)
        assert c.execute(
            "SELECT ride_name,source_ride_name,include_in_comparison FROM dim_ride WHERE ride_id=701 AND is_current"
        ).fetchone() == ("Reviewed ride", "Original", False)
        assert c.execute(
            "SELECT rides_seen FROM int_park_polls ORDER BY observed_at"
        ).fetchall() == [(1,), (1,)]
        assert c.execute(
            "SELECT park_id,expected_poll,collection_status FROM mart_data_health WHERE park_id>601 ORDER BY park_id"
        ).fetchall() == [(602, False, "Paused or unavailable"), (603, True, "Never attempted")]
        assert c.execute("SELECT temperature_c FROM mart_weather_current").fetchone() == (20.0,)
        assert c.execute("SELECT count(*) FROM mart_park_holidays").fetchone() == (3,)
        assert c.execute("SELECT usable_for_planning FROM mart_operating_hours").fetchone() == (
            True,
        )
    assert first.is_file()
    reference = settings.model_copy(update={"data_dir": tmp_path / "full"})
    shutil.copytree(settings.raw_dir, reference.raw_dir)
    full = build_warehouse(reference)
    for table in (
        "stg_wait_times",
        "dim_park",
        "dim_ride",
        "fact_wait_observation",
        "mart_live_board",
        "mart_park_daily",
        "mart_data_health",
        "mart_forecast_horizons",
    ):
        assert _rows(changed, table) == _rows(full, table), table


def test_incomplete_restore_cannot_publish(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path)
    (tmp_path / ".restore-incomplete").write_text("in progress")
    with pytest.raises(ValueError, match="restore is incomplete"):
        build_warehouse(settings)
    assert not settings.warehouse_dir.exists()
