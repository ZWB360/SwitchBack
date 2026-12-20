from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from ridequeues.api import create_app
from ridequeues.config import Settings


@pytest.fixture
def api_settings(tmp_path: Path) -> Settings:
    settings = Settings(_env_file=None, data_dir=tmp_path, api_key="test-private-key")
    versions = settings.warehouse_dir / "versions"
    versions.mkdir(parents=True)
    database = versions / "api-test.duckdb"
    with duckdb.connect(str(database)) as db:
        db.execute(
            "create table warehouse_metadata as select 'api-test' AS version, current_timestamp built_at, false is_demo"
        )
        db.execute(
            "create table dim_park as select 6 park_id, 'Magic Kingdom' park_name, 'United States' country, 'North America' continent"
        )
        db.execute(
            "create table mart_data_health as select 6 park_id, 1 history_days, current_timestamp last_collected_at, 1 rides_seen"
        )
        db.execute(
            "create table mart_live_board as select 6 park_id, 100 ride_id, 20 wait_minutes, true is_open, false is_stale, current_timestamp observed_at"
        )
        db.execute(
            "create table mart_park_daily as select 6 park_id, date '2026-09-09' local_date, 20.0 avg_wait_minutes"
        )
        db.execute("""create table fact_wait_observation as select 100 ride_id, 6 park_id,
            timestamptz '2026-09-09 12:00:00+00' observed_at,
            timestamptz '2026-09-09 11:59:00+00' source_updated_at, 20 wait_minutes,
            true is_open,date '2026-09-09' local_date,false is_stale,false is_outlier,
            2 poll_count,false is_demo""")
        db.execute(
            "create table mart_forecast as select 6 park_id,100 ride_id,date '2026-09-10' forecast_local_date,40 slot_index,25.0 predicted_wait_minutes"
        )
        db.execute("""create table mart_forecast_horizons as select 6 park_id,100 ride_id,
            15 horizon_minutes,'persistence' model_name,20.0 predicted_wait_minutes""")
        db.execute("""create table mart_forecast_evaluation as select 6 park_id,100 ride_id,
            15 horizon_minutes,'persistence' model_name,3.0 mae_minutes,12 test_points""")
    (settings.warehouse_dir / "current.json").write_text(
        json.dumps({"database": database.name}), encoding="utf-8"
    )
    return settings


def test_api_protects_data_and_keeps_health_public(api_settings: Settings) -> None:
    with TestClient(create_app(api_settings)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/v1/parks").status_code == 401
        assert client.get("/v1/parks", headers={"X-API-Key": "wrong"}).status_code == 401
        response = client.get("/v1/parks", headers={"X-API-Key": api_settings.api_key})
    assert response.status_code == 200
    assert response.json()["data"][0]["park_id"] == 6
    assert response.json()["is_demo"] is False
    assert response.headers["X-RideQueues-Version"] == "api-test"
    assert "private" in response.headers["Cache-Control"]


def test_api_binds_filters_and_enforces_bounds(api_settings: Settings) -> None:
    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        assert client.get("/v1/parks", params={"search": "' OR 1=1 --"}).json()["count"] == 0
        assert client.get("/v1/parks", params={"continent": "Europe"}).json()["count"] == 0
        assert client.get("/v1/parks/6/observations?limit=1000000").status_code == 422
        assert client.get("/v1/parks/6/observations?offset=-1").status_code == 422
        assert client.get("/v1/parks/6/daily?start=2025-01-01&end=2026-09-09").status_code == 422
        assert client.get("/v1/parks/6/daily?start=2026-09-10&end=2026-09-09").status_code == 422


def test_api_observations_are_utc_and_do_not_expose_raw_payloads(api_settings: Settings) -> None:
    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        body = client.get("/v1/parks/6/observations?start=2026-09-09&end=2026-09-09").json()
        assert body["count"] == 1
        row = body["data"][0]
        assert row["observed_at"].endswith(("Z", "+00:00"))
        assert "payload_json" not in row and row["poll_count"] == 2
        for endpoint in ["rides", "daily?start=2026-09-09&end=2026-09-09", "forecasts"]:
            assert client.get(f"/v1/parks/6/{endpoint}").status_code == 200
        assert client.get("/v1/data-health").status_code == 200


def test_api_missing_publication_is_actionable_without_path_disclosure(tmp_path: Path) -> None:
    with TestClient(create_app(Settings(_env_file=None, data_dir=tmp_path))) as client:
        assert client.get("/health").status_code == 503
        response = client.get("/v1/parks")
    assert response.status_code == 503 and str(tmp_path) not in response.text


def test_forecast_api_preserves_model_identity_and_enforces_filters(api_settings: Settings) -> None:
    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        prediction = client.get("/v1/parks/6/forecast-horizons?model=persistence").json()
        assert prediction["data"][0]["horizon_minutes"] == 15
        assert client.get("/v1/parks/6/forecast-horizons?model=seasonal").json()["count"] == 0
        assert client.get("/v1/parks/6/forecast-horizons?model=invalid").status_code == 422
        assert client.get("/v1/parks/6/forecast-evaluation?ride_id=101").json()["count"] == 0
        assert client.get("/v1/parks/6/forecast-evaluation").json()["data"][0]["mae_minutes"] == 3


def test_mobile_pwa_routes_serve_shell_without_leaking_api_key(api_settings: Settings) -> None:
    with TestClient(create_app(api_settings)) as client:
        root = client.get("/", follow_redirects=False)
        assert root.status_code == 307 and root.headers["location"] == "/app"
        app_page = client.get("/app")
        assert app_page.status_code == 200 and "SWITCHBACK" in app_page.text
        assert api_settings.api_key not in app_page.text
        cfg = client.get("/app/config")
        assert cfg.status_code == 200
        body = cfg.json()
        assert body["requires_api_key"] is True
        assert body["favorite_park_ids"] == []
        assert isinstance(body["tracked_park_ids"], list)
        assert api_settings.api_key not in cfg.text
        manifest = client.get("/manifest.webmanifest")
        assert manifest.status_code == 200 and manifest.json()["short_name"] == "SwitchBack"
        sw = client.get("/sw.js")
        assert sw.status_code == 200 and "switchback-pwa" in sw.text
        icon = client.get("/icon.svg")
        assert icon.status_code == 200 and "<svg" in icon.text


def test_ride_history_returns_daily_and_hourly_buckets(api_settings: Settings) -> None:
    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        res = client.get("/v1/parks/6/rides/100/history?days=7")
        assert res.status_code == 200
        body = res.json()
        assert body["days"] == 7
        assert len(body["daily"]) == 1
        assert body["daily"][0]["avg_wait"] == 20
        assert body["daily"][0]["peak_wait"] == 20
        assert len(body["hourly"]) == 1
        assert body["hourly"][0]["wait_minutes"] == 20
        assert client.get("/v1/parks/6/rides/100/history?days=99").status_code == 422


def test_live_endpoint_exposes_park_context_weather_hours_and_typical(
    api_settings: Settings,
) -> None:
    from datetime import UTC, datetime, timedelta

    now = datetime.now(UTC)
    with duckdb.connect(str(api_settings.warehouse_dir / "versions" / "api-test.duckdb")) as db:
        db.execute(
            """create table mart_weather_current as
               select 6 park_id, current_timestamp valid_at, 20.0 temperature_c, 0 weather_code, 0.0 precipitation_mm"""
        )
        db.execute(
            """create table mart_operating_hours as
               select 6 park_id, current_date local_date, ? opens_at, ? closes_at,
                      'OPERATING' entry_type, 'America/New_York' timezone""",
            [now - timedelta(hours=1), now + timedelta(hours=4)],
        )
        for day_offset in (1, 2, 3):
            ts = now - timedelta(days=day_offset)
            db.execute(
                """insert into fact_wait_observation values
                   (100, 6, ?, ?, 40, true, ?, false, false, 1, false)""",
                [ts, ts, ts.date()],
            )
    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        res = client.get("/v1/parks/6/live")
        assert res.status_code == 200
        body = res.json()
        ctx = body["park_context"]
        assert ctx["weather"]["temp_f"] == 68
        assert ctx["weather"]["condition"] == "Clear"
        assert ctx["hours"]["is_within_hours"] is True
        assert ctx["hours"]["today_label"] is not None
        assert ctx["crowd_baseline"]["typical_median_wait"] == 40
        assert ctx["crowd_baseline"]["typical_days"] >= 2
        assert ctx["crowd_baseline"]["delta_pct"] == -50
        ride = body["data"][0]
        assert ride["typical_wait_minutes"] == 40
        assert ride["typical_delta_minutes"] == -20


def test_live_raw_tail_overlay_and_today_series(api_settings: Settings) -> None:
    from datetime import UTC, datetime, timedelta

    from ridequeues.ingestion.storage import write_wait_times

    now = datetime.now(UTC) + timedelta(minutes=2)
    earlier = now - timedelta(minutes=15)
    for ts, wait in [(earlier, 45), (now, 30)]:
        write_wait_times(
            [
                {
                    "cycle_id": "c1",
                    "park_id": 6,
                    "ride_id": 100,
                    "ride_name": "Space Mountain",
                    "land_name": "Tomorrowland",
                    "land_id": 1,
                    "observed_at": ts,
                    "source_updated_at": ts,
                    "wait_minutes": wait,
                    "is_open": True,
                    "is_demo": False,
                    "payload_json": "{}",
                }
            ],
            api_settings,
            park_id=6,
            observed_at=ts,
            cycle_id="c1",
        )

    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        live = client.get("/v1/parks/6/live")
        assert live.status_code == 200
        body = live.json()
        assert body["live_source"] == "raw_tail"
        assert body["count"] == 1
        row = body["data"][0]
        assert row["ride_name"] == "Space Mountain"
        assert row["wait_minutes"] == 30
        assert row["wait_change_15m"] == -15

        today = client.get("/v1/parks/6/rides/100/today?hours=12")
        assert today.status_code == 200
        series = today.json()
        assert series["source"] == "raw_tail"
        assert [p["wait_minutes"] for p in series["data"]] == [45, 30]


def test_actual_waits_endpoints_and_live_summary(api_settings: Settings) -> None:
    with TestClient(create_app(api_settings)) as anon:
        assert anon.post("/v1/actual-waits", json={}).status_code == 401
        assert anon.get("/v1/parks/6/actual-waits").status_code == 401

    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        # Invalid bounds rejected with 422
        bad_order = client.post(
            "/v1/actual-waits",
            json={
                "park_id": 6,
                "ride_id": 100,
                "ride_name": "Space Mountain",
                "entered_at": "2026-12-18T20:30:00Z",
                "boarded_at": "2026-12-18T20:00:00Z",
                "actual_minutes": 10.0,
            },
        )
        assert bad_order.status_code == 422

        too_long = client.post(
            "/v1/actual-waits",
            json={
                "park_id": 6,
                "ride_id": 100,
                "ride_name": "Space Mountain",
                "entered_at": "2026-12-18T14:00:00Z",
                "boarded_at": "2026-12-18T21:00:00Z",
                "actual_minutes": 420.0,
            },
        )
        assert too_long.status_code == 422

        # Submit two valid stopwatch timings for ride 100
        first = client.post(
            "/v1/actual-waits",
            json={
                "park_id": 6,
                "ride_id": 100,
                "ride_name": "Space Mountain",
                "entered_at": "2026-12-18T20:00:00Z",
                "boarded_at": "2026-12-18T20:22:00Z",
                "actual_minutes": 22.0,
                "posted_minutes": 30,
                "submitted_by": "Zach",
            },
        )
        assert first.status_code == 200
        assert first.json()["data"]["bias_minutes"] == -8.0

        second = client.post(
            "/v1/actual-waits",
            json={
                "park_id": 6,
                "ride_id": 100,
                "ride_name": "Space Mountain",
                "entered_at": "2026-12-18T21:00:00Z",
                "boarded_at": "2026-12-18T21:26:00Z",
                "actual_minutes": 26.0,
                "posted_minutes": 30,
                "submitted_by": "Alex",
            },
        )
        assert second.status_code == 200
        assert second.json()["data"]["bias_minutes"] == -4.0

        listing = client.get("/v1/parks/6/actual-waits?ride_id=100").json()
        assert listing["count"] == 2
        assert listing["summary"]["100"] == {
            "sample_count": 2,
            "avg_actual_minutes": 24.0,
            "avg_bias_minutes": -6.0,
        }

        live = client.get("/v1/parks/6/live").json()
        ride_row = live["data"][0]
        assert ride_row["actual_wait_summary"] == {
            "sample_count": 2,
            "avg_actual_minutes": 24.0,
            "avg_bias_minutes": -6.0,
        }


def test_live_endpoint_overlays_cached_themeparks_enrichment(api_settings: Settings) -> None:
    from datetime import UTC, datetime

    from ridequeues.enrichment import _cache

    entity_id = "75ea578a-adc8-4116-a54d-dccb60765ef9"
    now = datetime.now(UTC)
    _cache(api_settings, "themeparks_park_map:6", {"entity_id": entity_id}, now)
    _cache(
        api_settings,
        f"themeparks_live:{entity_id}",
        {
            "liveData": [
                {
                    "id": "ride-100",
                    "name": "Space Mountain",
                    "entityType": "ATTRACTION",
                    "status": "DOWN",
                    "queue": {
                        "SINGLE_RIDER": {"waitTime": 10},
                        "RETURN_TIME": {
                            "state": "AVAILABLE",
                            "returnStart": "2026-12-18T15:00:00-05:00",
                        },
                    },
                },
                {
                    "id": "show-1",
                    "name": "Festival of Fantasy Parade",
                    "entityType": "SHOW",
                    "status": "OPERATING",
                    "showtimes": [{"startTime": "2026-12-18T15:00:00-05:00"}],
                },
            ]
        },
        now,
    )
    _cache(
        api_settings,
        f"themeparks_children:{entity_id}",
        {
            "children": [
                {
                    "id": "ride-100",
                    "name": "Space Mountain",
                    "location": {"latitude": 28.4191, "longitude": -81.5771},
                }
            ]
        },
        now,
    )

    with duckdb.connect(str(api_settings.warehouse_dir / "versions" / "api-test.duckdb")) as db:
        db.execute(
            "create or replace table mart_live_board as select 6 park_id, 100 ride_id, 'Space Mountain' ride_name, 'Tomorrowland' land_name, 20 wait_minutes, true is_open, false is_stale, current_timestamp observed_at"
        )

    with TestClient(
        create_app(api_settings), headers={"X-API-Key": api_settings.api_key}
    ) as client:
        body = client.get("/v1/parks/6/live").json()
    assert body["themeparks_enriched"] is True
    assert "ThemeParks.wiki" in body["attribution"]
    assert len(body["shows"]) == 1
    assert body["shows"][0]["name"] == "Festival of Fantasy Parade"
    ride = body["data"][0]
    assert ride["operating_status"] == "DOWN"
    assert ride["single_rider_wait"] == 10
    assert ride["lightning_lane"]["state"] == "AVAILABLE"
    assert (ride["ride_lat"], ride["ride_lon"]) == (28.4191, -81.5771)
