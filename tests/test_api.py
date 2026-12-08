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
