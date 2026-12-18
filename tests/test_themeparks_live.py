"""Tests for ThemeParks.wiki v1 live enrichment, entity matching, and GPS overlay."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from ridequeues.config import Settings
from ridequeues.enrichment import _cache
from ridequeues.registry import sync_catalogue
from ridequeues.themeparks_live import (
    enrich_live_rides_with_themeparks,
    merge_themeparks_enrichment,
    parse_themeparks_children,
    parse_themeparks_live,
    resolve_themeparks_entity_id,
)

DISNEYLAND_UUID = str(uuid.UUID("7340550b-c14d-4def-80bb-acdb51d49a66"))
TOKYO_UUID = str(uuid.UUID("3cc919f1-d16d-43e0-8c3f-1dd269bd1a42"))


def _seed_disneyland_registry(settings: Settings) -> None:
    sync_catalogue(
        settings,
        [
            {
                "id": 1,
                "name": "Disney",
                "parks": [
                    {
                        "id": 16,
                        "name": "Disneyland",
                        "country": "United States",
                        "continent": "North America",
                        "latitude": "33.8121",
                        "longitude": "-117.9190",
                        "timezone": "America/Los_Angeles",
                    }
                ],
            }
        ],
        observed_at=datetime.now(UTC),
    )


def test_resolve_themeparks_entity_id_handles_park_suffix_and_geo_guard(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path, is_demo=False)
    _seed_disneyland_registry(settings)

    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/destinations"):
            return httpx.Response(
                200,
                json={
                    "destinations": [
                        {
                            "parks": [
                                {"id": TOKYO_UUID, "name": "Disneyland Park"},
                                {"id": DISNEYLAND_UUID, "name": "Disneyland Park"},
                            ]
                        }
                    ]
                },
            )
        if request.url.path.endswith(f"/entity/{TOKYO_UUID}"):
            return httpx.Response(
                200,
                json={
                    "id": TOKYO_UUID,
                    "entityType": "PARK",
                    "location": {"latitude": 35.6329, "longitude": 139.8804},
                },
            )
        if request.url.path.endswith(f"/entity/{DISNEYLAND_UUID}"):
            return httpx.Response(
                200,
                json={
                    "id": DISNEYLAND_UUID,
                    "entityType": "PARK",
                    "location": {"latitude": 33.8125, "longitude": -117.9189},
                },
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with httpx.Client(transport=transport) as client:
        resolved = resolve_themeparks_entity_id(settings, 16, client=client)
        assert resolved == DISNEYLAND_UUID
        first_call_count = len(calls)
        assert first_call_count == 3

        # Second call hits the 7-day sqlite mapping cache with zero network requests.
        resolved_again = resolve_themeparks_entity_id(settings, 16, client=client)
        assert resolved_again == DISNEYLAND_UUID
        assert len(calls) == first_call_count


def test_parse_themeparks_live_extracts_statuses_ll_single_rider_and_shows() -> None:
    payload: dict[str, Any] = {
        "liveData": [
            {
                "id": "a1",
                "name": "Space Mountain",
                "entityType": "ATTRACTION",
                "status": "OPERATING",
                "queue": {
                    "STANDBY": {"waitTime": 45},
                    "SINGLE_RIDER": {"waitTime": 15},
                    "RETURN_TIME": {
                        "state": "AVAILABLE",
                        "returnStart": "2026-12-18T14:30:00-08:00",
                        "returnEnd": "2026-12-18T15:30:00-08:00",
                    },
                },
                "lastUpdated": "2026-12-18T21:00:00Z",
            },
            {
                "id": "a2",
                "name": "Rise of the Resistance",
                "entityType": "ATTRACTION",
                "status": "DOWN",
                "queue": {
                    "PAID_RETURN_TIME": {
                        "state": "FINISHED",
                        "price": {"amount": 2500, "currency": "USD"},
                    }
                },
            },
            {
                "id": "a3",
                "name": "Matterhorn Bobsleds",
                "entityType": "ATTRACTION",
                "status": "REFURBISHMENT",
                "queue": {},
            },
            {
                "id": "s1",
                "name": "Fantasmic!",
                "entityType": "SHOW",
                "status": "OPERATING",
                "showtimes": [
                    {"startTime": "2026-12-18T21:00:00-08:00"},
                    {"startTime": "2026-12-18T22:30:00-08:00"},
                ],
            },
            {
                "id": "r1",
                "name": "Blue Bayou Restaurant",
                "entityType": "RESTAURANT",
                "status": "OPERATING",
            },
        ]
    }

    attractions, shows = parse_themeparks_live(payload)
    assert len(attractions) == 3
    by_name = {a["name"]: a for a in attractions}

    sm = by_name["Space Mountain"]
    assert sm["status"] == "OPERATING"
    assert sm["standby_wait"] == 45
    assert sm["single_rider_wait"] == 15
    assert sm["lightning_lane"]["kind"] == "RETURN_TIME"
    assert sm["lightning_lane"]["state"] == "AVAILABLE"
    assert sm["lightning_lane"]["return_start"] == "2026-12-18T14:30:00-08:00"

    rise = by_name["Rise of the Resistance"]
    assert rise["status"] == "DOWN"
    assert rise["lightning_lane"]["kind"] == "PAID_RETURN_TIME"
    assert rise["lightning_lane"]["state"] == "FINISHED"
    assert rise["lightning_lane"]["price_formatted"] == "USD 25.00"

    assert by_name["Matterhorn Bobsleds"]["status"] == "REFURBISHMENT"

    assert len(shows) == 1
    assert shows[0]["name"] == "Fantasmic!"
    assert shows[0]["showtimes"] == [
        "2026-12-18T21:00:00-08:00",
        "2026-12-18T22:30:00-08:00",
    ]


def test_parse_children_and_merge_overlay_gps_and_standby_fallback() -> None:
    children_payload = {
        "children": [
            {
                "id": "a1",
                "name": "Space Mountain",
                "location": {"latitude": 33.8112, "longitude": -117.9173},
            },
            {
                "id": "bad",
                "name": "Out of Range",
                "location": {"latitude": 999.0, "longitude": 0.0},
            },
        ]
    }
    coords = parse_themeparks_children(children_payload)
    assert coords["a1"] == (33.8112, -117.9173)
    assert "bad" not in coords

    attractions, _ = parse_themeparks_live(
        {
            "liveData": [
                {
                    "id": "a1",
                    "name": "Space Mountain",
                    "entityType": "ATTRACTION",
                    "status": "OPERATING",
                    "queue": {
                        "STANDBY": {"waitTime": 35},
                        "SINGLE_RIDER": {"waitTime": 10},
                    },
                },
                {
                    "id": "a2",
                    "name": "Indiana Jones\u2122 Adventure",
                    "entityType": "ATTRACTION",
                    "status": "DOWN",
                    "queue": {},
                },
            ]
        }
    )

    qt_rides = [
        {"ride_id": 1, "ride_name": "Space Mountain", "wait_minutes": None, "is_open": False},
        {"ride_id": 2, "ride_name": "Indiana Jones Adventure", "wait_minutes": 0, "is_open": False},
        {"ride_id": 3, "ride_name": "Unmatched Spinner", "wait_minutes": 15, "is_open": True},
    ]
    merged, matched = merge_themeparks_enrichment(qt_rides, attractions, coords)
    assert matched == 2

    assert merged[0]["operating_status"] == "OPERATING"
    assert merged[0]["wait_minutes"] == 35
    assert merged[0]["is_open"] is True
    assert merged[0]["single_rider_wait"] == 10
    assert (merged[0]["ride_lat"], merged[0]["ride_lon"]) == (33.8112, -117.9173)

    assert merged[1]["operating_status"] == "DOWN"
    assert (merged[1]["ride_lat"], merged[1]["ride_lon"]) == (None, None)

    assert merged[2]["operating_status"] == "OPERATING"
    assert merged[2]["single_rider_wait"] is None


@pytest.mark.parametrize(
    ("is_demo", "enabled"),
    [(True, True), (False, False)],
)
def test_enrich_live_rides_skips_network_in_demo_or_when_disabled(
    tmp_path: Path, is_demo: bool, enabled: bool
) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        is_demo=is_demo,
        themeparks_live_enabled=enabled,
    )

    def fail_transport(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Unexpected network request: {request.url}")

    with httpx.Client(transport=httpx.MockTransport(fail_transport)) as client:
        rides, shows, used = enrich_live_rides_with_themeparks(
            settings,
            16,
            [{"ride_id": 1, "ride_name": "Space Mountain", "wait_minutes": 20, "is_open": True}],
            client=client,
        )
    assert used is False
    assert shows == []
    assert rides[0]["operating_status"] == "OPERATING"
    assert rides[0]["ride_lat"] is None


def test_enrich_live_rides_degrades_gracefully_on_http_error(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        is_demo=False,
        max_retries=0,
        retry_budget_seconds=1,
    )
    _seed_disneyland_registry(settings)
    _cache(settings, "themeparks_park_map:16", {"entity_id": DISNEYLAND_UUID}, datetime.now(UTC))

    def broken(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text=json.dumps({"error": "upstream unavailable"}))

    with httpx.Client(transport=httpx.MockTransport(broken)) as client:
        rides, shows, used = enrich_live_rides_with_themeparks(
            settings,
            16,
            [{"ride_id": 1, "ride_name": "Space Mountain", "wait_minutes": 20, "is_open": False}],
            client=client,
        )
    assert used is False
    assert shows == []
    assert rides[0]["operating_status"] == "CLOSED"
    assert rides[0]["lightning_lane"] is None
