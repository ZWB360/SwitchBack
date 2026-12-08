from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq
import pytest

from ridequeues.config import Settings
from ridequeues.enrichment import (
    ARCHIVE_URL,
    _normalized_name,
    collect_enrichment,
    collect_schedules,
    collect_weather,
    enrichment_status,
    holidays_for_park,
    parse_holidays,
    parse_schedules,
    parse_weather,
    schedules_for_park,
    weather_for_park,
)
from ridequeues.ingestion.contracts import initialize_optional_raw
from ridequeues.registry import list_parks, sync_catalogue, update_park_metadata

NOW = datetime(2026, 9, 10, 12, tzinfo=UTC)


def hourly(start: datetime, count: int = 24) -> dict[str, Any]:
    return {
        "latitude": 51.65,
        "longitude": 5.05,
        "utc_offset_seconds": 0,
        "hourly": {
            "time": [int((start + timedelta(hours=i)).timestamp()) for i in range(count)],
            "temperature_2m": [20.0] * count,
            "precipitation": [0.5] * count,
            "weather_code": [3] * count,
            "wind_speed_10m": [12.0] * count,
        },
    }


def holiday(country: str = "NL", year: int = 2026) -> list[dict[str, Any]]:
    return [
        {
            "date": f"{year}-01-01",
            "localName": "Nieuwjaarsdag",
            "name": "New Year's Day",
            "countryCode": country,
            "global": True,
            "counties": None,
            "types": ["Public"],
        },
        {
            "date": f"{year}-05-05",
            "localName": "Regional example",
            "name": "Regional example",
            "countryCode": country,
            "global": False,
            "counties": ["NL-NH"],
            "types": ["Observance"],
        },
    ]


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    selection = tmp_path / "parks.yml"
    selection.write_text("parks: [160]\n", encoding="utf-8")
    configured = Settings(
        _env_file=None,
        data_dir=tmp_path / "live",
        parks_file=selection,
        park_selection_mode="yaml",
        weather_enabled=True,
        weather_archive_start=date(2026, 9, 1),
        enrichment_request_delay_seconds=0,
        contact_email="private-contact@ridequeues.dev",
    )
    source = json.loads((Path(__file__).parent / "fixtures/parks.json").read_text(encoding="utf-8"))
    sync_catalogue(configured, source, NOW)
    return configured


def park(settings: Settings) -> dict[str, Any]:
    return next(row for row in list_parks(settings) if row["park_id"] == 160)


def test_weather_separates_validity_and_availability(settings: Settings) -> None:
    past = datetime(2026, 1, 1, tzinfo=UTC)
    rows = parse_weather(hourly(past), park(settings), NOW, "reanalysis")
    assert rows[0]["valid_at"] == past
    assert rows[0]["available_at"] == rows[0]["observed_at"] == NOW
    assert rows[0]["source"] == ARCHIVE_URL
    assert rows[0]["dataset_kind"] == "reanalysis" and not rows[0]["is_demo"]


def test_weather_rejects_malformed_arrays_and_non_utc(settings: Settings) -> None:
    for bad in ["length", "offset", "gap"]:
        payload = hourly(NOW)
        if bad == "length":
            payload["hourly"]["temperature_2m"].pop()
        elif bad == "offset":
            payload["utc_offset_seconds"] = 3600
        else:
            payload["hourly"]["time"][3] += 30
        with pytest.raises(ValueError):
            parse_weather(payload, park(settings), NOW, "forecast")


def test_holidays_preserve_regional_scope_and_source_availability() -> None:
    rows = parse_holidays(holiday(), "NL", NOW)
    assert rows[0]["is_national"] and rows[0]["available_at"] == NOW
    assert not rows[1]["is_national"] and json.loads(rows[1]["subdivisions_json"]) == ["NL-NH"]
    with pytest.raises(ValueError, match="country"):
        parse_holidays(holiday("US"), "NL", NOW)


def test_forecast_archive_cache_resume_and_no_private_contact_disclosure(
    settings: Settings,
) -> None:
    initialize_optional_raw(settings)
    calls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        assert "private-contact" not in str(request.headers)
        assert request.headers["user-agent"] == "RideQueues/0.2 (public data enrichment)"
        if request.url.host == "archive-api.open-meteo.com":
            start = datetime.fromisoformat(request.url.params["start_date"]).replace(tzinfo=UTC)
            end = date.fromisoformat(request.url.params["end_date"])
            return httpx.Response(200, json=hourly(start, ((end - start.date()).days + 1) * 24))
        return httpx.Response(200, json=hourly(NOW))

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        first = collect_weather(settings, park(settings), client, now=NOW)
        second = collect_weather(settings, park(settings), client, now=NOW)
        third = collect_weather(settings, park(settings), client, now=NOW + timedelta(days=1))
    assert first["weather_rows_written"] == 24 + 5 * 24
    assert second["weather_rows_written"] == 0 and third["weather_rows_written"] == 24
    assert len(calls) == 3
    assert "start_date=2026-09-06" in calls[-1] and "end_date=2026-09-06" in calls[-1]
    rows = weather_for_park(settings, 160, date(2026, 9, 1), date(2026, 9, 20))
    assert len(rows) == 168
    snapshots = list((settings.raw_dir / "weather").rglob("*.parquet"))
    assert sum(pq.ParquetFile(path).metadata.num_rows for path in snapshots) == 168


def test_incomplete_archive_does_not_advance_cursor(settings: Settings) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=hourly(datetime(2026, 9, 1, tzinfo=UTC), 1))

    with (
        httpx.Client(transport=httpx.MockTransport(respond)) as client,
        pytest.raises(ValueError, match="Incomplete archive"),
    ):
        collect_weather(settings, park(settings), client, now=NOW)
    # The forecast was still retained before the independent archive failed.
    assert len(weather_for_park(settings, 160, date(2026, 9, 1), date(2026, 9, 2))) == 1


def test_enrichment_holiday_coverage_and_cache(settings: Settings) -> None:
    configured = settings.model_copy(update={"weather_enabled": False})
    requests: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        if request.url.path.endswith("AvailableCountries"):
            return httpx.Response(200, json=[{"countryCode": "NL", "name": "Netherlands"}])
        year = int(request.url.path.split("/")[-2])
        return httpx.Response(200, json=holiday(year=year))

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = collect_enrichment(configured, client)
        repeated = collect_enrichment(configured, client)
    assert result["holiday_rows_written"] >= 4 and not result["errors"]
    assert repeated["holiday_rows_written"] == 0
    assert requests.count("/api/v3/AvailableCountries") == 1
    assert len(holidays_for_park(settings, 160, 2026)) == 2


def test_weather_failure_does_not_prevent_holidays(settings: Settings) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.host.endswith("open-meteo.com"):
            return httpx.Response(429, headers={"Retry-After": "3600"})
        if request.url.path.endswith("AvailableCountries"):
            return httpx.Response(200, json=[{"countryCode": "NL"}])
        return httpx.Response(200, json=holiday(year=int(request.url.path.split("/")[-2])))

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = collect_enrichment(settings, client)
    assert result["errors"] and result["holiday_rows_written"] >= 4
    assert any(row["state"] == "unavailable" for row in enrichment_status(settings))


def test_suspect_geography_prevents_wrong_location_request(settings: Settings) -> None:
    suspect = {**park(settings), "geography_flags": ["coordinates_near_null_island"]}
    with (
        httpx.Client(
            transport=httpx.MockTransport(lambda _: pytest.fail("unexpected request"))
        ) as client,
        pytest.raises(ValueError, match="geography"),
    ):
        collect_weather(settings, suspect, client)


def test_demo_enrichment_rejected(settings: Settings) -> None:
    with pytest.raises(ValueError, match="live dataset"):
        collect_enrichment(settings.model_copy(update={"is_demo": True}))


def schedule_fixture() -> dict[str, Any]:
    return json.loads(
        (Path(__file__).parent / "fixtures/themeparks_efteling_excerpt.json").read_text()
    )


def test_recorded_published_schedule_parses_offsets_without_claiming_history() -> None:
    payload = schedule_fixture()
    rows = parse_schedules(payload, 160, payload["id"], NOW)
    assert rows[0]["opens_at"] == datetime(2026, 9, 10, 8, tzinfo=UTC)
    assert rows[0]["closes_at"] == datetime(2026, 9, 10, 16, tzinfo=UTC)
    assert rows[0]["local_date"] == date(2026, 9, 10)
    assert rows[0]["available_at"] == NOW and rows[0]["verified"]
    with pytest.raises(ValueError, match="entity"):
        parse_schedules(payload, 160, "wrong-id", NOW)
    payload["schedule"][0]["closingTime"] = "2026-09-10T18:00:00"
    parsed = parse_schedules(payload, 160, payload["id"], NOW)
    assert not parsed[0]["interval_valid"] and "timezone" in parsed[0]["validation_error"]
    assert parsed[1]["interval_valid"]


def test_published_hours_require_exact_name_and_nearby_entity(settings: Settings) -> None:
    payload = schedule_fixture()
    calls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("destinations"):
            return httpx.Response(
                200, json={"destinations": [{"parks": [{"id": payload["id"], "name": "Efteling"}]}]}
            )
        if request.url.path.endswith("schedule"):
            return httpx.Response(200, json=payload)
        return httpx.Response(
            200,
            json={
                "id": payload["id"],
                "entityType": "PARK",
                "location": {"latitude": 51.649515, "longitude": 5.043776},
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        first = collect_schedules(settings, client)
        second = collect_schedules(settings, client)
    assert first["mapped_parks"] == 1 and first["schedule_rows_written"] == 2
    assert not first["errors"] and second["schedule_rows_written"] == 0
    assert len(calls) == 3
    assert len(schedules_for_park(settings, 160, date(2026, 9, 10), date(2026, 9, 10))) == 1


def test_schedule_name_match_with_wrong_coordinates_is_rejected(settings: Settings) -> None:
    payload = schedule_fixture()

    def respond(request: httpx.Request) -> httpx.Response:
        assert not request.url.path.endswith("schedule"), "unverified entity schedule requested"
        if request.url.path.endswith("destinations"):
            return httpx.Response(
                200, json={"destinations": [{"parks": [{"id": payload["id"], "name": "Efteling"}]}]}
            )
        return httpx.Response(
            200,
            json={
                "id": payload["id"],
                "entityType": "PARK",
                "location": {"latitude": 35, "longitude": -120},
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = collect_schedules(settings, client)
    assert result["schedule_rows_written"] == 0 and "coordinates differ" in result["errors"][0]


def test_schedule_matching_preserves_distinct_non_latin_names() -> None:
    assert _normalized_name("名古屋") != _normalized_name("大阪")
    assert _normalized_name("名古屋")
    assert _normalized_name("Parc Astérix") == _normalized_name("PARC ASTERIX")


def test_recorded_mixed_schedule_retains_valid_days_and_original_invalid_intervals() -> None:
    payload = json.loads(
        (Path(__file__).parent / "fixtures/themeparks_carowinds_mixed.json").read_text()
    )
    rows = parse_schedules(payload, 59, payload["id"], NOW)
    assert len(rows) == 14
    assert sum(row["interval_valid"] for row in rows) == 4
    invalid = rows[0]
    assert invalid["closes_at"] < invalid["opens_at"]
    assert invalid["verified"] and not invalid["interval_valid"]
    assert "inconsistent" in invalid["validation_error"]
    assert json.loads(invalid["payload_json"]) == payload["schedule"][0]
    assert invalid["available_at"] == NOW


def test_null_info_closed_and_malformed_schedule_entries_preserve_evidence() -> None:
    payload = schedule_fixture()
    payload["schedule"].extend(
        [
            {"date": "2026-09-10", "type": "CLOSED", "openingTime": None, "closingTime": None},
            {"date": "2026-09-10", "type": "INFO"},
            {"date": "2026-09-10", "type": "OPERATING", "openingTime": None, "closingTime": None},
            {"date": "malformed", "type": "OPERATING", "openingTime": 123},
        ]
    )
    rows = parse_schedules(payload, 160, payload["id"], NOW)
    assert len(rows) == 6 and rows[0]["interval_valid"] and rows[1]["interval_valid"]
    assert rows[2]["entry_type"] == "CLOSED" and not rows[2]["interval_valid"]
    assert rows[2]["validation_error"] is None and rows[2]["opens_at"] is None
    assert rows[3]["validation_error"] is None and not rows[3]["interval_valid"]
    assert rows[4]["validation_error"] and not rows[4]["interval_valid"]
    assert rows[5]["local_date"] is None and rows[5]["opens_at"] is None
    assert json.loads(rows[5]["payload_json"])["openingTime"] == 123


def test_reviewed_park_name_override_can_resolve_exact_provider_match(settings: Settings) -> None:
    payload = schedule_fixture()

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("destinations"):
            return httpx.Response(
                200,
                json={
                    "destinations": [
                        {"parks": [{"id": payload["id"], "name": "Reviewed Efteling"}]}
                    ]
                },
            )
        if request.url.path.endswith("schedule"):
            return httpx.Response(200, json=payload)
        return httpx.Response(
            200,
            json={
                "id": payload["id"],
                "entityType": "PARK",
                "location": {"latitude": 51.649515, "longitude": 5.043776},
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        original = collect_schedules(settings, client)
        assert original["unmapped_parks"] == 1 and original["schedule_rows_written"] == 0
        update_park_metadata(
            settings,
            160,
            {"display_name": "Reviewed Efteling"},
            actor="tester",
            reason="Verified provider name",
        )
        curated = collect_schedules(settings, client)
    assert curated["mapped_parks"] == 1 and curated["schedule_rows_written"] == 2
    assert park(settings)["source_name"] == "Efteling"
