"""Cached public weather/calendar enrichment with honest availability timestamps.

Open-Meteo reanalysis describes historical weather, not historical queue waits.
Retrieval time is retained as availability time; archive downloads cannot become
features that pretend to have been known by a historical forecasting backtest.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
import unicodedata
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from filelock import FileLock
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    ValidationError,
    field_validator,
)

from ridequeues.config import Settings
from ridequeues.ingestion.collector import retry_after_seconds
from ridequeues.ingestion.contracts import initialize_optional_raw, write_optional
from ridequeues.ingestion.parsing import as_utc
from ridequeues.ingestion.storage import atomic_bytes
from ridequeues.registry import list_parks, selected_park_ids

USER_AGENT = "RideQueues/0.2 (public data enrichment)"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
HOLIDAYS_URL = "https://date.nager.at/api/v3"
SCHEDULES_URL = "https://api.themeparks.wiki/v1"
COUNTRY_CODES = {
    "Australia": "AU",
    "Austria": "AT",
    "Belgium": "BE",
    "Brazil": "BR",
    "Canada": "CA",
    "China": "CN",
    "Denmark": "DK",
    "England": "GB",
    "France": "FR",
    "Germany": "DE",
    "Hong Kong": "HK",
    "Italy": "IT",
    "Japan": "JP",
    "Malaysia": "MY",
    "Mexico": "MX",
    "Netherlands": "NL",
    "Poland": "PL",
    "Saudi Arabia": "SA",
    "South Korea": "KR",
    "Spain": "ES",
    "Sweden": "SE",
    "United States": "US",
}
VARIABLES = "temperature_2m,precipitation,weather_code,wind_speed_10m"


class HourlyWeather(BaseModel):
    model_config = ConfigDict(extra="allow", allow_inf_nan=False)
    time: list[StrictInt]
    temperature_2m: list[float | None]
    precipitation: list[float | None]
    weather_code: list[StrictInt | None]
    wind_speed_10m: list[float | None]


class WeatherPayload(BaseModel):
    model_config = ConfigDict(extra="allow", allow_inf_nan=False)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    utc_offset_seconds: StrictInt
    hourly: HourlyWeather


class Holiday(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)
    date: date
    localName: str
    name: str
    countryCode: str
    national: StrictBool = Field(alias="global")
    counties: list[str] | None = None
    types: list[str]


@contextmanager
def _database(settings: Settings) -> Iterator[sqlite3.Connection]:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(settings.state_dir / "enrichment.sqlite", timeout=30)
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE IF NOT EXISTS cache (
            key TEXT PRIMARY KEY, observed_at TEXT NOT NULL, payload_json TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS weather_current (
            park_id INTEGER NOT NULL, valid_at TEXT NOT NULL, dataset_kind TEXT NOT NULL,
            row_json TEXT NOT NULL, PRIMARY KEY(park_id,valid_at,dataset_kind));
        CREATE TABLE IF NOT EXISTS holidays_current (
            country_code TEXT NOT NULL, year INTEGER NOT NULL, rows_json TEXT NOT NULL,
            PRIMARY KEY(country_code,year));
        CREATE TABLE IF NOT EXISTS status (
            key TEXT PRIMARY KEY, source TEXT NOT NULL, observed_at TEXT NOT NULL,
            state TEXT NOT NULL, detail TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS pacing (key TEXT PRIMARY KEY, value REAL NOT NULL);
    """)
    try:
        with db:
            yield db
    finally:
        db.close()


def _status(settings: Settings, key: str, source: str, state: str, detail: str) -> None:
    with _database(settings) as db:
        db.execute(
            "INSERT OR REPLACE INTO status VALUES(?,?,?,?,?)",
            (key, source, datetime.now(UTC).isoformat(), state, detail),
        )


def enrichment_status(settings: Settings) -> list[dict[str, Any]]:
    with _database(settings) as db:
        return [dict(row) for row in db.execute("SELECT * FROM status ORDER BY observed_at DESC")]


def _cached(settings: Settings, key: str, max_age: timedelta | None) -> Any | None:
    with _database(settings) as db:
        row = db.execute("SELECT * FROM cache WHERE key=?", (key,)).fetchone()
    if row is None:
        return None
    age = datetime.now(UTC) - datetime.fromisoformat(row["observed_at"])
    if max_age is not None and (age < timedelta(0) or age > max_age):
        return None
    return json.loads(row["payload_json"])


def _cache(settings: Settings, key: str, payload: Any, observed_at: datetime) -> None:
    with _database(settings) as db:
        db.execute(
            "INSERT OR REPLACE INTO cache VALUES(?,?,?)",
            (key, observed_at.isoformat(), json.dumps(payload, default=str)),
        )


def _pace(settings: Settings, hostname: str) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    with (
        FileLock(str(settings.state_dir / "enrichment-pacing.lock"), timeout=60),
        _database(settings) as db,
    ):
        key = "open-meteo" if hostname.endswith("open-meteo.com") else hostname
        now = time.time()
        prior = db.execute("SELECT value FROM pacing WHERE key=?", (key,)).fetchone()
        if prior:
            delay = min(
                settings.enrichment_request_delay_seconds,
                max(0, prior[0] + settings.enrichment_request_delay_seconds - now),
            )
            if delay:
                time.sleep(delay)
        db.execute("INSERT OR REPLACE INTO pacing VALUES(?,?)", (key, time.time()))


def _fetch(
    settings: Settings, client: httpx.Client, url: str, params: dict[str, Any] | None = None
) -> tuple[Any, datetime]:
    """Never disclose the collector's private contact to an enrichment provider."""
    hostname = httpx.URL(url).host
    if hostname not in {
        "api.open-meteo.com",
        "archive-api.open-meteo.com",
        "date.nager.at",
        "api.themeparks.wiki",
    }:
        raise ValueError("Unsupported enrichment API host")
    for attempt in range(3):
        _pace(settings, hostname)
        try:
            response = client.get(
                url,
                params=params,
                headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
                timeout=settings.request_timeout_seconds,
                follow_redirects=False,
            )
            observed = datetime.now(UTC)
            identifier = uuid.uuid4().hex
            directory = (
                settings.raw_dir / "enrichment_evidence" / hostname / f"dt={observed:%Y-%m-%d}"
            )
            atomic_bytes(directory / f"{identifier}.json", response.content)
            atomic_bytes(
                directory / f"{identifier}.metadata.json",
                json.dumps(
                    {
                        "url": str(response.request.url),
                        "observed_at": observed.isoformat(),
                        "http_status": response.status_code,
                        "sha256": hashlib.sha256(response.content).hexdigest(),
                    },
                    indent=2,
                ).encode(),
            )
            if response.status_code == 200:
                return response.json(), observed
            if response.status_code != 429 and response.status_code < 500:
                response.raise_for_status()
            delay = retry_after_seconds(response.headers.get("Retry-After"), observed)
            delay = delay if delay is not None else 2.0**attempt
            if delay > 30 or attempt == 2:
                raise RuntimeError(f"Enrichment HTTP {response.status_code}; retry deferred")
        except (httpx.TimeoutException, httpx.NetworkError):
            if attempt == 2:
                raise
            delay = 2.0**attempt
        time.sleep(delay)
    raise AssertionError("Unreachable enrichment retry loop")


def parse_weather(
    payload: Any, park: dict[str, Any], observed_at: datetime, dataset_kind: str
) -> list[dict[str, Any]]:
    if dataset_kind not in {"forecast", "reanalysis"}:
        raise ValueError("Unknown weather dataset kind")
    parsed = WeatherPayload.model_validate(payload)
    if parsed.utc_offset_seconds != 0:
        raise ValueError("Weather timestamps must be returned in UTC")
    hourly = parsed.hourly
    length = len(hourly.time)
    arrays: tuple[Sequence[object], ...] = (
        hourly.temperature_2m,
        hourly.precipitation,
        hourly.weather_code,
        hourly.wind_speed_10m,
    )
    if not length or any(len(values) != length for values in arrays):
        raise ValueError("Weather hourly arrays must be non-empty and equally sized")
    if hourly.time != sorted(set(hourly.time)):
        raise ValueError("Weather timestamps must be increasing and unique")
    if any(right - left != 3600 for left, right in pairwise(hourly.time)):
        raise ValueError("Weather hourly timestamps contain a gap")
    observed_at = as_utc(observed_at)
    source = FORECAST_URL if dataset_kind == "forecast" else ARCHIVE_URL
    rows = []
    for index, timestamp in enumerate(hourly.time):
        rows.append(
            {
                "park_id": int(park["park_id"]),
                "valid_at": datetime.fromtimestamp(timestamp, UTC),
                "observed_at": observed_at,
                "available_at": observed_at,
                "source": source,
                "dataset_kind": dataset_kind,
                "temperature_c": hourly.temperature_2m[index],
                "precipitation_mm": hourly.precipitation[index],
                "weather_code": hourly.weather_code[index],
                "wind_speed_kph": hourly.wind_speed_10m[index],
                "lat": float(park["lat"]),
                "lon": float(park["lon"]),
                "is_demo": False,
            }
        )
    return rows


def _persist_weather(settings: Settings, rows: list[dict[str, Any]], observed: datetime) -> None:
    park_id = rows[0]["park_id"]
    write_optional(settings, "weather", rows, observed, uuid.uuid4().hex, park_id)
    with _database(settings) as db:
        db.executemany(
            "INSERT OR REPLACE INTO weather_current VALUES(?,?,?,?)",
            [
                (
                    park_id,
                    row["valid_at"].isoformat(),
                    row["dataset_kind"],
                    json.dumps(row, default=str),
                )
                for row in rows
            ],
        )


def collect_weather(
    settings: Settings,
    park: dict[str, Any],
    client: httpx.Client,
    *,
    archive: bool = True,
    now: datetime | None = None,
) -> dict[str, Any]:
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("External weather must be collected into a live dataset")
    park_id = int(park["park_id"])
    if park.get("geography_flags"):
        raise ValueError("Source geography needs review before weather requests")
    latitude, longitude = float(park["lat"]), float(park["lon"])
    if not (
        math.isfinite(latitude)
        and -90 <= latitude <= 90
        and math.isfinite(longitude)
        and -180 <= longitude <= 180
    ):
        raise ValueError("Invalid weather coordinates")
    coordinates = f"{latitude:.6f},{longitude:.6f}"
    base = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": VARIABLES,
        "timezone": "UTC",
        "timeformat": "unixtime",
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
        "precipitation_unit": "mm",
    }
    written = 0
    forecast_key = f"forecast:{park_id}:{coordinates}"
    if _cached(settings, forecast_key, timedelta(minutes=settings.weather_refresh_minutes)) is None:
        payload, observed = _fetch(
            settings, client, FORECAST_URL, {**base, "forecast_days": 16, "past_days": 7}
        )
        rows = parse_weather(payload, park, observed, "forecast")
        _persist_weather(settings, rows, observed)
        _cache(settings, forecast_key, {"rows": len(rows)}, observed)
        written += len(rows)
    _status(
        settings,
        f"weather:{park_id}:forecast",
        FORECAST_URL,
        "available",
        "Cached hourly forecast; availability is the collection time",
    )
    if archive:
        today = as_utc(now or datetime.now(UTC)).date()
        end = today - timedelta(days=5)
        archive_key = f"archive:{park_id}:{coordinates}:{settings.weather_archive_start}"
        completed = _cached(settings, archive_key, None)
        start = (
            date.fromisoformat(completed["through"]) + timedelta(days=1)
            if completed
            else settings.weather_archive_start
        )
        if start <= end:
            payload, observed = _fetch(
                settings,
                client,
                ARCHIVE_URL,
                {
                    **base,
                    "start_date": start.isoformat(),
                    "end_date": end.isoformat(),
                    "models": "era5",
                },
            )
            rows = parse_weather(payload, park, observed, "reanalysis")
            expected = (end - start).days * 24 + 24
            if (
                len(rows) != expected
                or rows[0]["valid_at"].date() != start
                or rows[-1]["valid_at"].date() != end
            ):
                raise ValueError("Incomplete archive interval; coverage cursor was not advanced")
            _persist_weather(settings, rows, observed)
            _cache(settings, archive_key, {"through": end.isoformat()}, observed)
            written += len(rows)
        _status(
            settings,
            f"weather:{park_id}:archive",
            ARCHIVE_URL,
            "available",
            f"ERA5 reanalysis through {end}; historical weather, not historical wait times",
        )
    return {"park_id": park_id, "weather_rows_written": written}


def parse_holidays(payload: Any, country_code: str, observed_at: datetime) -> list[dict[str, Any]]:
    if not isinstance(payload, list):
        raise ValueError("Holiday API must return an array")
    rows = []
    for raw in payload:
        holiday = Holiday.model_validate(raw)
        if holiday.countryCode != country_code:
            raise ValueError("Holiday country does not match request")
        for kind in holiday.types:
            rows.append(
                {
                    "country_code": country_code,
                    "local_date": holiday.date,
                    "name": holiday.name,
                    "local_name": holiday.localName,
                    "holiday_type": kind,
                    "is_national": holiday.national,
                    "subdivisions_json": json.dumps(holiday.counties) if holiday.counties else None,
                    "observed_at": as_utc(observed_at),
                    "available_at": as_utc(observed_at),
                    "source": HOLIDAYS_URL,
                    "is_demo": False,
                }
            )
    return rows


def collect_holidays(settings: Settings, country_code: str, year: int, client: httpx.Client) -> int:
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("External holidays require a live dataset")
    if country_code not in COUNTRY_CODES.values() or not 1900 <= year <= 2100:
        raise ValueError("Unsupported holiday country/year")
    key = f"holidays:{country_code}:{year}"
    if _cached(settings, key, timedelta(days=30)) is not None:
        return 0
    payload, observed = _fetch(
        settings, client, f"{HOLIDAYS_URL}/PublicHolidays/{year}/{country_code}"
    )
    rows = parse_holidays(payload, country_code, observed)
    if any(row["local_date"].year != year for row in rows):
        raise ValueError("Holiday response contains a different year")
    write_optional(settings, "holidays", rows, observed, uuid.uuid4().hex)
    with _database(settings) as db:
        db.execute(
            "INSERT OR REPLACE INTO holidays_current VALUES(?,?,?)",
            (country_code, year, json.dumps(rows, default=str)),
        )
    _cache(settings, key, {"rows": len(rows)}, observed)
    _status(
        settings,
        key,
        HOLIDAYS_URL,
        "available",
        f"{len(rows)} national/regional entries; regional applicability is not guessed",
    )
    return len(rows)


def collect_enrichment(
    settings: Settings,
    client: httpx.Client | None = None,
    *,
    include_archive: bool = True,
    park_ids: list[int] | None = None,
    include_schedules: bool = False,
) -> dict[str, Any]:
    """One independently runnable enrichment cycle; never starts the queue worker."""
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("Public enrichment requires a separate live dataset")
    initialize_optional_raw(settings)
    ids = set(selected_park_ids(settings) if park_ids is None else park_ids)
    parks = [park for park in list_parks(settings) if park["park_id"] in ids and park["available"]]
    owns_client = client is None
    active = client or httpx.Client()
    report: dict[str, Any] = {
        "parks_considered": len(parks),
        "weather_rows_written": 0,
        "holiday_rows_written": 0,
        "errors": [],
    }
    try:
        if settings.weather_enabled:
            for park in parks:
                try:
                    result = collect_weather(settings, park, active, archive=include_archive)
                    report["weather_rows_written"] += result["weather_rows_written"]
                except Exception as exc:
                    error = f"Park {park['park_id']}: {type(exc).__name__}: {exc}"
                    report["errors"].append(error)
                    _status(
                        settings, f"weather:{park['park_id']}", FORECAST_URL, "unavailable", error
                    )
        if settings.holidays_enabled:
            available = _cached(settings, "holiday_countries", timedelta(days=30))
            if available is None:
                try:
                    available, observed = _fetch(
                        settings, active, f"{HOLIDAYS_URL}/AvailableCountries"
                    )
                    if not isinstance(available, list) or any(
                        not isinstance(item, dict) or not isinstance(item.get("countryCode"), str)
                        for item in available
                    ):
                        raise ValueError("Invalid available-country catalogue")
                    _cache(settings, "holiday_countries", available, observed)
                except Exception as exc:
                    report["errors"].append(f"Holiday country catalogue: {exc}")
                    available = []
            supported = {item["countryCode"] for item in available}
            countries = {COUNTRY_CODES.get(park["country"]) for park in parks}
            years = range(settings.weather_archive_start.year, datetime.now(UTC).year + 2)
            for country in sorted(code for code in countries if code):
                if country not in supported:
                    _status(
                        settings,
                        f"holidays:{country}",
                        HOLIDAYS_URL,
                        "unavailable",
                        "Country is not supported by this holiday API",
                    )
                    continue
                for year in years:
                    try:
                        report["holiday_rows_written"] += collect_holidays(
                            settings, country, year, active
                        )
                    except Exception as exc:
                        error = f"Holidays {country}/{year}: {exc}"
                        report["errors"].append(error)
                        _status(
                            settings,
                            f"holidays:{country}:{year}",
                            HOLIDAYS_URL,
                            "unavailable",
                            error,
                        )
        if include_schedules:
            schedules = collect_schedules(settings, active, park_ids=sorted(ids))
            report["schedule_rows_written"] = schedules["schedule_rows_written"]
            report["schedule_invalid_entries"] = schedules["invalid_schedule_entries"]
            report["errors"].extend(schedules["errors"])
    finally:
        if owns_client:
            active.close()
    return report


def weather_for_park(
    settings: Settings, park_id: int, start: date, end: date
) -> list[dict[str, Any]]:
    if start > end:
        raise ValueError("Weather date range is reversed")
    with _database(settings) as db:
        rows = db.execute(
            "SELECT row_json FROM weather_current WHERE park_id=? AND valid_at>=? AND valid_at<? ORDER BY valid_at,dataset_kind",
            (park_id, start.isoformat(), (end + timedelta(days=1)).isoformat()),
        )
        return [json.loads(row[0]) for row in rows]


def holidays_for_park(settings: Settings, park_id: int, year: int) -> list[dict[str, Any]]:
    park = next((park for park in list_parks(settings) if park["park_id"] == park_id), None)
    if park is None:
        return []
    with _database(settings) as db:
        row = db.execute(
            "SELECT rows_json FROM holidays_current WHERE country_code=? AND year=?",
            (COUNTRY_CODES.get(park["country"]), year),
        ).fetchone()
        return json.loads(row[0]) if row else []


class ScheduleEntry(BaseModel):
    model_config = ConfigDict(extra="allow")
    date: date
    type: str = Field(min_length=1)
    openingTime: datetime | None = None
    closingTime: datetime | None = None

    @field_validator("date", mode="before")
    @classmethod
    def calendar_date_string(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("Schedule date must be an ISO calendar-date string")
        date.fromisoformat(value)
        return value

    @field_validator("openingTime", "closingTime", mode="before")
    @classmethod
    def timestamp_strings(cls, value: Any) -> str | None:
        if value is not None and not isinstance(value, str):
            raise ValueError("Schedule timestamps must be ISO strings or explicit null")
        return value

    @field_validator("openingTime", "closingTime")
    @classmethod
    def aware_times(cls, value: datetime | None) -> datetime | None:
        return as_utc(value) if value is not None else None


def _normalized_name(value: str) -> str:
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(character for character in decomposed.casefold() if character.isalnum())


def _distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((phi2 - phi1) / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 6371 * 2 * math.atan2(math.sqrt(a), math.sqrt(max(0, 1 - a)))


def parse_schedules(
    payload: Any,
    park_id: int,
    entity_id: str,
    observed_at: datetime,
) -> list[dict[str, Any]]:
    if not isinstance(payload, dict) or payload.get("id") != entity_id:
        raise ValueError("Schedule entity does not match the verified mapping")
    timezone = payload.get("timezone")
    if not isinstance(timezone, str):
        raise ValueError("Published schedule must supply an IANA timezone")
    zone = ZoneInfo(timezone)
    entries = payload.get("schedule")
    if not isinstance(entries, list):
        raise ValueError("Published schedule must contain a schedule array")
    observed_at = as_utc(observed_at)
    rows = []
    for value in entries:
        issues: list[str] = []
        try:
            entry = ScheduleEntry.model_validate(value)
            local_date: date | None = entry.date
            opens_at, closes_at, entry_type = entry.openingTime, entry.closingTime, entry.type
        except ValidationError as exc:
            # One malformed entry cannot discard valid schedules for other days.
            # Keep all original fields in payload_json; salvage typed components
            # only when they can be parsed without inventing a date or timezone.
            issues.append(str(exc)[:2000])
            source = value if isinstance(value, dict) else {}
            try:
                local_date = date.fromisoformat(source.get("date", ""))
            except (TypeError, ValueError):
                local_date = None
            raw_type = source.get("type")
            entry_type = raw_type if isinstance(raw_type, str) else "UNKNOWN"
            components: list[datetime | None] = []
            for key in ("openingTime", "closingTime"):
                try:
                    components.append(as_utc(datetime.fromisoformat(source[key])))
                except (KeyError, TypeError, ValueError):
                    components.append(None)
            opens_at, closes_at = components
        has_interval = opens_at is not None and closes_at is not None
        if entry_type == "OPERATING" and not has_interval:
            issues.append("Operating intervals require both opening and closing timestamps")
        if opens_at is not None and closes_at is not None:
            hours = (closes_at - opens_at).total_seconds() / 3600
            if not 0 < hours <= 36 or opens_at.astimezone(zone).date() != local_date:
                issues.append("Published opening interval has inconsistent dates or duration")
        interval_valid = has_interval and not issues
        rows.append(
            {
                "park_id": park_id,
                "provider_entity_id": entity_id,
                "local_date": local_date,
                "opens_at": opens_at,
                "closes_at": closes_at,
                "entry_type": entry_type,
                "timezone": timezone,
                "source": f"{SCHEDULES_URL}/entity/{entity_id}/schedule",
                "verified": True,
                "interval_valid": interval_valid,
                "validation_error": "; ".join(issues) if issues else None,
                "payload_json": json.dumps(value, ensure_ascii=False, default=str),
                "observed_at": observed_at,
                "available_at": observed_at,
                "is_demo": False,
            }
        )
    return rows


def collect_schedules(
    settings: Settings,
    client: httpx.Client | None = None,
    *,
    park_ids: list[int] | None = None,
) -> dict[str, Any]:
    """Fetch published hours only after an exact name and nearby-entity match.

    `verified` validates this cross-provider entity mapping. It does not claim
    direct operator confirmation or guarantee that tomorrow's hours cannot change.
    """
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("Published schedules require a live dataset")
    initialize_optional_raw(settings)
    ids = set(selected_park_ids(settings) if park_ids is None else park_ids)
    parks = [park for park in list_parks(settings) if park["park_id"] in ids and park["available"]]
    owns_client = client is None
    active = client or httpx.Client()
    report: dict[str, Any] = {
        "schedule_rows_written": 0,
        "mapped_parks": 0,
        "unmapped_parks": 0,
        "invalid_schedule_entries": 0,
        "errors": [],
    }
    try:
        directory = _cached(settings, "schedule_directory", timedelta(days=7))
        if directory is None:
            directory, observed = _fetch(settings, active, f"{SCHEDULES_URL}/destinations")
            if not isinstance(directory, dict) or not isinstance(
                directory.get("destinations"), list
            ):
                raise ValueError("Invalid schedule provider destination directory")
            _cache(settings, "schedule_directory", directory, observed)
        candidates = [
            candidate
            for destination in directory["destinations"]
            for candidate in destination.get("parks", [])
        ]
        for park in parks:
            park_id = int(park["park_id"])
            try:
                if park.get("geography_flags"):
                    raise ValueError("Park geography needs review before mapping schedules")
                names = {
                    _normalized_name(park[key])
                    for key in ("source_name", "display_name")
                    if isinstance(park.get(key), str) and park[key].strip()
                }
                matches = [
                    candidate
                    for candidate in candidates
                    if _normalized_name(candidate["name"]) in names
                ]
                if len(matches) != 1:
                    report["unmapped_parks"] += 1
                    _status(
                        settings,
                        f"schedule:{park_id}",
                        SCHEDULES_URL,
                        "unavailable",
                        "No unique exact-name mapping; no provider ID was guessed",
                    )
                    continue
                entity_id = str(uuid.UUID(matches[0]["id"]))
                metadata = _cached(settings, f"schedule_entity:{entity_id}", timedelta(days=30))
                if metadata is None:
                    metadata, observed = _fetch(
                        settings, active, f"{SCHEDULES_URL}/entity/{entity_id}"
                    )
                    _cache(settings, f"schedule_entity:{entity_id}", metadata, observed)
                if metadata.get("entityType") != "PARK" or metadata.get("id") != entity_id:
                    raise ValueError("Provider entity is not the expected park")
                location = metadata.get("location", {})
                lat, lon = float(location["latitude"]), float(location["longitude"])
                if not (
                    math.isfinite(lat)
                    and -90 <= lat <= 90
                    and math.isfinite(lon)
                    and -180 <= lon <= 180
                ):
                    raise ValueError("Provider entity has invalid coordinates")
                distance = _distance_km(park["lat"], park["lon"], lat, lon)
                if distance > 5:
                    raise ValueError(
                        f"Exact name but coordinates differ by {distance:.1f} km; mapping needs review"
                    )
                report["mapped_parks"] += 1
                key = f"schedules:{park_id}:{entity_id}"
                if _cached(settings, key, timedelta(hours=6)) is not None:
                    continue
                payload, observed = _fetch(
                    settings, active, f"{SCHEDULES_URL}/entity/{entity_id}/schedule"
                )
                rows = parse_schedules(payload, park_id, entity_id, observed)
                write_optional(
                    settings, "operating_hours", rows, observed, uuid.uuid4().hex, park_id
                )
                _cache(settings, key, rows, observed)
                _cache(settings, f"park_schedules:{park_id}", rows, observed)
                report["schedule_rows_written"] += len(rows)
                invalid = sum(bool(row["validation_error"]) for row in rows)
                report["invalid_schedule_entries"] += invalid
                _status(
                    settings,
                    f"schedule:{park_id}",
                    f"{SCHEDULES_URL}/entity/{entity_id}/schedule",
                    "degraded" if invalid else "available" if rows else "unavailable",
                    f"{len(rows)} published entries; {invalid} invalid entries retained; exact name and {distance:.2f} km entity match; not direct official confirmation",
                )
            except Exception as exc:
                error = f"Schedule park {park_id}: {exc}"
                report["errors"].append(error)
                _status(settings, f"schedule:{park_id}", SCHEDULES_URL, "unavailable", error)
    except Exception as exc:
        report["errors"].append(f"Schedule directory: {exc}")
    finally:
        if owns_client:
            active.close()
    return report


def schedules_for_park(
    settings: Settings,
    park_id: int,
    start: date,
    end: date,
) -> list[dict[str, Any]]:
    """Return only recently retrieved published schedules; range is park-local."""
    if start > end:
        raise ValueError("Schedule date range is reversed")
    rows = _cached(settings, f"park_schedules:{park_id}", timedelta(hours=24)) or []
    return [
        row
        for row in rows
        if isinstance(row.get("local_date"), str)
        and start.isoformat() <= row["local_date"] <= end.isoformat()
    ]
