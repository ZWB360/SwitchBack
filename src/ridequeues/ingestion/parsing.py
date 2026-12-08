"""Validate known source fields while retaining unfamiliar fields in evidence."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, field_validator


class SourceModel(BaseModel):
    model_config = ConfigDict(extra="allow")


class Ride(SourceModel):
    id: StrictInt = Field(gt=0)
    name: str
    is_open: StrictBool | None
    wait_time: StrictInt | None
    last_updated: datetime | None

    @field_validator("last_updated", mode="before")
    @classmethod
    def timestamp_is_source_string(cls, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("Source last_updated must be an ISO 8601 string")
        return value

    @field_validator("last_updated")
    @classmethod
    def utc_timestamp(cls, value: datetime | None) -> datetime | None:
        return as_utc(value) if value is not None else None


class Land(SourceModel):
    id: StrictInt
    name: str
    rides: list[Ride]


class QueuePayload(SourceModel):
    # Missing arrays are a schema error; explicitly empty arrays are valid.
    lands: list[Land]
    rides: list[Ride]


class Park(SourceModel):
    id: StrictInt = Field(gt=0)
    name: str
    country: str
    continent: str
    latitude: str
    longitude: str
    timezone: str

    @field_validator("timezone")
    @classmethod
    def valid_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"Unknown IANA timezone: {value}") from exc
        return value


class ParkGroup(SourceModel):
    id: StrictInt
    name: str
    parks: list[Park]


def as_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must have an explicit timezone")
    return value.astimezone(UTC)


def parse_wait_times(
    payload: Any,
    park_id: int,
    observed_at: datetime,
    cycle_id: str,
    is_demo: bool = False,
) -> list[dict[str, Any]]:
    """Keep all reported values, including stale readings and outlier waits."""
    observed_at = as_utc(observed_at)
    parsed = QueuePayload.model_validate(payload)
    rows: list[dict[str, Any]] = []
    locations = [(land.id, land.name, land.rides) for land in parsed.lands]
    for land_id, land_name, rides in [*locations, (None, None, parsed.rides)]:
        for ride in rides:
            rows.append(
                {
                    "cycle_id": cycle_id,
                    "park_id": park_id,
                    "ride_id": ride.id,
                    "ride_name": ride.name,
                    "land_id": land_id,
                    "land_name": land_name,
                    "observed_at": observed_at,
                    "source_updated_at": ride.last_updated,
                    "wait_minutes": ride.wait_time,
                    "is_open": ride.is_open,
                    "is_demo": is_demo,
                    "payload_json": json.dumps(ride.model_dump(mode="json"), ensure_ascii=False),
                }
            )
    return rows


def parse_parks(payload: Any, observed_at: datetime, is_demo: bool = False) -> list[dict[str, Any]]:
    observed_at = as_utc(observed_at)
    if not isinstance(payload, list):
        raise ValueError("Park catalogue root must be a JSON array")
    rows: list[dict[str, Any]] = []
    seen: set[int] = set()
    for item in payload:
        group = ParkGroup.model_validate(item)
        for park in group.parks:
            if park.id in seen:
                raise ValueError(f"Duplicate park ID in catalogue: {park.id}")
            seen.add(park.id)
            lat, lon = float(park.latitude), float(park.longitude)
            if not (math.isfinite(lat) and -90 <= lat <= 90):
                raise ValueError(f"Invalid latitude for park {park.id}")
            if not (math.isfinite(lon) and -180 <= lon <= 180):
                raise ValueError(f"Invalid longitude for park {park.id}")
            rows.append(
                {
                    "park_id": park.id,
                    "name": park.name,
                    "operator": group.name,
                    "operator_id": group.id,
                    "country": park.country,
                    "continent": park.continent,
                    "lat": lat,
                    "lon": lon,
                    "timezone": park.timezone,
                    "observed_at": observed_at,
                    "is_demo": is_demo,
                }
            )
    if not rows:
        raise ValueError("Park catalogue contains no parks")
    return rows
