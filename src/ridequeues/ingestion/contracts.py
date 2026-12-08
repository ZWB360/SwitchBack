"""Optional raw contracts for registry, pipeline heartbeat, and enrichment."""

import hashlib
from datetime import datetime
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.storage import UTC_TIMESTAMP, _destination, _write_parquet

PARK_REGISTRY_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("source_name", pa.string()),
        ("display_name", pa.string()),
        ("operator", pa.string()),
        ("country", pa.string()),
        ("continent", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("timezone", pa.string()),
        ("source_lat", pa.float64()),
        ("source_lon", pa.float64()),
        ("source_timezone", pa.string()),
        ("enabled", pa.bool_()),
        ("available", pa.bool_()),
        ("geography_flags_json", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("is_demo", pa.bool_()),
    ]
)
RIDE_OVERRIDES_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("ride_id", pa.int64()),
        ("ride_name", pa.string()),
        ("land_name", pa.string()),
        ("ride_type", pa.string()),
        ("include_in_comparison", pa.bool_()),
        ("actor", pa.string()),
        ("reason", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("is_demo", pa.bool_()),
    ]
)
CYCLE_LOG_SCHEMA = pa.schema(
    [
        ("cycle_id", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("event", pa.string()),
        ("status", pa.string()),
        ("expected_parks", pa.int64()),
        ("attempted_parks", pa.int64()),
        ("successful_parks", pa.int64()),
        ("failed_parks", pa.int64()),
        ("active_park_id", pa.int64()),
        ("is_demo", pa.bool_()),
    ]
)
WEATHER_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("valid_at", UTC_TIMESTAMP),
        ("observed_at", UTC_TIMESTAMP),
        ("available_at", UTC_TIMESTAMP),
        ("source", pa.string()),
        ("dataset_kind", pa.string()),
        ("temperature_c", pa.float64()),
        ("precipitation_mm", pa.float64()),
        ("weather_code", pa.int64()),
        ("wind_speed_kph", pa.float64()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("is_demo", pa.bool_()),
    ]
)
HOLIDAYS_SCHEMA = pa.schema(
    [
        ("country_code", pa.string()),
        ("local_date", pa.date32()),
        ("name", pa.string()),
        ("local_name", pa.string()),
        ("holiday_type", pa.string()),
        ("is_national", pa.bool_()),
        ("subdivisions_json", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("available_at", UTC_TIMESTAMP),
        ("source", pa.string()),
        ("is_demo", pa.bool_()),
    ]
)
OPTIONAL_SCHEMAS: dict[str, pa.Schema] = {
    "park_registry": PARK_REGISTRY_SCHEMA,
    "ride_overrides": RIDE_OVERRIDES_SCHEMA,
    "cycle_log": CYCLE_LOG_SCHEMA,
    "weather": WEATHER_SCHEMA,
    "holidays": HOLIDAYS_SCHEMA,
}
OPERATING_HOURS_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("provider_entity_id", pa.string()),
        ("local_date", pa.date32()),
        ("opens_at", UTC_TIMESTAMP),
        ("closes_at", UTC_TIMESTAMP),
        ("entry_type", pa.string()),
        ("timezone", pa.string()),
        ("source", pa.string()),
        ("verified", pa.bool_()),
        ("interval_valid", pa.bool_()),
        ("validation_error", pa.string()),
        ("payload_json", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("available_at", UTC_TIMESTAMP),
        ("is_demo", pa.bool_()),
    ]
)
OPTIONAL_SCHEMAS["operating_hours"] = OPERATING_HOURS_SCHEMA


def initialize_optional_raw(settings: Settings) -> None:
    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(settings.raw_dir / ".optional-initialize.lock"), timeout=60):
        for name, schema in OPTIONAL_SCHEMAS.items():
            path = settings.raw_dir / name / "_schema.parquet"
            if not path.exists():
                _write_parquet(path, [], schema)
            elif not pq.read_schema(path).equals(schema):
                fingerprint = hashlib.sha256(schema.serialize().to_pybytes()).hexdigest()[:16]
                versioned = path.with_name(f"_schema-{fingerprint}.parquet")
                if not versioned.exists():
                    _write_parquet(versioned, [], schema)


def write_optional(
    settings: Settings,
    dataset: str,
    rows: list[dict[str, Any]],
    observed_at: datetime,
    cycle_id: str,
    park_id: int | None = None,
) -> None:
    schema = OPTIONAL_SCHEMAS[dataset]
    _write_parquet(_destination(settings, dataset, observed_at, cycle_id, park_id), rows, schema)
