"""Catalogue registry and audited curation, separate from immutable source evidence."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from filelock import FileLock
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

from ridequeues.config import Settings, load_park_ids
from ridequeues.ingestion.contracts import initialize_optional_raw, write_optional
from ridequeues.ingestion.parsing import as_utc, parse_parks


class ParkPatch(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, str_strip_whitespace=True)
    display_name: str | None = Field(default=None, min_length=1, max_length=250)
    lat: float | None = Field(default=None, ge=-90, le=90)
    lon: float | None = Field(default=None, ge=-180, le=180)
    timezone: str | None = None

    @field_validator("timezone")
    @classmethod
    def iana_timezone(cls, value: str | None) -> str | None:
        if value is not None:
            try:
                ZoneInfo(value)
            except ZoneInfoNotFoundError as exc:
                raise ValueError("Use a valid IANA timezone") from exc
        return value


class RidePatch(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    ride_name: str | None = Field(default=None, min_length=1, max_length=250)
    land_name: str | None = Field(default=None, min_length=1, max_length=250)
    ride_type: str | None = Field(default=None, min_length=1, max_length=100)
    include_in_comparison: StrictBool | None = None


@contextmanager
def _database(settings: Settings) -> Iterator[sqlite3.Connection]:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(settings.state_dir / "registry.sqlite", timeout=30)
    connection.row_factory = sqlite3.Row
    connection.executescript("""
        CREATE TABLE IF NOT EXISTS parks (
            park_id INTEGER PRIMARY KEY, source_json TEXT NOT NULL,
            overrides_json TEXT NOT NULL DEFAULT '{}', enabled INTEGER NOT NULL DEFAULT 1,
            available INTEGER NOT NULL DEFAULT 1, source_observed_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS ride_overrides (
            park_id INTEGER NOT NULL, ride_id INTEGER NOT NULL, patch_json TEXT NOT NULL,
            actor TEXT NOT NULL, reason TEXT NOT NULL, observed_at TEXT NOT NULL,
            PRIMARY KEY(park_id,ride_id));
        CREATE TABLE IF NOT EXISTS registry_audit (
            event_id TEXT PRIMARY KEY, entity_type TEXT NOT NULL, entity_id TEXT NOT NULL,
            action TEXT NOT NULL, before_json TEXT, after_json TEXT NOT NULL,
            actor TEXT NOT NULL, reason TEXT NOT NULL, observed_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS registry_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS cycles (
            cycle_id TEXT PRIMARY KEY, state_json TEXT NOT NULL, observed_at TEXT NOT NULL);
    """)
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def _live_edit(settings: Settings, actor: str, reason: str) -> None:
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("Curation requires a live dataset; demonstration metadata is read-only")
    if not actor.strip() or not reason.strip():
        raise ValueError("An actor and reason are required for the audit record")
    if len(actor) > 200 or len(reason) > 2000:
        raise ValueError("Actor/reason exceeds the audit field limit")
    settings.state_dir.mkdir(parents=True, exist_ok=True)


def _audit(
    db: sqlite3.Connection,
    entity: str,
    key: str,
    action: str,
    before: Any,
    after: Any,
    actor: str,
    reason: str,
    now: datetime,
) -> None:
    db.execute(
        "INSERT INTO registry_audit VALUES (?,?,?,?,?,?,?,?,?)",
        (
            uuid.uuid4().hex,
            entity,
            key,
            action,
            json.dumps(before, default=str),
            json.dumps(after, default=str),
            actor.strip(),
            reason.strip(),
            now.isoformat(),
        ),
    )


def geography_flags(lat: float, lon: float, timezone: str, continent: str) -> list[str]:
    """Conservative checks flag source anomalies without guessing a replacement."""
    flags: list[str] = []
    if abs(lat) < 0.01 and abs(lon) < 0.01:
        flags.append("coordinates_near_null_island")
    expected = {"Europe": "Europe/", "Asia": "Asia/", "Australia": "Australia/"}
    if continent in expected and not timezone.startswith(expected[continent]):
        flags.append("timezone_continent_mismatch_review")
    offset = datetime(2026, 1, 15, tzinfo=ZoneInfo(timezone)).utcoffset()
    if offset is not None:
        difference = abs(offset.total_seconds() / 3600 - lon / 15)
        if min(difference, abs(difference - 24)) > 4:
            flags.append("longitude_timezone_mismatch_review")
    return flags


def _park(record: sqlite3.Row) -> dict[str, Any]:
    source = json.loads(record["source_json"])
    patch = json.loads(record["overrides_json"])
    row: dict[str, Any] = {
        "park_id": record["park_id"],
        "source_name": source["name"],
        "display_name": source["name"],
        "operator": source["operator"],
        "country": source["country"],
        "continent": source["continent"],
        "lat": source["lat"],
        "lon": source["lon"],
        "timezone": source["timezone"],
        "source_lat": source["lat"],
        "source_lon": source["lon"],
        "source_timezone": source["timezone"],
        "enabled": bool(record["enabled"]),
        "available": bool(record["available"]),
        "source_observed_at": record["source_observed_at"],
        "observed_at": record["source_observed_at"],
        "is_demo": source.get("is_demo", False),
    }
    row.update({key: value for key, value in patch.items() if value is not None})
    row["geography_flags"] = geography_flags(
        row["lat"], row["lon"], row["timezone"], row["continent"]
    )
    row["source_geography_flags"] = geography_flags(
        source["lat"], source["lon"], source["timezone"], source["continent"]
    )
    row["has_metadata_override"] = bool(patch)
    return row


def list_parks(settings: Settings) -> list[dict[str, Any]]:
    with _database(settings) as db:
        return sorted(
            (_park(row) for row in db.execute("SELECT * FROM parks")),
            key=lambda p: p["display_name"],
        )


def _publish_parks(settings: Settings, db: sqlite3.Connection, now: datetime) -> None:
    rows = [_park(row) for row in db.execute("SELECT * FROM parks")]
    configured = (
        set(load_park_ids(settings.parks_file)) if settings.park_selection_mode == "yaml" else None
    )
    for row in rows:
        row["enabled"] = (
            row["enabled"]
            and row["available"]
            and (configured is None or row["park_id"] in configured)
        )
        row["observed_at"] = now
        row["geography_flags_json"] = json.dumps(row["geography_flags"])
    write_optional(settings, "park_registry", rows, now, uuid.uuid4().hex)


def sync_catalogue(settings: Settings, payload: Any, observed_at: datetime) -> dict[str, int]:
    """Register all catalogue parks. New parks start enabled; existing pauses persist."""
    rows = parse_parks(payload, observed_at, settings.is_demo)
    fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    selection = (
        load_park_ids(settings.parks_file) if settings.park_selection_mode == "yaml" else None
    )
    publication_signature = hashlib.sha256(
        json.dumps([fingerprint, settings.park_selection_mode, selection]).encode()
    ).hexdigest()
    initialize_optional_raw(settings)
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(settings.state_dir / "registry.lock"), timeout=60), _database(settings) as db:
        prior = db.execute("SELECT value FROM registry_state WHERE key='catalogue_hash'").fetchone()
        if prior and prior[0] == publication_signature:
            return {"park_count": len(rows), "new_parks": 0}
        now = datetime.now(UTC)
        existing = {row[0] for row in db.execute("SELECT park_id FROM parks")}
        db.execute("UPDATE parks SET available=0")
        for row in rows:
            source = json.dumps(row, default=str)
            db.execute(
                "INSERT INTO parks(park_id,source_json,source_observed_at) VALUES(?,?,?) "
                "ON CONFLICT(park_id) DO UPDATE SET source_json=excluded.source_json, "
                "available=1,source_observed_at=excluded.source_observed_at",
                (row["park_id"], source, as_utc(observed_at).isoformat()),
            )
        db.execute(
            "INSERT OR REPLACE INTO registry_state VALUES('catalogue_hash',?)",
            (publication_signature,),
        )
        _audit(
            db,
            "catalogue",
            "all",
            "sync",
            None,
            {"park_count": len(rows), "sha256": fingerprint},
            "collector",
            "Provider catalogue refresh",
            now,
        )
        _publish_parks(settings, db, now)
        return {
            "park_count": len(rows),
            "new_parks": sum(row["park_id"] not in existing for row in rows),
        }


def selected_park_ids(settings: Settings) -> list[int]:
    parks = list_parks(settings)
    if settings.park_selection_mode == "all":
        ids = [park["park_id"] for park in parks if park["enabled"] and park["available"]]
        if not parks:
            # Preserve collection on first catalogue outage using the explicit list.
            return load_park_ids(settings.parks_file)
        return sorted(ids)
    configured = load_park_ids(settings.parks_file)
    inactive = {park["park_id"] for park in parks if not park["enabled"] or not park["available"]}
    return [park_id for park_id in configured if park_id not in inactive]


def set_park_enabled(
    settings: Settings, park_id: int, enabled: bool, *, actor: str, reason: str
) -> dict[str, Any]:
    _live_edit(settings, actor, reason)
    if not isinstance(enabled, bool):
        raise ValueError("enabled must be boolean")
    initialize_optional_raw(settings)
    with FileLock(str(settings.state_dir / "registry.lock"), timeout=60), _database(settings) as db:
        row = db.execute("SELECT * FROM parks WHERE park_id=?", (park_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown park; synchronize the catalogue first")
        before = _park(row)
        db.execute("UPDATE parks SET enabled=? WHERE park_id=?", (enabled, park_id))
        now = datetime.now(UTC)
        _audit(
            db,
            "park",
            str(park_id),
            "enable" if enabled else "pause",
            before["enabled"],
            enabled,
            actor,
            reason,
            now,
        )
        _publish_parks(settings, db, now)
        return {**before, "enabled": enabled}


def update_park_metadata(
    settings: Settings, park_id: int, patch: dict[str, Any], *, actor: str, reason: str
) -> dict[str, Any]:
    _live_edit(settings, actor, reason)
    validated = ParkPatch.model_validate(patch).model_dump(exclude_unset=True)
    if not validated:
        raise ValueError("No metadata changes supplied")
    with FileLock(str(settings.state_dir / "registry.lock"), timeout=60), _database(settings) as db:
        row = db.execute("SELECT * FROM parks WHERE park_id=?", (park_id,)).fetchone()
        if row is None:
            raise ValueError("Unknown park; synchronize the catalogue first")
        before = json.loads(row["overrides_json"])
        after = {**before, **validated}
        after = {key: value for key, value in after.items() if value is not None}
        now = datetime.now(UTC)
        db.execute(
            "UPDATE parks SET overrides_json=? WHERE park_id=?", (json.dumps(after), park_id)
        )
        _audit(db, "park", str(park_id), "metadata_override", before, after, actor, reason, now)
        _publish_parks(settings, db, now)
        result = db.execute("SELECT * FROM parks WHERE park_id=?", (park_id,)).fetchone()
        assert result is not None
        return _park(result)


def update_ride_metadata(
    settings: Settings,
    park_id: int,
    ride_id: int,
    patch: dict[str, Any],
    *,
    actor: str,
    reason: str,
) -> dict[str, Any]:
    _live_edit(settings, actor, reason)
    if ride_id <= 0:
        raise ValueError("ride_id must be positive")
    validated = RidePatch.model_validate(patch).model_dump(exclude_unset=True)
    if not validated:
        raise ValueError("No ride metadata changes supplied")
    with FileLock(str(settings.state_dir / "registry.lock"), timeout=60), _database(settings) as db:
        if db.execute("SELECT 1 FROM parks WHERE park_id=?", (park_id,)).fetchone() is None:
            raise ValueError("Unknown park")
        prior = db.execute(
            "SELECT patch_json FROM ride_overrides WHERE park_id=? AND ride_id=?",
            (park_id, ride_id),
        ).fetchone()
        before = json.loads(prior[0]) if prior else {}
        after = {**before, **validated}
        now = datetime.now(UTC)
        db.execute(
            "INSERT OR REPLACE INTO ride_overrides VALUES(?,?,?,?,?,?)",
            (park_id, ride_id, json.dumps(after), actor, reason, now.isoformat()),
        )
        _audit(
            db,
            "ride",
            f"{park_id}/{ride_id}",
            "metadata_override",
            before,
            after,
            actor,
            reason,
            now,
        )
        row = {
            "park_id": park_id,
            "ride_id": ride_id,
            **after,
            "actor": actor,
            "reason": reason,
            "observed_at": now,
            "is_demo": False,
        }
        write_optional(settings, "ride_overrides", [row], now, uuid.uuid4().hex, park_id)
        return row


def list_ride_overrides(settings: Settings) -> list[dict[str, Any]]:
    with _database(settings) as db:
        return [
            {
                "park_id": row["park_id"],
                "ride_id": row["ride_id"],
                **json.loads(row["patch_json"]),
                "actor": row["actor"],
                "reason": row["reason"],
                "observed_at": row["observed_at"],
            }
            for row in db.execute("SELECT * FROM ride_overrides ORDER BY park_id,ride_id")
        ]


def audit_history(settings: Settings, limit: int = 100) -> list[dict[str, Any]]:
    with _database(settings) as db:
        return [
            dict(row)
            for row in db.execute(
                "SELECT * FROM registry_audit ORDER BY observed_at DESC LIMIT ?",
                (max(1, min(limit, 1000)),),
            )
        ]


def record_cycle(settings: Settings, state: dict[str, Any]) -> None:
    now = datetime.now(UTC)
    record = {**state, "observed_at": now, "is_demo": settings.is_demo}
    with _database(settings) as db:
        db.execute(
            "INSERT OR REPLACE INTO cycles VALUES(?,?,?)",
            (state["cycle_id"], json.dumps(record, default=str), now.isoformat()),
        )
        if state["event"] in {"cycle_started", "cycle_finished"}:
            write_optional(settings, "cycle_log", [record], now, state["cycle_id"])


def latest_cycle(settings: Settings) -> dict[str, Any] | None:
    with _database(settings) as db:
        row = db.execute(
            "SELECT state_json FROM cycles ORDER BY observed_at DESC LIMIT 1"
        ).fetchone()
        return json.loads(row[0]) if row else None
