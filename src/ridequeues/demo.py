"""Reproducible, explicitly synthetic history using recorded public ride metadata."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.parsing import parse_parks
from ridequeues.ingestion.storage import (
    atomic_bytes,
    initialize_raw,
    write_collection_log,
    write_parks,
    write_wait_times,
)

DISCOVERY = Path(__file__).resolve().parents[2] / "docs/discovery/20260909T033932Z"
DEFAULT_PARK_IDS = (160, 51, 56, 4, 1, 64, 6, 275)


def _ride_metadata(park_id: int) -> list[dict[str, Any]]:
    payload = json.loads((DISCOVERY / f"queue_times_{park_id}.json").read_bytes())
    return [
        {**ride, "land_id": land["id"], "land_name": land["name"]}
        for land in payload["lands"]
        for ride in land["rides"]
    ] + [{**ride, "land_id": None, "land_name": None} for ride in payload["rides"]]


def _posted_wait(ride_id: int, day: date, minute: int, seed: int) -> int:
    """A repeatable day curve with weekday, ride, and day-level variation."""
    base = 12 + ride_id % 41
    midday = 0.45 + 0.75 * math.exp(-(((minute - 840) / 180) ** 2))
    afternoon = 0.3 * math.exp(-(((minute - 1030) / 95) ** 2))
    weekend = 1.3 if day.weekday() >= 5 else 0.85
    day_effect = 0.9 + 0.2 * math.sin(day.toordinal() * 0.73 + seed)
    noise = 5 * math.sin(ride_id * 0.39 + minute * 0.077 + day.toordinal())
    return max(
        0, min(180, 5 * round((base * (midday + afternoon) * weekend * day_effect + noise) / 5))
    )


def generate_demo(
    settings: Settings,
    *,
    days: int = 28,
    seed: int = 42,
    end_at: datetime | None = None,
    park_ids: tuple[int, ...] = DEFAULT_PARK_IDS,
    ride_limit: int | None = None,
) -> dict[str, Any]:
    """Create once; repeated calls return the manifest without modifying raw files.

    Synthetic rows are batched by park and UTC date for fast bootstrapping. The
    live collector instead creates one file per park per poll. Both use the same
    Arrow schema, five-minute poll grain, and ten-minute source reading grain.
    """
    if not settings.is_demo:
        raise ValueError("Demo generation requires is_demo=True and a separate data directory")
    if not 1 <= days <= 90:
        raise ValueError("Demo days must be between 1 and 90")
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    marker = settings.data_dir / "demo.json"
    with FileLock(str(settings.data_dir / ".demo.lock"), timeout=300):
        if marker.exists():
            return dict(json.loads(marker.read_text(encoding="utf-8")))
        if any(settings.raw_dir.glob("**/park_id=*")) or any(
            path.name != "_schema.parquet" for path in settings.raw_dir.glob("**/*.parquet")
        ):
            raise ValueError(
                "Data already exists here. Choose an empty demo directory; raw is immutable."
            )
        anchor = end_at or datetime.combine(datetime.now(UTC).date(), time(14), tzinfo=UTC)
        if anchor.tzinfo is None or anchor.utcoffset() is None:
            raise ValueError("end_at must be timezone-aware")
        anchor = anchor.astimezone(UTC).replace(second=0, microsecond=0)
        initialize_raw(settings)
        catalogue = json.loads((DISCOVERY / "parks.json").read_bytes())
        all_parks = parse_parks(catalogue, anchor - timedelta(days=days), is_demo=True)
        parks = [park for park in all_parks if park["park_id"] in park_ids]
        if len(parks) != len(park_ids):
            raise ValueError("A demo park ID is not present in the recorded catalogue")
        write_parks(parks, settings, anchor - timedelta(days=days), "demo-catalogue")
        total_rows = 0
        total_polls = 0
        for park in parks:
            park_id = int(park["park_id"])
            rides = _ride_metadata(park_id)
            if ride_limit is not None:
                rides = rides[:ride_limit]
            tz = ZoneInfo(park["timezone"])
            local_end = anchor.astimezone(tz).date()
            for day_index in range(days):
                local_day = local_end - timedelta(days=days - 1 - day_index)
                daily_rows: dict[date, list[dict[str, Any]]] = defaultdict(list)
                daily_logs: dict[date, list[dict[str, Any]]] = defaultdict(list)
                for minute in range(7 * 60, 24 * 60, 5):
                    local = datetime.combine(local_day, time(minute // 60, minute % 60), tzinfo=tz)
                    observed = local.astimezone(UTC)
                    if observed > anchor:
                        continue
                    cycle_id = f"demo-{park_id}-{observed:%Y%m%dT%H%M}"
                    # Recorded failures make gaps visible instead of interpolating them away.
                    gap = day_index % 9 == 4 and park_id in (160, 64) and 720 <= minute < 755
                    daily_logs[observed.date()].append(
                        {
                            "cycle_id": cycle_id,
                            "park_id": park_id,
                            "observed_at": observed,
                            "http_status": 503 if gap else 200,
                            "ride_count": 0 if gap else len(rides),
                            "duration_ms": float(120 + (minute + park_id) % 170),
                            "error": "Synthetic demonstration: upstream unavailable"
                            if gap
                            else None,
                            "is_demo": True,
                        }
                    )
                    total_polls += 1
                    if gap:
                        continue
                    for index, ride in enumerate(rides):
                        source = observed - timedelta(minutes=minute % 10, seconds=35)
                        if index == 2 and day_index % 7 == 3 and 780 <= minute <= 825:
                            source = datetime.combine(
                                local_day, time(12, 25), tzinfo=tz
                            ).astimezone(UTC)
                        source_minute = (
                            source.astimezone(tz).hour * 60 + source.astimezone(tz).minute
                        )
                        close_minute = 22 * 60 if park_id in (4, 6, 275) else 20 * 60
                        opened = 9 * 60 <= source_minute < close_minute
                        seasonal = index == 7 and day_index % 6 == 2
                        downtime = (
                            index % 9 == 3 and day_index % 3 == 1 and 850 <= source_minute < 880
                        )
                        delayed = index % 13 == 5 and source_minute < 10 * 60
                        is_open = opened and not seasonal and not downtime and not delayed
                        wait = (
                            _posted_wait(ride["id"], local_day, source_minute, seed)
                            if is_open
                            else 0
                        )
                        # Keep an outlier to prove quality flags do not destroy raw evidence.
                        if day_index == days - 4 and index == 1 and 750 <= source_minute < 760:
                            wait = 725
                        ride_name = ride["name"]
                        if index == 0 and day_index < days // 2:
                            ride_name += " (demo former name)"
                        daily_rows[observed.date()].append(
                            {
                                "cycle_id": cycle_id,
                                "park_id": park_id,
                                "ride_id": ride["id"],
                                "ride_name": ride_name,
                                "land_id": ride["land_id"],
                                "land_name": ride["land_name"],
                                "observed_at": observed,
                                "source_updated_at": source,
                                "wait_minutes": wait,
                                "is_open": is_open,
                                "is_demo": True,
                                "payload_json": '{"synthetic":true,"generator":"ridequeues-demo-v1"}',
                            }
                        )
                        total_rows += 1
                for utc_day, rows in daily_rows.items():
                    write_wait_times(
                        rows,
                        settings,
                        park_id,
                        rows[0]["observed_at"],
                        f"demo-day-{utc_day}-{day_index}",
                    )
                for utc_day, logs in daily_logs.items():
                    write_collection_log(
                        logs,
                        settings,
                        park_id,
                        logs[0]["observed_at"],
                        f"demo-log-{utc_day}-{day_index}",
                    )
        manifest: dict[str, Any] = {
            "is_demo": True,
            "generator": "ridequeues-demo-v1",
            "seed": seed,
            "days": days,
            "as_of_utc": anchor.isoformat(),
            "park_ids": list(park_ids),
            "ride_count": sum(len(_ride_metadata(pid)[:ride_limit]) for pid in park_ids),
            "raw_rows": total_rows,
            "polls": total_polls,
            "metadata_source": "Queue-Times recorded discovery, 2026-09-09 UTC",
            "waits_source": "Entirely synthetic; NOT historical Queue-Times observations",
            "features": [
                "weekday patterns",
                "deduplicated readings",
                "downtime",
                "seasonal closures",
                "collection gaps",
                "stale entries",
                "outliers",
                "ride renames",
            ],
        }
        atomic_bytes(marker, (json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
        return manifest
