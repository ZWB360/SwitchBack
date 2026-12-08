"""Provenance-preserving imports of published daily park summaries.

These are third-party park/day aggregates, not reconstructed Queue-Times ride
polls. They never enter the primary wait-observation fact or its forecasts.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.storage import atomic_bytes

PROVIDER = "Rope Drop News"
ATTRIBUTION = "Data from Rope Drop News (https://ropedropnews.com), CC BY 4.0"
PARK_SLUGS = {
    6: "magic-kingdom",
    5: "epcot",
    7: "hollywood-studios",
    8: "animal-kingdom",
    16: "disneyland",
    17: "california-adventure",
    334: "epic-universe",
}
HISTORY_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("local_date", pa.date32()),
        ("crowd_level", pa.string()),
        ("average_wait_minutes", pa.float64()),
        ("samples", pa.int64()),
        ("is_wait_outlier", pa.bool_()),
        ("provider", pa.string()),
        ("source_url", pa.string()),
        ("license", pa.string()),
        ("retrieved_at", pa.timestamp("us", tz="UTC")),
        ("is_demo", pa.bool_()),
    ]
)


def parse_daily_history(
    body: bytes, *, park_id: int, retrieved_at: datetime, source_url: str, start: date
) -> list[dict[str, Any]]:
    """Validate the provider's published CSV contract without filling missing days."""
    if retrieved_at.tzinfo is None or retrieved_at.utcoffset() is None:
        raise ValueError("retrieved_at must be timezone-aware")
    retrieved_at = retrieved_at.astimezone(UTC)
    reader = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
    required = {"date", "crowd_level", "average_wait_min", "samples"}
    if not required.issubset(reader.fieldnames or []):
        raise ValueError("Historical CSV has an unexpected schema")
    rows: list[dict[str, Any]] = []
    seen: set[date] = set()
    for number, row in enumerate(reader, start=2):
        if number > 20000:
            raise ValueError("Historical CSV exceeds the 20,000-row limit")
        try:
            day = date.fromisoformat(row["date"])
            average = float(row["average_wait_min"])
            samples = int(row["samples"])
        except (ValueError, TypeError) as exc:
            raise ValueError(f"Invalid historical CSV values at line {number}") from exc
        if not math.isfinite(average) or samples < 0 or day > retrieved_at.date():
            raise ValueError(f"Invalid historical CSV range at line {number}")
        if day in seen:
            raise ValueError(f"Duplicate historical date {day}")
        seen.add(day)
        if day < start:
            continue
        rows.append(
            {
                "park_id": park_id,
                "local_date": day,
                "crowd_level": row["crowd_level"],
                "average_wait_minutes": average,
                "samples": samples,
                "is_wait_outlier": not 0 <= average <= 600,
                "provider": PROVIDER,
                "source_url": source_url,
                "license": "CC BY 4.0",
                "retrieved_at": retrieved_at,
                "is_demo": False,
            }
        )
    return rows


def _save_status(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(state, stream, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def import_daily_history(
    settings: Settings, start: date | None = None, *, client: httpx.Client | None = None
) -> dict[str, Any]:
    """Fetch the seven documented CSVs, at most once per hour per dataset.

    The configured private Queue-Times contact is never sent to this provider.
    Original CSV bodies and metadata are retained even if parsing fails.
    """
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("External historical data requires a separate live dataset")
    now = datetime.now(UTC)
    requested_start = start or date(now.year, 1, 1)
    if requested_start > now.date():
        raise ValueError("Historical start date cannot be in the future")
    root = settings.data_dir / "enrichment" / "history"
    root.mkdir(parents=True, exist_ok=True)
    status_path = settings.state_dir / "history_status.json"
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    owns_client = client is None
    active = client or httpx.Client(timeout=30, follow_redirects=False)
    try:
        with FileLock(str(settings.state_dir / "history.lock"), timeout=5):
            state: dict[str, Any] = (
                json.loads(status_path.read_text(encoding="utf-8"))
                if status_path.exists()
                else {"provider": PROVIDER, "parks": {}}
            )
            last_request = 0.0
            for park_id, slug in PARK_SLUGS.items():
                previous = state["parks"].get(str(park_id), {})
                if previous.get("attempted_at"):
                    age = now - datetime.fromisoformat(previous["attempted_at"])
                    if timedelta(0) <= age < timedelta(hours=1):
                        continue
                retrieved = datetime.now(UTC)
                url = f"https://ropedropnews.com/parks/{slug}/crowd-calendar.csv"
                record: dict[str, Any] = {
                    "park_id": park_id,
                    "requested_start": requested_start.isoformat(),
                    "attempted_at": retrieved.isoformat(),
                    "source_url": url,
                    "error": None,
                }
                try:
                    pause = settings.enrichment_request_delay_seconds - (
                        time.monotonic() - last_request
                    )
                    if pause > 0:
                        time.sleep(pause)
                    last_request = time.monotonic()
                    response = active.get(
                        url,
                        headers={
                            "User-Agent": "RideQueues/0.2 (public daily history research)",
                            "Accept": "text/csv",
                        },
                    )
                    retrieved = datetime.now(UTC)
                    if len(response.content) > 10_000_000:
                        raise ValueError("Historical response exceeds 10 MB")
                    token = f"{retrieved:%Y%m%dT%H%M%S%f}_{uuid.uuid4().hex}"
                    evidence = root / "evidence" / f"park_id={park_id}" / f"{token}.csv"
                    atomic_bytes(evidence, response.content)
                    atomic_bytes(
                        evidence.with_suffix(".metadata.json"),
                        json.dumps(
                            {
                                "provider": PROVIDER,
                                "source_url": url,
                                "license": "CC BY 4.0",
                                "retrieved_at": retrieved.isoformat(),
                                "http_status": response.status_code,
                                "sha256": hashlib.sha256(response.content).hexdigest(),
                            },
                            indent=2,
                        ).encode(),
                    )
                    response.raise_for_status()
                    rows = parse_daily_history(
                        response.content,
                        park_id=park_id,
                        retrieved_at=retrieved,
                        source_url=url,
                        start=requested_start,
                    )
                    buffer = pa.BufferOutputStream()
                    pq.write_table(
                        pa.Table.from_pylist(rows, schema=HISTORY_SCHEMA),
                        buffer,
                        compression="zstd",
                    )
                    atomic_bytes(
                        root / "daily" / f"park_id={park_id}" / f"{token}.parquet",
                        buffer.getvalue().to_pybytes(),
                    )
                    days = [row["local_date"] for row in rows]
                    record.update(
                        rows=len(rows),
                        earliest=min(days).isoformat() if days else None,
                        latest=max(days).isoformat() if days else None,
                        retrieved_at=retrieved.isoformat(),
                    )
                except (httpx.HTTPError, ValueError, OSError, csv.Error) as exc:
                    record["error"] = f"{type(exc).__name__}: {exc}"
                state["parks"][str(park_id)] = record
                _save_status(status_path, state)
            state["attribution"] = ATTRIBUTION
            state["grain"] = "External park/day aggregate; not Queue-Times ride history"
            _save_status(status_path, state)
            return dict(state)
    finally:
        if owns_client:
            active.close()


def read_daily_history(settings: Settings, park_id: int) -> list[dict[str, Any]]:
    """Read the latest published summary per day with its original provenance."""
    if park_id <= 0:
        raise ValueError("park_id must be positive")
    paths = sorted(
        (settings.data_dir / "enrichment/history/daily" / f"park_id={park_id}").glob("*.parquet")
    )
    if not paths:
        return []
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        result = db.execute(
            """
            SELECT * FROM read_parquet(?, hive_partitioning=false)
            QUALIFY row_number() OVER (
                PARTITION BY provider, park_id, local_date ORDER BY retrieved_at DESC
            ) = 1
            ORDER BY local_date
            """,
            [[str(path) for path in paths]],
        )
        names = [column[0] for column in result.description]
        return [dict(zip(names, row, strict=True)) for row in result.fetchall()]
