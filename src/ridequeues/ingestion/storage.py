"""Explicit Arrow contracts and atomic, immutable Parquet publication."""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.parsing import as_utc

UTC_TIMESTAMP = pa.timestamp("us", tz="UTC")
WAIT_TIMES_SCHEMA = pa.schema(
    [
        ("cycle_id", pa.string()),
        ("park_id", pa.int64()),
        ("ride_id", pa.int64()),
        ("ride_name", pa.string()),
        ("land_id", pa.int64()),
        ("land_name", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("source_updated_at", UTC_TIMESTAMP),
        ("wait_minutes", pa.int64()),
        ("is_open", pa.bool_()),
        ("is_demo", pa.bool_()),
        ("payload_json", pa.string()),
    ]
)
PARKS_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("name", pa.string()),
        ("operator", pa.string()),
        ("operator_id", pa.int64()),
        ("country", pa.string()),
        ("continent", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("timezone", pa.string()),
        ("observed_at", UTC_TIMESTAMP),
        ("is_demo", pa.bool_()),
    ]
)
COLLECTION_LOG_SCHEMA = pa.schema(
    [
        ("cycle_id", pa.string()),
        ("park_id", pa.int64()),
        ("observed_at", UTC_TIMESTAMP),
        ("http_status", pa.int64()),
        ("ride_count", pa.int64()),
        ("duration_ms", pa.float64()),
        ("error", pa.string()),
        ("is_demo", pa.bool_()),
    ]
)


def atomic_bytes(path: Path, body: bytes) -> None:
    """Publish once with a same-directory hard link; never replace an existing file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # Repeating the destination name can exceed Windows path limits in deep roots.
    temporary = path.with_name(f".{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
        # link() is atomic and fails if destination already exists on Windows/Linux.
        os.link(temporary, path)
        if os.name == "posix":
            # Flush the new directory entry as well as the file contents on hosts.
            directory_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> Path:
    table = pa.Table.from_pylist(rows, schema=schema)
    buffer = pa.BufferOutputStream()
    pq.write_table(table, buffer, compression="zstd", version="2.6")
    atomic_bytes(path, buffer.getvalue().to_pybytes())
    return path


def initialize_raw(settings: Settings) -> None:
    """Empty typed files make an unpopulated installation queryable."""
    settings.raw_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(settings.raw_dir / ".initialize.lock"), timeout=60):
        for name, schema in (
            ("wait_times", WAIT_TIMES_SCHEMA),
            ("parks", PARKS_SCHEMA),
            ("collection_log", COLLECTION_LOG_SCHEMA),
        ):
            path = settings.raw_dir / name / "_schema.parquet"
            if not path.exists():
                _write_parquet(path, [], schema)


def _destination(
    settings: Settings,
    dataset: str,
    observed_at: datetime,
    cycle_id: str,
    park_id: int | None = None,
) -> Path:
    observed_at = as_utc(observed_at)
    if not cycle_id or any(
        c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"
        for c in cycle_id
    ):
        raise ValueError("cycle_id must be a non-empty safe filename identifier")
    parent = settings.raw_dir / dataset
    if park_id is not None:
        if park_id <= 0:
            raise ValueError("park_id must be positive")
        parent /= f"park_id={park_id}"
    parent /= f"dt={observed_at:%Y-%m-%d}"
    return parent / f"{observed_at:%H%M%S%f}_{cycle_id}_{uuid.uuid4().hex}.parquet"


def write_wait_times(
    rows: list[dict[str, Any]],
    settings: Settings,
    park_id: int,
    observed_at: datetime,
    cycle_id: str,
) -> Path:
    return _write_parquet(
        _destination(settings, "wait_times", observed_at, cycle_id, park_id),
        rows,
        WAIT_TIMES_SCHEMA,
    )


def write_parks(
    rows: list[dict[str, Any]], settings: Settings, observed_at: datetime, cycle_id: str
) -> Path:
    return _write_parquet(
        _destination(settings, "parks", observed_at, cycle_id), rows, PARKS_SCHEMA
    )


def write_collection_log(
    rows: list[dict[str, Any]],
    settings: Settings,
    park_id: int,
    observed_at: datetime,
    cycle_id: str,
) -> Path:
    return _write_parquet(
        _destination(settings, "collection_log", observed_at, cycle_id, park_id),
        rows,
        COLLECTION_LOG_SCHEMA,
    )


def write_evidence(
    body: bytes,
    metadata: dict[str, Any],
    settings: Settings,
    observed_at: datetime,
    cycle_id: str,
    park_id: int | None,
) -> Path:
    path = _destination(settings, "evidence", observed_at, cycle_id, park_id).with_suffix(".json")
    atomic_bytes(path, body)
    atomic_bytes(
        path.with_suffix(".metadata.json"),
        json.dumps(metadata, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    return path
