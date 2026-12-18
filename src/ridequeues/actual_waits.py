"""Friend-group actual wait-time stopwatch ledger (posted vs. actual calibration)."""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

from ridequeues.config import Settings


@contextmanager
def _db(settings: Settings) -> Iterator[sqlite3.Connection]:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(settings.state_dir / "actual_waits.sqlite", timeout=30)
    con.row_factory = sqlite3.Row
    con.executescript("""
        CREATE TABLE IF NOT EXISTS actual_waits (
            id TEXT PRIMARY KEY,
            park_id INTEGER NOT NULL,
            ride_id INTEGER NOT NULL,
            ride_name TEXT NOT NULL,
            entered_at TEXT NOT NULL,
            boarded_at TEXT NOT NULL,
            actual_minutes REAL NOT NULL,
            posted_minutes INTEGER,
            bias_minutes REAL,
            submitted_by TEXT NOT NULL DEFAULT '',
            note TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_actual_waits_park_ride
            ON actual_waits (park_id, ride_id, created_at DESC);
    """)
    try:
        with con:
            yield con
    finally:
        con.close()


def record_actual_wait(
    settings: Settings,
    *,
    park_id: int,
    ride_id: int,
    ride_name: str,
    entered_at: datetime,
    boarded_at: datetime,
    actual_minutes: float,
    posted_minutes: int | None = None,
    submitted_by: str = "",
    note: str = "",
) -> dict[str, Any]:
    """Persist one observed line-timing measurement and return the saved record."""
    if actual_minutes < 0 or actual_minutes > 360:
        raise ValueError("actual_minutes must be between 0 and 360")
    if entered_at > boarded_at:
        raise ValueError("entered_at must not be after boarded_at")

    entry_id = uuid.uuid4().hex
    created_at = datetime.now(UTC).isoformat()
    actual_rounded = round(float(actual_minutes), 1)
    bias = round(actual_rounded - float(posted_minutes), 1) if posted_minutes is not None else None
    record = {
        "id": entry_id,
        "park_id": int(park_id),
        "ride_id": int(ride_id),
        "ride_name": ride_name.strip()[:160],
        "entered_at": entered_at.astimezone(UTC).isoformat(),
        "boarded_at": boarded_at.astimezone(UTC).isoformat(),
        "actual_minutes": actual_rounded,
        "posted_minutes": int(posted_minutes) if posted_minutes is not None else None,
        "bias_minutes": bias,
        "submitted_by": submitted_by.strip()[:40],
        "note": note.strip()[:200],
        "created_at": created_at,
    }
    with _db(settings) as con:
        con.execute(
            """INSERT INTO actual_waits (
                id, park_id, ride_id, ride_name, entered_at, boarded_at,
                actual_minutes, posted_minutes, bias_minutes, submitted_by, note, created_at
            ) VALUES (
                :id, :park_id, :ride_id, :ride_name, :entered_at, :boarded_at,
                :actual_minutes, :posted_minutes, :bias_minutes, :submitted_by, :note, :created_at
            )""",
            record,
        )
    return record


def list_actual_waits(
    settings: Settings,
    park_id: int,
    *,
    ride_id: int | None = None,
    limit: int = 100,
) -> tuple[list[dict[str, Any]], dict[int, dict[str, Any]]]:
    """Return ``(recent_entries, per_ride_summary)`` for ``park_id``."""
    with _db(settings) as con:
        if ride_id is None:
            rows = con.execute(
                "SELECT * FROM actual_waits WHERE park_id=? ORDER BY created_at DESC LIMIT ?",
                (park_id, limit),
            ).fetchall()
            summary_rows = con.execute(
                """SELECT ride_id,
                          COUNT(*) AS sample_count,
                          ROUND(AVG(actual_minutes), 1) AS avg_actual_minutes,
                          ROUND(AVG(bias_minutes), 1) AS avg_bias_minutes
                   FROM actual_waits
                   WHERE park_id=?
                   GROUP BY ride_id""",
                (park_id,),
            ).fetchall()
        else:
            rows = con.execute(
                "SELECT * FROM actual_waits WHERE park_id=? AND ride_id=? ORDER BY created_at DESC LIMIT ?",
                (park_id, ride_id, limit),
            ).fetchall()
            summary_rows = con.execute(
                """SELECT ride_id,
                          COUNT(*) AS sample_count,
                          ROUND(AVG(actual_minutes), 1) AS avg_actual_minutes,
                          ROUND(AVG(bias_minutes), 1) AS avg_bias_minutes
                   FROM actual_waits
                   WHERE park_id=? AND ride_id=?
                   GROUP BY ride_id""",
                (park_id, ride_id),
            ).fetchall()

    entries = [dict(r) for r in rows]
    summary = {
        int(r["ride_id"]): {
            "sample_count": int(r["sample_count"]),
            "avg_actual_minutes": float(r["avg_actual_minutes"]),
            "avg_bias_minutes": (
                float(r["avg_bias_minutes"]) if r["avg_bias_minutes"] is not None else None
            ),
        }
        for r in summary_rows
    }
    return entries, summary
