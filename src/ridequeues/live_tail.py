"""Low-latency raw-tail overlay for fresh live waits during long warehouse builds."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from ridequeues.config import Settings


def _recent_wait_files(raw_dir: Path, park_id: int, lookback_days: int = 2) -> list[Path]:
    """Return raw wait_times Parquet files for ``park_id`` from the newest day folders."""
    park_dir = raw_dir / "wait_times" / f"park_id={park_id}"
    if not park_dir.is_dir():
        return []
    day_dirs = sorted(
        (d for d in park_dir.iterdir() if d.is_dir() and d.name.startswith("dt=")),
        key=lambda d: d.name,
        reverse=True,
    )
    selected: list[Path] = []
    for day_dir in day_dirs[:lookback_days]:
        files = sorted(
            (f for f in day_dir.iterdir() if f.is_file() and f.suffix == ".parquet"),
            key=lambda f: f.name,
        )
        selected.extend(files)
    # Sort chronologically by (dt=YYYY-MM-DD, HHMMSSffffff_...)
    selected.sort(key=lambda f: (f.parent.name, f.name))
    return selected


def _read_parquet_rows(path: Path, columns: list[str]) -> list[dict[str, Any]]:
    try:
        table = pq.ParquetFile(path).read(columns=columns)
    except Exception:
        return []
    return list(table.to_pylist())


def _as_utc(dt: Any) -> datetime | None:
    if not isinstance(dt, datetime):
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def read_live_raw_overlay(
    settings: Settings,
    park_id: int,
    warehouse_rows: list[dict[str, Any]],
    warehouse_built_at: datetime | None,
) -> tuple[list[dict[str, Any]], datetime | None, str]:
    """Merge the newest raw poll for ``park_id`` over published ``mart_live_board`` rows.

    Returns ``(rows, freshest_observed_at, source_label)`` where ``source_label`` is
    ``"raw_tail"`` when raw data is newer than the published warehouse, else ``"warehouse"``.
    """
    files = _recent_wait_files(settings.raw_dir, park_id, lookback_days=2)
    if not files:
        return warehouse_rows, warehouse_built_at, "warehouse"

    latest_file = files[-1]
    cols = [
        "park_id",
        "ride_id",
        "ride_name",
        "land_name",
        "observed_at",
        "source_updated_at",
        "wait_minutes",
        "is_open",
        "is_demo",
    ]
    latest_rows = _read_parquet_rows(latest_file, cols)
    if not latest_rows:
        return warehouse_rows, warehouse_built_at, "warehouse"

    observed_times = [dt for r in latest_rows if (dt := _as_utc(r.get("observed_at"))) is not None]
    latest_obs = max(observed_times, default=None)
    wh_obs_times = [dt for r in warehouse_rows if (dt := _as_utc(r.get("observed_at"))) is not None]
    wh_latest_obs = max(wh_obs_times, default=None)
    if latest_obs is None or (wh_latest_obs is not None and latest_obs <= wh_latest_obs):
        return warehouse_rows, wh_latest_obs or _as_utc(warehouse_built_at), "warehouse"

    # Find a poll ~12-25 minutes earlier to compute a live 15-minute wait delta.
    prior_waits: dict[int, int] = {}
    target_prior = latest_obs - timedelta(minutes=15)
    prior_candidates = files[:-1][-8:]
    best_prior_rows: list[dict[str, Any]] = []
    best_diff = timedelta(hours=24)
    for cand in reversed(prior_candidates):
        rows = _read_parquet_rows(cand, ["ride_id", "observed_at", "wait_minutes", "is_open"])
        if not rows:
            continue
        cand_obs = _as_utc(rows[0].get("observed_at"))
        if cand_obs is None:
            continue
        age_delta = latest_obs - cand_obs
        if timedelta(minutes=8) <= age_delta <= timedelta(minutes=30):
            diff = abs(cand_obs - target_prior)
            if diff < best_diff:
                best_diff = diff
                best_prior_rows = rows
    for row in best_prior_rows:
        rid = row.get("ride_id")
        wm = row.get("wait_minutes")
        if isinstance(rid, int) and row.get("is_open") and isinstance(wm, int):
            prior_waits[rid] = wm

    by_ride = {int(r["ride_id"]): dict(r) for r in warehouse_rows if r.get("ride_id") is not None}
    now_utc = datetime.now(UTC)
    merged: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for raw in latest_rows:
        rid = raw.get("ride_id")
        if not isinstance(rid, int) or rid in seen_ids:
            continue
        seen_ids.add(rid)
        base = by_ride.get(rid, {})
        obs = _as_utc(raw.get("observed_at")) or latest_obs
        src_upd = _as_utc(raw.get("source_updated_at"))
        is_open = bool(raw.get("is_open"))
        wait_min = raw.get("wait_minutes")
        wait_int = int(wait_min) if isinstance(wait_min, int) else None
        src_age = (now_utc - src_upd).total_seconds() / 60.0 if src_upd else None
        col_age = (now_utc - obs).total_seconds() / 60.0 if obs else None
        is_stale = bool(
            (src_age is not None and src_age > settings.stale_after_minutes)
            or (col_age is not None and col_age > settings.stale_after_minutes)
        )
        prior_w = prior_waits.get(rid)
        change_15m = (
            wait_int - prior_w
            if (is_open and wait_int is not None and prior_w is not None)
            else None
        )
        merged.append(
            {
                **base,
                "park_id": park_id,
                "ride_id": rid,
                "ride_name": raw.get("ride_name") or base.get("ride_name") or f"Ride {rid}",
                "land_name": raw.get("land_name") or base.get("land_name"),
                "ride_type": base.get("ride_type") or "unclassified",
                "is_open": is_open,
                "wait_minutes": wait_int,
                "source_updated_at": src_upd,
                "observed_at": obs,
                "source_age_minutes": round(src_age, 1) if src_age is not None else None,
                "collection_age_minutes": round(col_age, 1) if col_age is not None else None,
                "is_stale": is_stale,
                "is_unknown": wait_int is None and is_open,
                "wait_change_15m": change_15m,
                "is_demo": bool(raw.get("is_demo", base.get("is_demo", False))),
                "live_source": "raw_tail",
            }
        )

    merged.sort(
        key=lambda r: (
            -(r["wait_minutes"] if r["is_open"] and r["wait_minutes"] is not None else -1),
            r["ride_id"],
        )
    )
    return merged, latest_obs, "raw_tail"


def read_ride_today_series(
    settings: Settings,
    park_id: int,
    ride_id: int,
    hours: int = 12,
) -> list[dict[str, Any]]:
    """Return chronological recent observations for one ride from raw Parquet files."""
    files = _recent_wait_files(settings.raw_dir, park_id, lookback_days=2)
    if not files:
        return []
    # Bound scan to the last ~160 polls (~13 hours at 5-min cadence) for < 50ms latency.
    recent_files = files[-160:]
    cutoff = datetime.now(UTC) - timedelta(hours=hours)
    points: list[dict[str, Any]] = []
    cols = ["ride_id", "observed_at", "wait_minutes", "is_open"]
    for path in recent_files:
        for row in _read_parquet_rows(path, cols):
            if row.get("ride_id") != ride_id:
                continue
            obs = _as_utc(row.get("observed_at"))
            if obs is None or obs < cutoff:
                continue
            wm = row.get("wait_minutes")
            points.append(
                {
                    "observed_at": obs.isoformat(),
                    "wait_minutes": int(wm) if isinstance(wm, int) else None,
                    "is_open": bool(row.get("is_open")),
                }
            )
    points.sort(key=lambda p: p["observed_at"])
    return points
