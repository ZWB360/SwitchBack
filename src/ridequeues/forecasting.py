"""Chronological posted-wait baselines with labels released only when observed."""

from __future__ import annotations

import heapq
from bisect import bisect_left, bisect_right
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import groupby
from math import exp
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import numpy as np
import pyarrow as pa

from ridequeues.config import Settings

HORIZONS = (15, 30, 60)
UTC_TYPE = pa.timestamp("us", tz="UTC")
PREDICTION_SCHEMA = pa.schema(
    [
        ("park_id", pa.int64()),
        ("ride_id", pa.int64()),
        ("horizon_minutes", pa.int64()),
        ("model_name", pa.string()),
        ("origin_at", UTC_TYPE),
        ("target_at", UTC_TYPE),
        ("predicted_wait_minutes", pa.float64()),
        ("lower_wait_minutes", pa.float64()),
        ("upper_wait_minutes", pa.float64()),
        ("support_count", pa.int64()),
        ("support_kind", pa.string()),
        ("calibration_count", pa.int64()),
        ("history_days", pa.int64()),
        ("confidence_label", pa.string()),
        ("training_latest_at", UTC_TYPE),
        ("calibration_latest_at", UTC_TYPE),
        ("feature_observed_at", UTC_TYPE),
        ("is_demo", pa.bool_()),
    ]
)
POINT_SCHEMA = pa.schema(
    list(PREDICTION_SCHEMA)
    + [
        ("observed_wait_minutes", pa.float64()),
        ("label_observed_at", UTC_TYPE),
        ("label_delay_minutes", pa.float64()),
        ("local_date", pa.date32()),
    ]
)


@dataclass(frozen=True, slots=True)
class Reading:
    observed_at: datetime
    source_updated_at: datetime
    wait_minutes: float
    local_date: date
    day_of_week: int
    slot_index: int
    usable: bool = True


@dataclass(frozen=True, slots=True)
class Seasonal:
    mean: float
    support: int
    latest_at: datetime | None


def _models(
    current: float, trend: float, horizon: int, origin: Seasonal | None, target: Seasonal | None
) -> list[tuple[str, float, int, str, datetime | None]]:
    predictions: list[tuple[str, float, int, str, datetime | None]] = [
        ("persistence", current, 1, "current_reading", None)
    ]
    if target is not None:
        predictions.append(
            ("seasonal", target.mean, target.support, "historical_days", target.latest_at)
        )
        if origin is not None:
            decay = exp(-horizon / 60.0)
            prediction = (
                target.mean
                + decay * (current - origin.mean)
                + 0.25 * decay * min(horizon / 15.0, 2.0) * max(-60.0, min(60.0, trend))
            )
            latest = (
                max(at for at in (origin.latest_at, target.latest_at) if at is not None)
                if origin.latest_at or target.latest_at
                else None
            )
            predictions.append(
                (
                    "adaptive_seasonal",
                    max(0.0, min(600.0, prediction)),
                    min(origin.support, target.support),
                    "historical_days",
                    latest,
                )
            )
    return predictions


def _prediction_row(
    park_id: int,
    ride_id: int,
    origin_at: datetime,
    horizon: int,
    model: tuple[str, float, int, str, datetime | None],
    errors: list[tuple[datetime, float]],
    history_days: int,
    is_demo: bool,
) -> dict[str, Any]:
    name, prediction, support, support_kind, training_latest = model
    # Every residual must have been measurable before this prediction's origin.
    prior = [(at, error) for at, error in errors if at < origin_at][-200:]
    lower = upper = None
    if len(prior) >= 10:
        q10, q90 = np.quantile([error for _, error in prior], [0.1, 0.9])
        lower = max(0.0, min(prediction, prediction + float(q10)))
        upper = min(600.0, max(prediction, prediction + float(q90)))
    return {
        "park_id": park_id,
        "ride_id": ride_id,
        "horizon_minutes": horizon,
        "model_name": name,
        "origin_at": origin_at,
        "target_at": origin_at + timedelta(minutes=horizon),
        "predicted_wait_minutes": prediction,
        "lower_wait_minutes": lower,
        "upper_wait_minutes": upper,
        "support_count": support,
        "support_kind": support_kind,
        "calibration_count": len(prior),
        "history_days": history_days,
        "confidence_label": "Calibrated historical residuals"
        if len(prior) >= 30
        else "Limited calibration"
        if len(prior) >= 10
        else "Insufficient interval history",
        "training_latest_at": training_latest,
        "calibration_latest_at": max((at for at, _ in prior), default=None),
        "feature_observed_at": origin_at,
        "is_demo": is_demo,
    }


def evaluate_ride(
    readings: list[Reading],
    *,
    park_id: int,
    ride_id: int,
    timezone: str,
    is_demo: bool,
    training_days: int = 56,
    min_days: int = 3,
    gap_minutes: int = 20,
) -> list[dict[str, Any]]:
    """Evaluate hourly origins on the last seven local dates, with seven warmup days.

    Seasonal state is updated one completed local day at a time. Future target
    labels are queued and cannot enter interval calibration until their actual
    receipt time is earlier than a later forecast origin. Targets must be observed
    within ten minutes after the stated horizon and cannot cross collection gaps.
    """
    if not readings:
        return []
    readings = sorted(readings, key=lambda row: row.observed_at)
    zone = ZoneInfo(timezone)
    final_date = readings[-1].local_date
    warmup_start, test_start = final_date - timedelta(days=13), final_date - timedelta(days=6)
    times = [row.observed_at for row in readings]
    gaps = [0]
    for previous, current in zip(readings, readings[1:], strict=False):
        gaps.append(
            gaps[-1]
            + int((current.observed_at - previous.observed_at).total_seconds() > gap_minutes * 60)
        )
    history: dict[tuple[int, int], list[tuple[date, float, datetime]]] = defaultdict(list)
    daily: dict[int, list[tuple[float, datetime]]] = defaultdict(list)
    current_date = readings[0].local_date
    seen_sources: set[datetime] = set()
    observed_dates: set[date] = set()
    errors: dict[tuple[str, int], deque[tuple[datetime, float]]] = defaultdict(
        lambda: deque(maxlen=200)
    )
    pending: list[tuple[datetime, int, str, int, float]] = []
    sequence = 0
    previous_origin_hour: datetime | None = None
    points: list[dict[str, Any]] = []

    def seasonal(target_at: datetime, origin_date: date) -> Seasonal | None:
        local = target_at.astimezone(zone)
        slot = local.hour * 4 + local.minute // 15
        cutoff = origin_date - timedelta(days=training_days)
        rows = [
            row for row in history[(local.isoweekday(), slot)] if cutoff <= row[0] < origin_date
        ]
        if len(rows) < min_days:
            return None
        return Seasonal(
            float(np.mean([row[1] for row in rows])), len(rows), max(row[2] for row in rows)
        )

    for index, reading in enumerate(readings):
        if reading.local_date != current_date:
            for slot, values in daily.items():
                history[(current_date.isoweekday(), slot)].append(
                    (
                        current_date,
                        float(np.mean([value for value, _ in values])),
                        max(at for _, at in values),
                    )
                )
            daily.clear()
            current_date = reading.local_date
        while pending and pending[0][0] < reading.observed_at:
            available_at, _, name, horizon, residual = heapq.heappop(pending)
            errors[(name, horizon)].append((available_at, residual))
        if not reading.usable:
            continue
        observed_dates.add(reading.local_date)
        if reading.source_updated_at not in seen_sources:
            daily[reading.slot_index].append((reading.wait_minutes, reading.observed_at))
            seen_sources.add(reading.source_updated_at)
        origin_hour = reading.observed_at.replace(minute=0, second=0, microsecond=0)
        if reading.local_date < warmup_start or origin_hour == previous_origin_hour:
            continue
        previous_origin_hour = origin_hour
        prior_index = bisect_right(times, reading.observed_at - timedelta(minutes=15)) - 1
        trend = 0.0
        if (
            prior_index >= 0
            and readings[prior_index].usable
            and (reading.observed_at - times[prior_index]).total_seconds() <= 25 * 60
        ):
            trend = reading.wait_minutes - readings[prior_index].wait_minutes
        origin_seasonal = seasonal(reading.observed_at, reading.local_date)
        for horizon in HORIZONS:
            target_at = reading.observed_at + timedelta(minutes=horizon)
            target_index = bisect_left(times, target_at)
            if target_index >= len(readings):
                continue
            label = readings[target_index]
            delay = (label.observed_at - target_at).total_seconds() / 60
            if not label.usable or delay > 10 or gaps[target_index] != gaps[index]:
                continue
            for model in _models(
                reading.wait_minutes,
                trend,
                horizon,
                origin_seasonal,
                seasonal(target_at, reading.local_date),
            ):
                row = _prediction_row(
                    park_id,
                    ride_id,
                    reading.observed_at,
                    horizon,
                    model,
                    list(errors[(model[0], horizon)]),
                    len(observed_dates),
                    is_demo,
                )
                row.update(
                    observed_wait_minutes=label.wait_minutes,
                    label_observed_at=label.observed_at,
                    label_delay_minutes=delay,
                    local_date=reading.local_date,
                )
                if reading.local_date >= test_start:
                    points.append(row)
                sequence += 1
                heapq.heappush(
                    pending,
                    (label.observed_at, sequence, model[0], horizon, label.wait_minutes - model[1]),
                )
    return points


def _write_table(
    connection: duckdb.DuckDBPyConnection, name: str, rows: list[dict[str, Any]], schema: pa.Schema
) -> None:
    table = pa.Table.from_pylist(rows, schema=schema)
    connection.register("_rq_forecast_rows", table)
    try:
        connection.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM _rq_forecast_rows")
    finally:
        connection.unregister("_rq_forecast_rows")


def _iter_rows(connection: duckdb.DuckDBPyConnection, days: int) -> Any:
    cursor = connection.execute(
        """SELECT w.park_id,w.ride_id,w.observed_at,w.source_updated_at,w.wait_minutes,
        w.local_date,w.day_of_week,w.slot_index,w.is_open AND NOT w.is_stale AND NOT w.is_outlier AND NOT w.is_unknown AS usable
        FROM stg_wait_times w JOIN int_complete_polls p USING(cycle_id,park_id)
        JOIN dim_ride d ON w.park_id=d.park_id AND w.ride_id=d.ride_id AND d.is_current AND NOT d.is_retired AND d.include_in_comparison
        WHERE w.observed_at >= (SELECT max(observed_at) FROM stg_collection_log) - ? * INTERVAL '1 day'
        ORDER BY w.park_id,w.ride_id,w.observed_at""",
        [days + 1],
    )
    while rows := cursor.fetchmany(10_000):
        yield from rows


def _evaluate_all(connection: duckdb.DuckDBPyConnection, settings: Settings) -> None:
    zones = dict(connection.execute("SELECT park_id,timezone FROM dim_park").fetchall())
    points: list[dict[str, Any]] = []
    for (park_id, ride_id), group in groupby(
        _iter_rows(connection, settings.forecast_training_days), key=lambda row: (row[0], row[1])
    ):
        readings = [
            Reading(
                row[2], row[3] or row[2], float(row[4] or 0), row[5], row[6], row[7], bool(row[8])
            )
            for row in group
        ]
        points.extend(
            evaluate_ride(
                readings,
                park_id=park_id,
                ride_id=ride_id,
                timezone=zones[park_id],
                is_demo=settings.is_demo,
                training_days=settings.forecast_training_days,
                min_days=settings.forecast_min_days,
                gap_minutes=settings.gap_threshold_minutes,
            )
        )
    _write_table(connection, "mart_forecast_backtest_points", points, POINT_SCHEMA)
    connection.execute("""CREATE OR REPLACE TABLE mart_forecast_evaluation AS
        SELECT park_id,ride_id,horizon_minutes,model_name,count(*) AS test_points,
        count(DISTINCT local_date) AS test_days,
        avg(abs(predicted_wait_minutes-observed_wait_minutes)) AS mae_minutes,
        avg(predicted_wait_minutes-observed_wait_minutes) AS bias_minutes,
        100.0*avg(CASE WHEN lower_wait_minutes IS NOT NULL THEN CASE WHEN observed_wait_minutes BETWEEN lower_wait_minutes AND upper_wait_minutes THEN 1 ELSE 0 END END) AS coverage_pct,
        avg(upper_wait_minutes-lower_wait_minutes) AS mean_interval_width,
        count(lower_wait_minutes) AS interval_points,
        max(training_latest_at) AS training_cutoff_at,min(origin_at) AS test_start_at,max(origin_at) AS test_end_at,
        max(CAST(is_demo AS INTEGER))=1 AS is_demo
        FROM mart_forecast_backtest_points GROUP BY 1,2,3,4""")
    # Compare each model with persistence on exactly the same origins and labels.
    # Seasonal support differs by ride/date; unmatched aggregate MAEs are not a skill score.
    connection.execute("""CREATE OR REPLACE TABLE mart_forecast_comparison AS
        SELECT p.park_id,p.ride_id,p.horizon_minutes,p.model_name,count(*) AS comparison_points,
        avg(abs(p.predicted_wait_minutes-p.observed_wait_minutes)) AS model_mae_minutes,
        avg(abs(b.predicted_wait_minutes-b.observed_wait_minutes)) AS persistence_mae_minutes,
        100.0*(1-avg(abs(p.predicted_wait_minutes-p.observed_wait_minutes))/nullif(avg(abs(b.predicted_wait_minutes-b.observed_wait_minutes)),0)) AS skill_vs_persistence_pct,
        min(p.origin_at) AS test_start_at,max(p.origin_at) AS test_end_at,
        max(CAST(p.is_demo AS INTEGER))=1 AS is_demo
        FROM mart_forecast_backtest_points p JOIN mart_forecast_backtest_points b
        ON p.park_id=b.park_id AND p.ride_id=b.ride_id AND p.horizon_minutes=b.horizon_minutes
        AND p.origin_at=b.origin_at AND b.model_name='persistence'
        GROUP BY 1,2,3,4""")


def _current_predictions(connection: duckdb.DuckDBPyConnection, settings: Settings) -> None:
    zones = dict(connection.execute("SELECT park_id,timezone FROM dim_park").fetchall())
    history_days = dict(
        connection.execute("SELECT park_id,history_days FROM mart_data_health").fetchall()
    )
    baselines = {
        (row[0], row[1], row[2], row[3]): Seasonal(float(row[4]), int(row[5]), row[6])
        for row in connection.execute(
            "SELECT park_id,ride_id,forecast_local_date,slot_index,predicted_wait_minutes,support_count,training_latest_at FROM mart_forecast"
        ).fetchall()
    }
    errors: dict[tuple[int, int, str, int], list[tuple[datetime, float]]] = defaultdict(list)
    for row in connection.execute("""SELECT p.park_id,p.ride_id,p.model_name,p.horizon_minutes,p.label_observed_at,
        p.observed_wait_minutes-p.predicted_wait_minutes AS residual
        FROM mart_forecast_backtest_points p JOIN mart_live_board b USING(park_id,ride_id)
        WHERE p.label_observed_at<b.observed_at
        QUALIFY row_number() OVER(PARTITION BY p.park_id,p.ride_id,p.model_name,p.horizon_minutes ORDER BY p.label_observed_at DESC)<=200
        ORDER BY p.label_observed_at""").fetchall():
        errors[(row[0], row[1], row[2], row[3])].append((row[4], row[5]))
    output = []
    for (
        park_id,
        ride_id,
        origin_at,
        wait,
        trend,
    ) in connection.execute("""SELECT park_id,ride_id,observed_at,wait_minutes,coalesce(wait_change_15m,0)
        FROM mart_live_board WHERE is_open AND NOT is_stale AND NOT is_outlier AND NOT is_unknown AND include_in_comparison""").fetchall():
        zone = ZoneInfo(zones[park_id])
        origin_local = origin_at.astimezone(zone)
        origin = baselines.get(
            (
                park_id,
                ride_id,
                origin_local.date(),
                origin_local.hour * 4 + origin_local.minute // 15,
            )
        )
        if origin is not None and origin.latest_at is not None and origin.latest_at >= origin_at:
            origin = None
        for horizon in HORIZONS:
            target_local = (origin_at + timedelta(minutes=horizon)).astimezone(zone)
            target = baselines.get(
                (
                    park_id,
                    ride_id,
                    target_local.date(),
                    target_local.hour * 4 + target_local.minute // 15,
                )
            )
            if (
                target is not None
                and target.latest_at is not None
                and target.latest_at >= origin_at
            ):
                target = None
            for model in _models(float(wait), float(trend), horizon, origin, target):
                output.append(
                    _prediction_row(
                        park_id,
                        ride_id,
                        origin_at,
                        horizon,
                        model,
                        errors[(park_id, ride_id, model[0], horizon)],
                        history_days.get(park_id, 0),
                        settings.is_demo,
                    )
                )
    _write_table(connection, "mart_forecast_horizons", output, PREDICTION_SCHEMA)


def refresh_forecasts(
    connection: duckdb.DuckDBPyConnection, settings: Settings, *, evaluate: bool
) -> None:
    """Refresh expensive temporal evaluation on schedule; update live horizons each build."""
    connection.execute("SET TimeZone='UTC'")
    if evaluate:
        _evaluate_all(connection, settings)
    _current_predictions(connection, settings)
    validation = connection.execute("""SELECT count(*) FROM mart_forecast_backtest_points
        WHERE training_latest_at>=origin_at OR calibration_latest_at>=origin_at
        OR feature_observed_at>origin_at OR label_observed_at<target_at
        OR label_delay_minutes>10 OR predicted_wait_minutes NOT BETWEEN 0 AND 600""").fetchone()
    assert validation is not None
    violations = validation[0]
    current_validation = connection.execute("""SELECT count(*) FROM mart_forecast_horizons
        WHERE training_latest_at>=origin_at OR calibration_latest_at>=origin_at
        OR feature_observed_at>origin_at OR predicted_wait_minutes NOT BETWEEN 0 AND 600
        OR lower_wait_minutes>predicted_wait_minutes OR upper_wait_minutes<predicted_wait_minutes""").fetchone()
    assert current_validation is not None
    violations += current_validation[0]
    if violations:
        raise ValueError(f"Forecast chronology or range validation failed for {violations} rows")
