"""Forecast backtests must respect what was knowable at each prediction origin."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from ridequeues.forecasting import Reading, evaluate_ride


def _history(days: int = 28) -> list[Reading]:
    rows = []
    for day in range(days):
        for minute in range(0, 125, 5):
            at = datetime(2026, 8, 3, 10, tzinfo=UTC) + timedelta(days=day, minutes=minute)
            wait = 10 + at.isoweekday() * 5 + minute // 15 * 2 + (40 if day == 27 else 0)
            rows.append(
                Reading(
                    at,
                    at - timedelta(minutes=minute % 10),
                    float(wait),
                    at.date(),
                    at.isoweekday(),
                    at.hour * 4 + at.minute // 15,
                )
            )
    return rows


def _evaluate(rows: list[Reading]) -> list[dict[str, object]]:
    return evaluate_ride(rows, park_id=1, ride_id=10, timezone="UTC", is_demo=True)


def test_all_horizons_and_models_have_chronological_training_and_calibration() -> None:
    points = _evaluate(_history())
    assert {row["horizon_minutes"] for row in points} == {15, 30, 60}
    assert {row["model_name"] for row in points} == {"persistence", "seasonal", "adaptive_seasonal"}
    assert any(row["calibration_count"] >= 10 for row in points)
    for row in points:
        assert row["feature_observed_at"] <= row["origin_at"]
        assert row["training_latest_at"] is None or row["training_latest_at"] < row["origin_at"]
        assert (
            row["calibration_latest_at"] is None or row["calibration_latest_at"] < row["origin_at"]
        )
        assert row["target_at"] <= row["label_observed_at"]
        assert 0 <= row["label_delay_minutes"] <= 10


def test_future_wait_changes_cannot_change_earlier_predictions_or_intervals() -> None:
    original = _history()
    cutoff = datetime(2026, 8, 30, 11, 30, tzinfo=UTC)
    changed = [
        replace(row, wait_minutes=row.wait_minutes + 100) if row.observed_at >= cutoff else row
        for row in original
    ]
    first, second = _evaluate(original), _evaluate(changed)
    columns = (
        "origin_at",
        "target_at",
        "model_name",
        "horizon_minutes",
        "predicted_wait_minutes",
        "lower_wait_minutes",
        "upper_wait_minutes",
        "training_latest_at",
        "calibration_latest_at",
    )
    before = [
        tuple(row[column] for column in columns) for row in first if row["origin_at"] < cutoff
    ]
    after = [
        tuple(row[column] for column in columns) for row in second if row["origin_at"] < cutoff
    ]
    assert before == after


def test_cold_start_exposes_persistence_without_fabricated_seasonality_or_intervals() -> None:
    points = _evaluate(_history(1))
    assert points
    assert {row["model_name"] for row in points} == {"persistence"}
    assert all(
        row["lower_wait_minutes"] is None and row["upper_wait_minutes"] is None for row in points
    )
    assert all(
        row["support_count"] == 1 and row["support_kind"] == "current_reading" for row in points
    )


def test_labels_do_not_bridge_a_collection_outage() -> None:
    rows = _history(1)
    rows = [
        row
        for row in rows
        if not (row.observed_at.hour == 10 and 5 <= row.observed_at.minute <= 40)
    ]
    assert not any(row["origin_at"].hour == 10 for row in _evaluate(rows))


def test_adaptive_baseline_uses_known_current_day_deviation() -> None:
    points = [
        row
        for row in _evaluate(_history())
        if row["origin_at"] == datetime(2026, 8, 30, 10, tzinfo=UTC)
        and row["horizon_minutes"] == 15
    ]
    by_model = {row["model_name"]: row for row in points}
    seasonal = by_model["seasonal"]
    adaptive = by_model["adaptive_seasonal"]
    observed = seasonal["observed_wait_minutes"]
    assert abs(adaptive["predicted_wait_minutes"] - observed) < abs(
        seasonal["predicted_wait_minutes"] - observed
    )
    assert by_model["persistence"]["predicted_wait_minutes"] == pytest.approx(85.0)
