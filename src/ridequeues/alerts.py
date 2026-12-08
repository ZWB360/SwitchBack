"""Pure local watch-rule evaluation. No external notifications or network calls."""

from __future__ import annotations

from datetime import UTC, datetime
from math import isfinite
from typing import Any

from ridequeues.preferences import WatchRule


def evaluate_watch_rules(
    rules: list[WatchRule],
    observations: list[dict[str, Any]],
    previous: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Notify on threshold entry or a known closed→open transition, once per change.

    Stale observations never trigger an alert. The first open observation is not
    evidence of reopening; a fresh closed observation must have been seen first.
    """
    rows = {(int(row["park_id"]), int(row["ride_id"])): row for row in observations}
    state = dict(previous)
    alerts: list[dict[str, Any]] = []
    for rule in rules:
        if not rule.enabled:
            continue
        row = rows.get((rule.park_id, rule.ride_id))
        if row is None or row.get("is_stale") or row.get("is_outlier"):
            continue
        marker = str(row.get("source_updated_at") or row.get("observed_at"))
        prior = previous.get(rule.rule_id, {})
        if prior.get("source_marker") == marker:
            continue
        opened = row.get("is_open")
        wait = row.get("wait_minutes")
        if not isinstance(opened, bool) or not isinstance(wait, (int, float)) or not isfinite(wait):
            # Incomplete readings cannot establish a closure or reopening.
            continue
        is_open = opened
        qualifies = bool(
            is_open and wait is not None and float(wait) <= float(rule.threshold_minutes or 0)
        )
        triggered = (
            rule.kind == "wait_below" and qualifies and not prior.get("qualifies", False)
        ) or (rule.kind == "reopened" and is_open and prior.get("is_open") is False)
        if triggered:
            ride_name = str(row.get("ride_name", rule.ride_id))
            message = (
                f"{ride_name} is reporting {float(wait or 0):g} minutes, at or below your threshold."
                if rule.kind == "wait_below"
                else f"{ride_name} is reporting open after a previously observed closure."
            )
            alerts.append(
                {
                    "id": f"{rule.rule_id}:{marker}",
                    "rule_id": rule.rule_id,
                    "park_id": rule.park_id,
                    "ride_id": rule.ride_id,
                    "created_at": datetime.now(UTC).isoformat(),
                    "source_updated_at": marker,
                    "message": message,
                    "acknowledged": False,
                }
            )
        state[rule.rule_id] = {"source_marker": marker, "is_open": is_open, "qualifies": qualifies}
    active_ids = {rule.rule_id for rule in rules}
    return alerts, {key: value for key, value in state.items() if key in active_ids}


def operational_alerts(
    rows: list[dict[str, Any]], build_age_minutes: float | None = None
) -> list[dict[str, str]]:
    results: list[dict[str, str]] = []
    for row in rows:
        name = str(row.get("park_name", row.get("park_id")))
        if row.get("expected_poll") is False:
            continue
        if row.get("has_been_attempted") is False:
            results.append(
                {
                    "severity": "warning",
                    "park": name,
                    "message": "This enabled park has no recorded collection attempt yet.",
                }
            )
            continue
        age = row.get("age_now_minutes")
        if age is not None and float(age) > 20:
            results.append(
                {
                    "severity": "warning",
                    "park": name,
                    "message": f"No collection for {float(age):.0f} minutes.",
                }
            )
        rides = int(row.get("rides_seen") or 0)
        stale = int(row.get("stale_rides") or 0)
        if rides == 0:
            results.append(
                {
                    "severity": "info",
                    "park": name,
                    "message": "The current publication contains no ride entries.",
                }
            )
        elif stale:
            results.append(
                {
                    "severity": "warning",
                    "park": name,
                    "message": f"{stale} of {rides} ride readings are stale.",
                }
            )
    if build_age_minutes is not None and build_age_minutes > 30:
        results.insert(
            0,
            {
                "severity": "warning",
                "park": "Warehouse",
                "message": f"The published warehouse is {build_age_minutes:.0f} minutes old.",
            },
        )
    return results
