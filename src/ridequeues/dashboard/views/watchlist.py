"""Watchlist and alerts page."""

from __future__ import annotations

from datetime import date
from typing import Any, Literal, cast

import pandas as pd
import streamlit as st

from ridequeues.alerts import evaluate_watch_rules, operational_alerts
from ridequeues.dashboard.components import empty, header, table
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.session import _context
from ridequeues.preferences import PreferenceStore, UserPreferences, WatchRule


def evaluate_saved_watches(
    data: DashboardData, store: PreferenceStore, profile: str
) -> UserPreferences:
    prefs = store.get(profile)
    if not prefs.watch_rules:
        return prefs
    observations = data.watch_observations(sorted({rule.park_id for rule in prefs.watch_rules}))
    alerts, state = evaluate_watch_rules(
        prefs.watch_rules,
        cast(list[dict[str, Any]], observations.to_dict("records")),
        prefs.watch_state,
    )
    if alerts or state != prefs.watch_state:
        prefs = store.update(
            profile,
            {"watch_state": state, "notifications": [*prefs.notifications, *alerts]},
            "watch_rules.evaluated",
        )
    return prefs


def watchlist(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    del start, end
    settings, store, profile = _context()
    header(
        "Keep the right queues in view.",
        "Save your favorites and opt into local wait or reopening alerts. No email, push, or external messages are sent.",
        "Watchlist & alerts",
    )
    prefs = evaluate_saved_watches(data, store, profile)
    ride_frame = data.rides(int(park["park_id"]))
    names = dict(zip(ride_frame["ride_id"], ride_frame["ride_name"], strict=True))
    favorite_ids = [
        value for value in prefs.favorite_rides.get(str(park["park_id"]), []) if value in names
    ]
    selected = st.multiselect(
        "Favorite rides in this park",
        list(names),
        default=favorite_ids,
        format_func=lambda value: names[value],
    )
    if st.button("Save favorite rides"):
        store.update(
            profile,
            {"favorite_rides": {**prefs.favorite_rides, str(park["park_id"]): selected}},
            "favorite_rides.changed",
        )
        st.success("Favorite rides saved to this workspace profile.")
    if names:
        with st.form(f"create_watch_{park['park_id']}"):
            a, b, c = st.columns([2, 1.4, 1])
            ride_id = a.selectbox("Watch ride", list(names), format_func=lambda value: names[value])
            kind_label = b.selectbox(
                "Notify me in this app when", ["Wait reaches my threshold", "Ride reopens"]
            )
            threshold = c.number_input(
                "Wait threshold · minutes", min_value=0, max_value=600, value=20
            )
            submitted = st.form_submit_button("Add local watch rule")
        if submitted and ride_id is not None:
            kind: Literal["wait_below", "reopened"] = (
                "wait_below" if kind_label == "Wait reaches my threshold" else "reopened"
            )
            rule = WatchRule(
                park_id=int(park["park_id"]),
                ride_id=int(ride_id),
                kind=kind,
                threshold_minutes=int(threshold) if kind == "wait_below" else None,
            )
            store.update(
                profile,
                {
                    "watch_rules": [
                        *[rule.model_dump() for rule in prefs.watch_rules],
                        rule.model_dump(),
                    ]
                },
                "watch_rule.created",
            )
            st.rerun()
    st.caption(
        "Rules evaluate while the dashboard is open and refreshed. Reopening needs a fresh observed closed→open transition; stale readings never trigger a rule."
    )
    if prefs.watch_rules:
        rule_names = {
            rule.rule_id: f"Park {rule.park_id} · ride {rule.ride_id} · {rule.kind}"
            for rule in prefs.watch_rules
        }
        table(
            pd.DataFrame([rule.model_dump() for rule in prefs.watch_rules]), {"rule_id": None}, 230
        )
        remove = st.multiselect(
            "Remove watch rules", list(rule_names), format_func=lambda value: rule_names[value]
        )
        if st.button("Remove selected rules", disabled=not remove):
            store.update(
                profile,
                {
                    "watch_rules": [
                        rule.model_dump()
                        for rule in prefs.watch_rules
                        if rule.rule_id not in remove
                    ]
                },
                "watch_rules.removed",
            )
            st.rerun()
    st.subheader("Your local notifications")
    if not prefs.notifications:
        empty(
            "No watch rule has triggered yet. Keep this dashboard open with automatic refresh enabled to watch for changes."
        )
    else:
        notices = pd.DataFrame(list(reversed(prefs.notifications)))
        table(
            notices,
            {
                "id": None,
                "rule_id": None,
                "created_at": "Recorded · UTC",
                "message": "Notification",
            },
            290,
        )
        if st.button("Mark all notifications read"):
            store.update(
                profile,
                {"notifications": [{**item, "acknowledged": True} for item in prefs.notifications]},
                "notifications.acknowledged",
            )
            st.rerun()
    st.subheader("Collection and publication notices")
    health = data.health()
    metadata = data.publication().iloc[0]
    built = pd.Timestamp(metadata["built_at"])
    built = built.tz_localize("UTC") if built.tzinfo is None else built.tz_convert("UTC")
    age = None if settings.is_demo else (pd.Timestamp.now(tz="UTC") - built).total_seconds() / 60
    health_rows = cast(list[dict[str, Any]], health.to_dict("records"))
    if settings.is_demo:
        health_rows = [{**row, "age_now_minutes": 0} for row in health_rows]
    issues = operational_alerts(health_rows, age)
    if issues:
        table(pd.DataFrame(issues), {"severity": "Level", "park": "Park", "message": "Notice"}, 350)
    else:
        st.success("No current coverage or freshness notices in this publication.")
    with st.expander("Preference audit"):
        table(pd.DataFrame(store.audit()), height=220)
