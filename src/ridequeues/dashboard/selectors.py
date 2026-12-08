"""Sidebar selectors shared by dashboard pages."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import streamlit as st

from ridequeues.dashboard.data import DashboardData
from ridequeues.preferences import PreferenceStore


def _dates(data: DashboardData, park_id: int, key: str) -> tuple[date, date]:
    bounds = data.bounds(park_id).iloc[0]
    if pd.isna(bounds["first_date"]) or pd.isna(bounds["last_date"]):
        return date.today(), date.today()
    first, last = (
        pd.Timestamp(bounds["first_date"]).date(),
        pd.Timestamp(bounds["last_date"]).date(),
    )
    chosen = st.sidebar.date_input(
        "History date range",
        value=(max(first, last - timedelta(days=13)), last),
        min_value=first,
        max_value=last,
        key=f"dates_{key}_{park_id}",
        help="Historical charts use dates in the selected park's timezone.",
    )
    if isinstance(chosen, (tuple, list)):
        selected_dates = list(chosen)
        if len(selected_dates) == 2:
            return selected_dates[0], selected_dates[1]
        if selected_dates:
            return selected_dates[0], selected_dates[0]
        return first, last
    return (chosen, chosen) if chosen is not None else (first, last)


def _ride_selector(
    data: DashboardData, park_id: int, key: str, default_count: int = 3
) -> list[int]:
    rides = data.rides(park_id)
    names = dict(zip(rides["ride_id"], rides["ride_name"], strict=True))
    choices = list(names)
    featured = data.featured_rides(park_id, default_count)["ride_id"].tolist()
    directory = st.session_state.get("active_data_directory")
    if directory:
        preferences = PreferenceStore(Path(directory)).get(
            str(st.session_state.get("active_profile", "default"))
        )
        favorites = [
            value for value in preferences.favorite_rides.get(str(park_id), []) if value in names
        ]
        if favorites:
            featured = favorites
    return st.multiselect(
        "Choose rides",
        choices,
        default=featured or choices[:default_count],
        format_func=lambda ride_id: names[ride_id],
        key=f"rides_{key}_{park_id}",
        help="The initial selection highlights comparison rides with the highest historical average waits. Change it to suit your visit.",
    )
