"""Trip planner page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.dashboard.components import (
    COLORS,
    chart,
    download,
    empty,
    header,
    insight,
    table,
)
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.panels.context import weather_and_calendar
from ridequeues.dashboard.panels.planning import (
    forecast_comparison,
    itinerary_builder,
    near_term_plan,
    saved_plans,
)
from ridequeues.dashboard.selectors import _ride_selector


def trip_planner(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    del start, end
    park_id = int(park["park_id"])
    header(
        "Build a day around better windows.",
        "Choose your must-do rides and find their lowest predicted wait within your visit hours.",
        "Trip planner · historical baseline",
    )
    saved_plans(park_id)
    rides = _ride_selector(data, park_id, "planner", default_count=5)
    if not rides:
        empty("Select your must-do rides to see suggested windows.")
        return
    forecast_comparison(data, park_id, rides)
    dates = data.forecast_dates(park_id)
    if dates.empty:
        empty(
            "Forecasts need usable historical observations. Collect more days and rebuild the warehouse to unlock planning windows."
        )
        near_term_plan(data, park, rides)
        return
    c1, c2, c3 = st.columns([1, 1.5, 1])
    date_options = [pd.Timestamp(value).date() for value in dates["forecast_local_date"]]
    visit_date = c1.selectbox(
        "Visit date",
        date_options,
        format_func=lambda value: value.strftime("%a %d %b %Y"),
        key=f"visit_{park_id}",
    )
    hours = c2.slider(
        "Visit hours · local time",
        0,
        24,
        (9, 20),
        help="Suggested windows outside these hours are excluded. Forecasts do not provide official park opening hours.",
    )
    support = c3.number_input(
        "Minimum historical days",
        1,
        56,
        3,
        help="Number of historical local days supporting the matching weekday/time-slot estimate.",
    )
    if hours[0] == hours[1]:
        empty("Choose a visit window of at least one hour.")
        return
    windows = data.best_windows(park_id, rides, visit_date, hours[0], hours[1], int(support))
    if windows.empty:
        empty(
            "No forecast slots meet your evidence threshold and visit hours. Broaden the hours or lower the sample threshold."
        )
        return
    st.subheader("Your lower-wait shortlist")
    table(
        windows,
        {
            "ride_name": st.column_config.TextColumn("Ride", width="large"),
            "suggested_time": "Best observed-pattern time",
            "predicted_wait_minutes": st.column_config.NumberColumn(
                "Estimated wait", format="%.0f min"
            ),
            "lower_wait_minutes": st.column_config.NumberColumn("Lower band", format="%.0f min"),
            "upper_wait_minutes": st.column_config.NumberColumn("Upper band", format="%.0f min"),
            "support_count": "Historical days",
            "confidence_label": "Evidence level",
        },
        min(500, len(windows) * 35 + 40),
    )
    if len(windows) < len(rides):
        st.warning(
            f"{len(rides) - len(windows)} selected ride(s) have no forecast meeting these filters. They are not assumed closed or assigned invented estimates."
        )
    insight(
        "Each ride's suggestion is selected independently. Windows may overlap; this is a shortlist to guide your choices, not a route or a bookable itinerary. Allow for walking, ride duration, breaks, and changes in availability."
    )
    download(
        windows,
        f"switchback-{park_id}-{visit_date}-trip-windows.csv",
        "Download my planning windows",
    )
    st.subheader("How your options change through the day")
    forecast = data.forecast(park_id, rides, visit_date, hours[0], hours[1], int(support))
    figure = px.line(
        forecast,
        x="slot_time",
        y="predicted_wait_minutes",
        color="ride_name",
        color_discrete_sequence=COLORS,
        labels={
            "slot_time": "Park-local time",
            "predicted_wait_minutes": "Estimated posted wait · minutes",
            "ride_name": "",
        },
        hover_data=[
            "lower_wait_minutes",
            "upper_wait_minutes",
            "support_count",
            "confidence_label",
        ],
    )
    chart(figure, 390)
    itinerary_builder(data, park, forecast, rides, visit_date, hours)
    weather_and_calendar(park, visit_date, visit_date)
    with st.expander("Forecast method and limitations", expanded=True):
        st.markdown(
            "The baseline estimates a ride's wait from matching historical weekday and 15-minute local-time slots. Source updates are first averaged within each historical day/slot, so support counts distinct historical days. Lower and upper bands summarize historical variation; they are not guaranteed prediction bounds. Holidays, events, weather, capacity changes, and future closures are not modeled. Check current availability and official operating hours before committing to a plan."
        )
        backtest = data.backtest(park_id, rides)
        if not backtest.empty:
            st.caption("Historical holdout results for your chosen rides")
            table(
                backtest,
                {
                    "park_id": None,
                    "ride_id": None,
                    "ride_name": "Ride",
                    "mae_minutes": "Mean absolute error · min",
                    "bias_minutes": "Bias · min",
                    "coverage_pct": "Band coverage · %",
                },
                230,
            )
