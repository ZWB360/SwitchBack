"""Ride explorer page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.dashboard.components import COLORS, WEEKDAYS, chart, download, empty, header, table
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.selectors import _ride_selector


def ride_explorer(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    park_id = int(park["park_id"])
    header(
        "Get to know a queue.",
        "Follow individual attractions, compare their daily rhythm, and inspect the evidence behind a forecast.",
        "Ride explorer",
    )
    rides = _ride_selector(data, park_id, "explorer")
    if not rides:
        empty("Select one or more rides to explore their history.")
        return
    timeline = data.timeline(park_id, rides, start, end)
    st.subheader("Observed wait history")
    if timeline.empty:
        empty()
    else:
        figure = px.line(
            timeline,
            x="observed_hour",
            y="avg_wait_minutes",
            color="ride_name",
            color_discrete_sequence=COLORS,
            labels={
                "observed_hour": "Observation hour · UTC",
                "avg_wait_minutes": "Average posted wait · minutes",
                "ride_name": "",
            },
            hover_data={"observations": True},
        )
        figure.update_traces(connectgaps=False)
        chart(figure, 400)
        st.caption(
            "Hourly SQL averages of open, fresh, non-outlier source updates. Gaps are missing evidence, not a zero-minute wait."
        )
    left, right = st.columns([1.4, 1])
    with left:
        st.subheader("A typical day")
        weekday = st.selectbox(
            "Weekday", list(WEEKDAYS), format_func=lambda day: WEEKDAYS[day], index=5
        )
        if weekday is None:
            weekday = 6
        curve = data.curve(park_id, rides, weekday)
        if curve.empty:
            empty("No usable observations for this weekday yet.")
        else:
            chart(
                px.line(
                    curve,
                    x="slot_time",
                    y="p50_wait_minutes",
                    color="ride_name",
                    color_discrete_sequence=COLORS,
                    labels={
                        "slot_time": "Park-local time",
                        "p50_wait_minutes": "Median posted wait · minutes",
                        "ride_name": "",
                    },
                    hover_data=["support_count", "p90_wait_minutes"],
                )
            )
            st.caption(
                "All available history · 15-minute local slots · Support counts historical days. Hover for support and upper-tail wait."
            )
    with right:
        st.subheader("How waits are distributed")
        histogram = data.histogram(park_id, rides)
        if histogram.empty:
            empty()
        else:
            chart(
                px.bar(
                    histogram,
                    x="wait_bucket",
                    y="observations",
                    color="ride_name",
                    barmode="group",
                    color_discrete_sequence=COLORS,
                    labels={
                        "wait_bucket": "Posted wait · minutes",
                        "observations": "Source updates",
                        "ride_name": "",
                    },
                )
            )
            st.caption(
                "Distribution uses all available history. Repeated polls of an unchanged source update are deduplicated."
            )
    st.subheader("Daily ride performance")
    daily = data.ride_daily(park_id, rides, start, end)
    table(
        daily,
        {
            "park_id": None,
            "ride_id": None,
            "is_demo": None,
            "ride_name": "Ride",
            "local_date": "Local date",
            "avg_wait_minutes": st.column_config.NumberColumn("Average wait", format="%.1f min"),
            "availability_pct": st.column_config.NumberColumn(
                "Estimated availability", format="%.1f%%"
            ),
            "p50_wait_minutes": "Median wait · min",
            "p90_wait_minutes": "90th percentile · min",
            "max_wait_minutes": "Maximum wait · min",
            "observations": "Source updates",
            "open_minutes": "Estimated open · min",
            "estimated_downtime_minutes": "Estimated unavailable · min",
            "seasonally_closed": "No opening observed that day",
            "operating_minutes": "Inferred operating · min",
            "data_gap_minutes": "Collection gaps · min",
            "ride_open_local": "First open reading · local",
            "ride_close_local": "Last open reading · local",
            "wait_at_open": "Opening wait · min",
            "wait_at_midday": "Midday wait · min",
            "wait_at_close": "Closing wait · min",
        },
        300,
    )
    download(daily, f"switchback-{park_id}-ride-history.csv")
    with st.expander("Forecast validation · historical holdout"):
        backtest = data.backtest(park_id, rides)
        if backtest.empty:
            empty("More historical days are needed to evaluate forecasts.")
        else:
            table(
                backtest,
                {
                    "park_id": None,
                    "ride_id": None,
                    "ride_name": "Ride",
                    "mae_minutes": "Mean absolute error · min",
                    "bias_minutes": "Bias · min",
                    "coverage_pct": "Interval coverage · %",
                },
                230,
            )
        st.caption(
            "Forecast accuracy is measured on withheld history. Lower mean absolute error is better. Sparse history and synthetic demonstration results do not establish real-world predictive performance."
        )
