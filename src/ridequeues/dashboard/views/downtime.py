"""Downtime page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.dashboard.components import chart, download, empty, header, number, table
from ridequeues.dashboard.data import DashboardData


def downtime(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    park_id = int(park["park_id"])
    header(
        "Availability tells another story.",
        "Understand observed closures during inferred operating windows, without treating overnight shutdowns as breakdowns.",
        "Downtime & reliability",
    )
    totals = data.downtime_totals(park_id, start, end).iloc[0]
    cols = st.columns(3)
    cols[0].metric("Estimated unavailable time", number(totals["downtime_hours"], " ride-hours", 1))
    cols[1].metric("Estimated availability", number(totals["availability_pct"], "%", 1))
    cols[2].metric("Rides with observed downtime", number(totals["impacted_rides"]))
    st.caption(
        "Ride-hours add unavailable minutes across attractions. Ten rides closed for one hour contribute ten ride-hours."
    )
    frame = data.downtime(park_id, start, end)
    if frame.empty:
        empty()
        return
    st.subheader("Where unavailable time accumulated")
    top = frame.head(18).iloc[::-1]
    chart(
        px.bar(
            top,
            x="downtime_minutes",
            y="ride_name",
            orientation="h",
            color_discrete_sequence=["#D49C45"],
            labels={"downtime_minutes": "Estimated unavailable minutes", "ride_name": ""},
            hover_data=["availability_pct", "observations"],
        ),
        max(350, min(640, len(top) * 29 + 80)),
    )
    table(
        frame,
        {
            "ride_id": None,
            "ride_name": "Ride",
            "downtime_minutes": "Estimated unavailable · min",
            "open_minutes": "Observed open · min",
            "availability_pct": st.column_config.NumberColumn("Availability", format="%.1f%%"),
            "seasonally_closed": "No opening observed on any selected day",
        },
        350,
    )
    download(frame, f"switchback-{park_id}-availability.csv")
    with st.expander("Recent observed closure episodes"):
        episodes = data.episodes(park_id, start, end)
        if episodes.empty:
            empty("No qualifying closure episodes in this date range.")
        else:
            table(
                episodes,
                {
                    "ride_name": "Ride",
                    "started_at": st.column_config.DatetimeColumn("Started · UTC", timezone="UTC"),
                    "ended_at": st.column_config.DatetimeColumn("Ended · UTC", timezone="UTC"),
                    "estimated_downtime_minutes": "Estimated minutes",
                },
                300,
            )
    with st.expander("What downtime can and cannot tell us", expanded=True):
        st.markdown(
            "These are **estimates from status observations**, not maintenance records. The ETL infers park operating windows from observed ride openings, clips long collection gaps, and excludes entries with no observed opening from regular downtime estimates. A closure may reflect weather, scheduled breaks, private events, or maintenance. The feed does not supply a reason. Seasonal-closure labels are heuristic and can also indicate insufficient history."
        )
