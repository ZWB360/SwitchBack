"""Compare parks page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.dashboard.components import (
    COLORS,
    GOLD,
    chart,
    download,
    empty,
    header,
    insight,
    table,
)
from ridequeues.dashboard.data import DashboardData


def compare_parks(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    header(
        "Different parks. A fairer lens.",
        "Compare normalized queue pressure, alongside raw waits and the coverage that makes a comparison credible.",
        "Cross-park comparison",
    )
    parks = data.parks()
    names = dict(zip(parks["park_id"], parks["park_name"], strict=True))
    default = [int(park["park_id"])] + [int(p) for p in parks["park_id"] if p != park["park_id"]][
        :2
    ]
    selected = st.multiselect(
        "Parks to compare", list(names), default=default, format_func=lambda value: names[value]
    )
    if not selected:
        empty("Select at least one park for a comparison.")
        return
    frame = data.compare(selected, start, end)
    if frame.empty:
        empty()
        return
    figure = px.line(
        frame,
        x="local_date",
        y="crowd_index",
        color="park_name",
        markers=True,
        color_discrete_sequence=COLORS,
        labels={
            "local_date": "Park-local date",
            "crowd_index": "Queue pressure · 0–100",
            "park_name": "",
        },
        hover_data=["avg_wait_minutes", "basket_coverage", "observations"],
    )
    figure.add_hline(y=50, line_dash="dot", line_color=GOLD)
    chart(figure, 430)
    insight(
        "The 0–100 index ranks each ride's posted waits in its own historical distribution, then gives each available basket ride equal weight. Around 50 is typical. It reduces ride-mix differences but does not measure attendance. Dates are local to each park, so this is not a simultaneous UTC comparison."
    )
    summary = data.compare_summary(selected, start, end)
    table(
        summary,
        {
            "park_name": "Park",
            "country": "Country",
            "history_days": "Days of evidence",
            "avg_wait_minutes": st.column_config.NumberColumn(
                "Average posted wait", format="%.1f min"
            ),
            "crowd_index": "Mean queue pressure",
            "basket_coverage_pct": st.column_config.NumberColumn(
                "Basket coverage", format="%.1f%%"
            ),
            "observations": "Source updates",
        },
        320,
    )
    download(summary, "switchback-park-comparison.csv")
