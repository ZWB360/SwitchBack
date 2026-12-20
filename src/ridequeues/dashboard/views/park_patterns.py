"""Park patterns page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ridequeues.dashboard.components import (
    GOLD,
    TEAL,
    WEEKDAYS,
    chart,
    download,
    empty,
    header,
    insight,
    number,
)
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.panels.context import external_history, weather_and_calendar


def park_patterns(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    park_id = int(park["park_id"])
    header(
        "Find the quieter windows.",
        "Explore weekday and hour patterns in the park's local time, with sample counts kept visible.",
        "Park patterns",
    )
    heatmap = data.heatmap(park_id, start, end)
    if heatmap.empty:
        empty()
        weather_and_calendar(park, start, end)
        external_history(park_id)
        return
    heatmap["weekday"] = heatmap["day_of_week"].map(WEEKDAYS)
    figure = go.Figure(
        go.Scatter(
            x=heatmap["hour_of_day"],
            y=heatmap["weekday"],
            mode="markers",
            marker=dict(
                symbol="square",
                size=37,
                color=heatmap["avg_wait_minutes"],
                colorscale=[
                    [0, "#D9EFF2"],
                    [0.35, "#0B6B7C"],
                    [0.7, "#E6A83A"],
                    [1, "#962362"],
                ],
                colorbar=dict(title="Wait · min"),
                showscale=True,
            ),
            customdata=heatmap[["avg_wait_minutes", "observations"]],
            hovertemplate="%{y} %{x}:00<br>Average wait: %{customdata[0]:.1f} min<br>%{customdata[1]:,} source updates<extra></extra>",
        )
    )
    figure.update_xaxes(title="Hour of day · park local", dtick=1)
    figure.update_yaxes(
        categoryorder="array", categoryarray=list(reversed(list(WEEKDAYS.values())))
    )
    chart(figure, 420)
    st.caption(
        f"{start:%d %b}–{end:%d %b %Y} · Open comparison rides only, excluding stale and outlier observations. Blank cells have no usable data."
    )
    best = data.pattern_insights(park_id, start, end)
    if not best.empty:
        cells = st.columns(len(best))
        for col, (_, row) in zip(cells, best.iterrows(), strict=True):
            col.metric(
                f"{WEEKDAYS[int(row['day_of_week'])]} · {int(row['hour_of_day']):02}:00",
                number(row["avg_wait"], " min", 1),
            )
        insight(
            "These are the three lowest observed weekday/hour averages with at least ten source updates. A quieter historical window is a planning clue, not a guarantee that every attraction is open."
        )
    st.subheader("Queue pressure over time")
    daily = data.daily(park_id, start, end)
    figure = px.bar(
        daily,
        x="local_date",
        y="crowd_index",
        color_discrete_sequence=[TEAL],
        labels={"local_date": "Park-local date", "crowd_index": "Queue pressure · 0–100"},
        hover_data=["observations", "basket_coverage"],
    )
    figure.add_hline(
        y=50, line_dash="dot", line_color=GOLD, annotation_text="Typical historical percentile"
    )
    chart(figure, 320)
    with st.expander("A single park day · every ride in 15-minute slots", expanded=True):
        selected_day = st.date_input(
            "Park day",
            value=end,
            min_value=start,
            max_value=end,
            key=f"day_profile_{park_id}_{start}_{end}",
        )
        if isinstance(selected_day, date):
            day_profile = data.day_profile(park_id, selected_day)
            if day_profile.empty:
                empty("No usable ride/time-slot observations for this park day.")
            else:
                # Pivot only reshapes the already aggregated SQL mart; it performs no aggregation.
                matrix = day_profile.pivot(
                    index="ride_name", columns="slot_time", values="p50_wait_minutes"
                )
                figure = go.Figure(
                    go.Heatmap(
                        z=matrix.to_numpy(),
                        x=matrix.columns,
                        y=matrix.index,
                        colorscale=[
                            [0, "#D9EFF2"],
                            [0.4, "#0B6B7C"],
                            [0.75, "#E6A83A"],
                            [1, "#962362"],
                        ],
                        colorbar=dict(title="Median · min"),
                        hoverongaps=False,
                        hovertemplate="%{y}<br>%{x} local · %{z:.1f} min<extra></extra>",
                    )
                )
                figure.update_xaxes(title="Park-local time", tickangle=-45, nticks=15)
                figure.update_yaxes(autorange="reversed")
                chart(figure, max(360, min(900, len(matrix) * 22 + 120)))
                st.caption(
                    "Each colored cell is the SQL median of usable posted waits for one ride and one 15-minute local slot. Blank cells have no usable open reading; they do not establish that the ride was closed."
                )
                download(day_profile, f"switchback-{park_id}-{selected_day}-day-profile.csv")
    download(heatmap, f"switchback-{park_id}-weekday-patterns.csv")
    with st.expander("Pattern methodology"):
        st.markdown(
            "The weekday heatmap groups distinct source updates by local weekday and hour within the comparison basket. The single-day heatmap uses precomputed ride/time-slot SQL marts. The 0–100 queue pressure index ranks each valid posted wait within that ride's own historical distribution, counts ties at their midpoint, averages within each ride/day, and then gives each available basket ride equal weight. A value near 50 is a typical historical percentile. The fixed basket contains eligible rides seen on every observed local date; coverage reports how much of it contributes that day. It is not estimated attendance."
        )
    weather_and_calendar(park, start, end)
    external_history(park_id)
