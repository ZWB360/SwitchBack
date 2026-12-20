"""Overview page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from ridequeues.dashboard.components import (
    TEAL,
    chart,
    download,
    empty,
    header,
    insight,
    number,
    table,
    timestamp,
)
from ridequeues.dashboard.data import DashboardData


def overview(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    park_id = int(park["park_id"])
    header(
        "Less waiting. More park.",
        "A clear view of posted queues, ride availability, and how this park's day is shaping up.",
        "Live board & daily context",
    )
    row = data.overview(park_id).iloc[0]
    metrics = st.columns(4)
    metrics[0].metric(
        "Average open wait",
        number(row["avg_wait"], " min"),
        help="Mean posted wait among open, fresh, non-outlier rides in the comparison basket. It is not a measured guest waiting time.",
    )
    metrics[1].metric(
        "Rides reporting open", f"{number(row['open_rides'])}/{number(row['tracked'])}"
    )
    metrics[2].metric(
        "90th percentile wait",
        number(row["p90_wait"], " min"),
        help="Nine out of ten qualifying posted queues are at or below this wait.",
    )
    metrics[3].metric(
        "Stale ride readings",
        number(row["stale_rides"]),
        help="Source updates or collections older than the freshness threshold at publication time. Check the collection timestamp for additional lag since publication.",
    )
    st.caption(
        f"Board collected {timestamp(row['observed_at'])} · Latest source update {timestamp(row['source_updated_at'])}. Historical date filters apply to charts below, not this latest board."
    )
    if row["unknown_rides"]:
        st.info(
            f"{number(row['unknown_rides'])} ride(s) have an unavailable status or wait in the source. Incomplete entries are excluded from analytical open/closed totals and wait calculations. Known operating status remains visible on the board."
        )
    if not bool(park["is_demo"]):
        observed = pd.Timestamp(row["observed_at"])
        if not pd.isna(observed):
            observed = (
                observed.tz_localize("UTC")
                if observed.tzinfo is None
                else observed.tz_convert("UTC")
            )
            age = (pd.Timestamp.now(tz="UTC") - observed).total_seconds() / 60
            if age > 15:
                st.warning(
                    f"This published board is {number(age)} minutes old. Availability and posted waits may have changed. Check Data health for pipeline freshness."
                )
    st.subheader("Every queue, at a glance")
    c1, c2, c3, c4, c5 = st.columns([2.1, 1.3, 1.5, 1.1, 1.3])
    search = c1.text_input(
        "Find a ride", placeholder="Search attraction names", key=f"search_{park_id}"
    )
    status = c2.selectbox("Status", ["All statuses", "Open", "Closed", "Unknown"])
    sort = c3.selectbox("Sort queues", ["Longest waits", "Shortest waits", "Ride name"])
    fresh = c4.toggle(
        "Fresh only",
        value=False,
        help="Hide readings flagged stale in the latest warehouse publication.",
    )
    basket_only = c5.toggle(
        "Comparison rides",
        value=False,
        help="Exclude food, single-rider queues, and other entries classified outside the comparison basket.",
    )
    board = data.board(park_id, status, fresh, basket_only, search, sort)
    if board.empty:
        empty()
    else:
        table(
            board,
            {
                "ride_id": None,
                "ride_name": st.column_config.TextColumn("Ride", width="large"),
                "land_name": "Land",
                "status": "Status",
                "wait_minutes": st.column_config.NumberColumn("Wait", format="%d min"),
                "wait_change_15m": st.column_config.NumberColumn("15m change", format="%+d min"),
                "predicted_wait_30m": st.column_config.NumberColumn(
                    "In 30m · estimate", format="%.0f min"
                ),
                "prediction_support": st.column_config.NumberColumn("Forecast days"),
                "prediction_lower": None,
                "prediction_upper": None,
                "ride_type": "Entry type",
                "source_updated_at": st.column_config.DatetimeColumn(
                    "Source updated · UTC", format="D MMM, HH:mm", timezone="UTC"
                ),
                "observed_at": None,
                "source_age_minutes": None,
                "is_stale": None,
                "is_outlier": "Outlier",
                "include_in_comparison": None,
            },
            height=min(480, 40 + len(board) * 35),
        )
        st.caption(
            f"{len(board):,} matching entries · Closed and unknown-status rides show no queue value. Unavailable forecasts mean insufficient usable history. All source update times above are UTC."
        )
        download(board, f"switchback-{park_id}-latest-board.csv")
    st.subheader("The recent rhythm")
    daily = data.daily(park_id, start, end)
    if daily.empty:
        empty("Historical charts appear after the first successful ETL build.")
        return
    left, right = st.columns([2.1, 1])
    with left:
        figure = go.Figure()
        figure.add_trace(
            go.Scatter(
                x=daily["local_date"],
                y=daily["p90_wait_minutes"],
                name="90th percentile",
                line=dict(color="#C5D3DE", width=2, dash="dot"),
            )
        )
        figure.add_trace(
            go.Scatter(
                x=daily["local_date"],
                y=daily["avg_wait_minutes"],
                name="Average wait",
                line=dict(color=TEAL, width=3),
                fill="tozeroy",
                fillcolor="rgba(0,127,121,.08)",
            )
        )
        figure.update_yaxes(title="Posted wait · minutes", rangemode="tozero")
        chart(figure)
    with right:
        summary = data.daily_insights(park_id, start, end).iloc[0]
        st.metric(
            "Queue pressure index",
            number(summary["crowd_index"]),
            help="0–100 average empirical percentile of each ride's wait in its own history. Around 50 is typical; higher means a busier position in the historical distribution. This is not attendance.",
        )
        st.metric(
            "Basket coverage",
            number(summary["basket_coverage_pct"], "%"),
            help="Share of eligible comparison rides represented in daily metrics. Lower coverage weakens comparability.",
        )
        if not pd.isna(summary["quietest_date"]):
            quiet_date = pd.Timestamp(summary["quietest_date"]).strftime("%a %d %b")
            insight(
                f"The quietest observed day in this range was {quiet_date}, averaging {number(summary['quietest_wait'])} minutes across qualifying queues."
            )
    with st.expander("How to read this board"):
        st.markdown(
            "**Open** is the provider's reported status. An open ride can still have an old source timestamp. Freshness is evaluated separately; the provider's timestamp may reflect an unchanged value, so a stale flag is not proof of an outage. The comparison basket excludes explicitly curated food and alternate-queue entries; unclassified entries stay included until curated. Posted waits describe the source's estimate, not a measured wait or park attendance. Forecasts use matching historical weekday/time slots and do not account for weather, events, or future breakdowns."
        )
