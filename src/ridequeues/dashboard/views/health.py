"""Data health page."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

from ridequeues.dashboard.components import download, empty, header, number, table, timestamp
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.panels.operations import operational_status


def health(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    del start, end
    header(
        "Trust starts with visibility.",
        "Inspect collection freshness, source quality, coverage, and forecasting evidence across your monitored parks.",
        "Data health",
    )
    operational_status()
    frame = data.health()
    selected = frame[frame["park_id"] == park["park_id"]]
    if selected.empty:
        empty()
        return
    row = selected.iloc[0]
    cols = st.columns(4)
    cols[0].metric("History available", number(row["history_days"], " days"))
    cols[1].metric("Rides in latest snapshot", number(row["rides_seen"]))
    cols[2].metric("Failed polls", number(row["failed_polls"]))
    cols[3].metric("Collection gaps", number(row["gap_count"]))
    st.caption(
        f"Selected park: {park['park_name']} · Latest collected {timestamp(row['last_collected_at'])} · Latest source timestamp {timestamp(row['last_source_at'])}"
    )
    if bool(park["is_demo"]):
        st.info(
            "This is generated demonstration history. Collection ages reflect the demo's recorded timeline; quality issues are intentionally seeded to exercise the pipeline. They do not describe the current park."
        )
    else:
        age = row["age_now_minutes"]
        if pd.notna(age) and age > 15:
            st.warning(
                f"The selected park was last collected {number(age)} minutes ago. Check the collector and transform worker."
            )
        else:
            st.success("The selected park has a collection within the last 15 minutes.")
    st.subheader("Pipeline coverage by park")
    table(
        frame,
        {
            "park_id": None,
            "park_name": "Park",
            "is_demo": "Synthetic",
            "last_collected_at": st.column_config.DatetimeColumn(
                "Last collection · UTC", timezone="UTC"
            ),
            "last_source_at": st.column_config.DatetimeColumn(
                "Last source update · UTC", timezone="UTC"
            ),
            "collection_age_minutes": None,
            "minutes_behind_newest": None,
            "snapshot_age_minutes": None,
            "age_now_minutes": "Age now · min",
            "rides_seen": "Rides",
            "stale_rides": "Stale rides",
            "outlier_rows": "Outliers",
            "duplicate_rows": "Duplicate rows",
            "source_conflict_rows": "Source conflicts",
            "failed_polls": "Failed polls",
            "gap_count": "Collection gaps",
            "max_gap_minutes": "Longest gap · min",
            "history_days": "History days",
        },
        385,
    )
    download(frame, "switchback-data-health.csv")
    st.subheader("Forecast evidence for this park")
    backtest = data.backtest(int(park["park_id"]))
    if backtest.empty:
        empty(
            "Forecast evaluation becomes available when enough historical days exist for a holdout split."
        )
    else:
        table(
            backtest,
            {
                "park_id": None,
                "ride_id": None,
                "ride_name": "Ride",
                "test_days": "Holdout days",
                "test_points": "Evaluated points",
                "mae_minutes": "Mean absolute error · min",
                "bias_minutes": "Bias · min",
                "coverage_pct": "Band coverage · %",
                "baseline_name": "Method",
            },
            350,
        )
    with st.expander("Data lineage and publication"):
        st.markdown(
            "**Source JSON → immutable raw captures → Python/PySpark normalization → DuckDB silver tables → dbt analytical marts → read-only dashboard.** Each dashboard query reads one immutable published database version. A successful ETL build publishes a new version; a failed build preserves the previous working publication."
        )
        st.code(Path(data.database).name, language=None)
        st.caption(
            "Dashboard queries are cached for up to 60 seconds and invalidate when the publication changes. Refresh data in the sidebar to pick up a new publication. Raw source timestamps and collection timestamps stay separate throughout the pipeline."
        )
