"""Data workbench page and its weekly report panel."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, cast

import pandas as pd
import streamlit as st

from ridequeues.dashboard.components import download, empty, header, number, table
from ridequeues.dashboard.data import DashboardData
from ridequeues.reporting import weekly_report_bundle


def weekly_reports(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    del start
    with st.expander("Export a weekly analytical report", expanded=True):
        week_end = st.date_input("Report week ending", value=end, max_value=date.today())
        if not isinstance(week_end, date):
            return
        week_start = week_end - timedelta(days=6)
        st.caption(
            f"{week_start} through {week_end}, in the park's local calendar. The ZIP includes an offline HTML report, source CSV tables, and a provenance manifest."
        )
        if st.button("Prepare weekly report"):
            park_id = int(park["park_id"])
            daily = data.daily(park_id, week_start, week_end)
            if daily.empty:
                empty(
                    "There are no daily observations in this week. Choose a week with collected history."
                )
            else:
                summary = cast(
                    dict[str, Any],
                    data.daily_insights(park_id, week_start, week_end).iloc[0].to_dict(),
                )
                health = data.health()
                bundle = weekly_report_bundle(
                    cast(dict[str, Any], park.to_dict()),
                    week_start,
                    week_end,
                    summary,
                    daily,
                    data.downtime(park_id, week_start, week_end),
                    health[health["park_id"] == park_id],
                )
                st.download_button(
                    "Download weekly report ZIP",
                    bundle,
                    f"switchback-{park_id}-{week_end}-weekly.zip",
                    "application/zip",
                )


def workbench(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    park_id = int(park["park_id"])
    header(
        "Inspect the evidence.",
        "Filter deduplicated observations, inspect quality flags, and export a reproducible analysis slice.",
        "Data workbench",
    )
    weekly_reports(data, park, start, end)
    summary = data.record_summary(park_id, start, end).iloc[0]
    cols = st.columns(4)
    cols[0].metric("Distinct source updates", number(summary["observations"]))
    cols[1].metric("Repeated polls collapsed", number(summary["collapsed_polls"]))
    cols[2].metric("Stale observations", number(summary["stale_rows"]))
    cols[3].metric("Outlier observations", number(summary["outlier_rows"]))
    st.caption(
        "Quality totals cover the selected park and date range before the row-level filters below."
    )
    rides = data.rides(park_id)
    names = dict(zip(rides["ride_id"], rides["ride_name"], strict=True))
    selected = st.multiselect(
        "Limit to rides · leave empty for all",
        list(names),
        format_func=lambda value: names[value],
        key=f"workbench_{park_id}",
    )
    c1, c2, c3 = st.columns([1, 1, 1.3])
    stale = c1.checkbox("Include stale observations", value=False)
    outliers = c2.checkbox("Include outliers", value=False)
    limit = c3.selectbox("Maximum export rows", [1000, 5000, 10000, 50000], index=1)
    records = data.records(park_id, selected, start, end, stale, outliers, limit)
    st.subheader("Observation preview")
    if records.empty:
        empty()
    else:
        table(
            records,
            {
                "observation_key": st.column_config.TextColumn("Observation key", width="small"),
                "ride_name": "Ride",
                "wait_minutes": "Posted wait · min",
                "observed_at": st.column_config.DatetimeColumn(
                    "First collected · UTC", timezone="UTC"
                ),
                "source_updated_at": st.column_config.DatetimeColumn(
                    "Source updated · UTC", timezone="UTC"
                ),
                "poll_count": "Repeated receipts",
            },
            490,
        )
        st.caption(
            f"{len(records):,} rows shown, newest first. {'Row limit reached; narrow your filters for a complete slice.' if len(records) == limit else 'All matching rows are included.'} Collection/source timestamps are UTC. Local date and time describe the park clock; observed_at_local includes its explicit UTC offset, including DST."
        )
        download(
            records,
            f"switchback-{park_id}-{start}-{end}-observations.csv",
            "Export filtered observations",
        )
    with st.expander("Reproduce this slice in SQL"):
        st.code(
            """SELECT * FROM fact_wait_observation
WHERE park_id = $park_id
  AND local_date BETWEEN $start_date AND $end_date
  AND ($include_stale OR NOT is_stale)
  AND ($include_outliers OR NOT is_outlier)
ORDER BY observed_at DESC, ride_id
LIMIT $row_limit;""",
            language="sql",
        )
        st.json(
            {
                "park_id": park_id,
                "start_date": str(start),
                "end_date": str(end),
                "ride_ids": selected or "all",
                "include_stale": stale,
                "include_outliers": outliers,
                "row_limit": limit,
            }
        )
        st.caption(
            "The application uses bound parameters. Ride selections add a parameterized ride-ID filter. Use the Python/PySpark pipeline and versioned classification configuration to curate upstream data, then rebuild the published warehouse."
        )
    with st.expander("Observation semantics"):
        st.markdown(
            "A fact row represents a distinct park/ride/source-update observation. Unchanged source updates across collector polls are collapsed and counted in `poll_count`. Conflicting payloads sharing a source timestamp remain flagged. Stale and outlier data remain auditable in the warehouse, while default analytical metrics exclude them. Synthetic and live histories are stored separately and every export carries `is_demo`."
        )
