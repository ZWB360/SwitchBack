"""Park directory page."""

from __future__ import annotations

from datetime import date

import pandas as pd
import streamlit as st

from ridequeues.dashboard.components import TEAL, download, empty, header, table
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.session import _context


def park_directory(data: DashboardData, park: pd.Series, start: date, end: date) -> None:
    del park, start, end
    from ridequeues.registry import (
        audit_history,
        list_parks,
        set_park_enabled,
        update_park_metadata,
        update_ride_metadata,
    )

    settings, store, profile = _context()
    header(
        "Your world of parks.",
        "Explore the catalogue, choose where to collect, and keep curated metadata traceable to its source.",
        "Park directory & management",
    )
    registry = pd.DataFrame(list_parks(settings))
    if registry.empty and settings.is_demo:
        registry = data.parks().copy()
        registry["display_name"] = registry["park_name"]
        registry["source_name"] = registry["park_name"]
        registry["source_lat"] = registry["lat"]
        registry["source_lon"] = registry["lon"]
        registry["source_timezone"] = registry["timezone"]
        registry["enabled"] = True
        registry["geography_flags"] = "Recorded demonstration metadata"
    if registry.empty:
        empty(
            "The park catalogue will appear after a collection cycle. Your analytical parks remain available in the sidebar."
        )
        return
    left, middle, right = st.columns([1.8, 1, 1])
    search = left.text_input("Find a park or operator", placeholder="Park, country, or operator")
    continents = middle.multiselect(
        "Continent", sorted(registry["continent"].dropna().unique().tolist())
    )
    operators = right.multiselect(
        "Operator", sorted(registry["operator"].dropna().unique().tolist())
    )
    filtered = registry.copy()
    if search:
        match = (
            filtered[["display_name", "country", "operator"]]
            .fillna("")
            .astype(str)
            .apply(lambda col: col.str.contains(search, case=False, regex=False))
        )
        filtered = filtered[match.any(axis=1)]
    if continents:
        filtered = filtered[filtered["continent"].isin(continents)]
    if operators:
        filtered = filtered[filtered["operator"].isin(operators)]
    st.caption(
        f"{len(filtered)} parks match your filters. Enabled parks are collected on the next worker cycle; pausing preserves existing history."
    )
    map_frame = filtered[["display_name", "lat", "lon"]].copy()
    map_frame["lat"] = pd.to_numeric(map_frame["lat"], errors="coerce")
    map_frame["lon"] = pd.to_numeric(map_frame["lon"], errors="coerce")
    map_frame = map_frame[map_frame["lat"].between(-90, 90) & map_frame["lon"].between(-180, 180)]
    if not map_frame.empty:
        st.map(map_frame, latitude="lat", longitude="lon", color=TEAL, size=12000, height=310)
    directory_columns = [
        "park_id",
        "display_name",
        "operator",
        "country",
        "continent",
        "enabled",
        "available",
        "geography_flags",
        "timezone",
        "lat",
        "lon",
        "source_name",
    ]
    table(
        filtered[[name for name in directory_columns if name in filtered]],
        {
            "park_id": "Park ID",
            "display_name": "Park",
            "source_name": "Original source name",
            "operator": "Operator",
            "country": "Country",
            "continent": "Continent",
            "enabled": "Collecting",
            "available": "In source catalogue",
            "timezone": "Park timezone",
            "lat": "Latitude",
            "lon": "Longitude",
            "geography_flags": "Geography checks",
            "observed_at": None,
        },
        360,
    )
    download(filtered, "switchback-park-directory.csv")
    if filtered.empty:
        return
    names = dict(zip(filtered["park_id"], filtered["display_name"], strict=True))
    selected_id = st.selectbox(
        "Manage park",
        list(names),
        format_func=lambda value: names[value],
        key=f"manage_park_{settings.is_demo}",
    )
    if selected_id is None:
        return
    selected = registry[registry["park_id"] == selected_id].iloc[0]
    preferences = store.get(profile)
    favorite = int(selected_id) in preferences.favorite_parks
    if st.button("Remove from favorite parks" if favorite else "Save as a favorite park"):
        values = [value for value in preferences.favorite_parks if value != selected_id]
        if not favorite:
            values.append(int(selected_id))
        store.update(profile, {"favorite_parks": values}, "favorite_park.changed")
        st.rerun()
    if settings.is_demo:
        st.info(
            "Sample metadata is preserved for reproducibility. Switch to Live data to manage collection and curate source metadata."
        )
    with st.expander("Collection and park metadata", expanded=True):
        st.caption(
            f"Source name: {selected['source_name']} · Source coordinates: {selected.get('source_lat')}, {selected.get('source_lon')} · Source timezone: {selected.get('source_timezone')}"
        )
        with st.form(f"edit_park_{selected_id}"):
            enabled = st.checkbox(
                "Collect this park", value=bool(selected["enabled"]), disabled=settings.is_demo
            )
            display_name = st.text_input(
                "Display name", value=str(selected["display_name"]), disabled=settings.is_demo
            )
            a, b, c = st.columns(3)
            latitude = a.number_input(
                "Latitude",
                min_value=-90.0,
                max_value=90.0,
                value=float(selected["lat"])
                if pd.notna(selected["lat"]) and -90 <= float(selected["lat"]) <= 90
                else None,
                disabled=settings.is_demo,
            )
            longitude = b.number_input(
                "Longitude",
                min_value=-180.0,
                max_value=180.0,
                value=float(selected["lon"])
                if pd.notna(selected["lon"]) and -180 <= float(selected["lon"]) <= 180
                else None,
                disabled=settings.is_demo,
            )
            local_timezone = c.text_input(
                "IANA timezone", value=str(selected["timezone"]), disabled=settings.is_demo
            )
            reason = st.text_input(
                "Reason for this change",
                placeholder="Explain the evidence or collection preference",
                disabled=settings.is_demo,
            )
            submitted = st.form_submit_button("Save park changes", disabled=settings.is_demo)
        if submitted:
            try:
                if not reason.strip():
                    raise ValueError("Add a reason so the change has a useful audit trail")
                update_park_metadata(
                    settings,
                    int(selected_id),
                    {
                        "display_name": display_name,
                        "lat": latitude,
                        "lon": longitude,
                        "timezone": local_timezone,
                    },
                    actor=profile,
                    reason=reason,
                )
                if enabled != bool(selected["enabled"]):
                    set_park_enabled(
                        settings, int(selected_id), enabled, actor=profile, reason=reason
                    )
                st.success(
                    "Park preferences saved. The next collection and model cycle will apply them."
                )
            except (ValueError, OSError) as error:
                st.error(str(error))
    with st.expander("Curate ride metadata and comparison eligibility"):
        rides = data.rides(int(selected_id))
        if rides.empty:
            empty("Ride curation becomes available after this park returns ride metadata.")
        else:
            ride_names = dict(zip(rides["ride_id"], rides["ride_name"], strict=True))
            ride_id = st.selectbox(
                "Ride to curate",
                list(ride_names),
                format_func=lambda value: ride_names[value],
                key=f"curate_ride_selection_{settings.is_demo}_{selected_id}",
            )
            if ride_id is not None:
                ride = rides[rides["ride_id"] == ride_id].iloc[0]
                with st.form(f"curate_ride_{selected_id}_{ride_id}"):
                    ride_name = st.text_input(
                        "Ride display name", value=str(ride["ride_name"]), disabled=settings.is_demo
                    )
                    land = st.text_input(
                        "Land", value=str(ride["land_name"] or ""), disabled=settings.is_demo
                    )
                    kind = st.text_input(
                        "Ride type",
                        value=str(ride["ride_type"]),
                        help="For example Coaster, Dark ride, Water ride, Food, or Alternative queue.",
                        disabled=settings.is_demo,
                    )
                    eligible = st.checkbox(
                        "Include in park comparisons",
                        value=bool(ride["include_in_comparison"]),
                        disabled=settings.is_demo,
                    )
                    reason = st.text_input("Curation evidence / reason", disabled=settings.is_demo)
                    submitted = st.form_submit_button(
                        "Save ride curation", disabled=settings.is_demo
                    )
                if submitted:
                    try:
                        if not reason.strip():
                            raise ValueError("Add the evidence or reason for this curation")
                        update_ride_metadata(
                            settings,
                            int(selected_id),
                            int(ride_id),
                            {
                                "ride_name": ride_name,
                                "land_name": land,
                                "ride_type": kind,
                                "include_in_comparison": eligible,
                            },
                            actor=profile,
                            reason=reason,
                        )
                        st.success(
                            "Curation saved for the next model build. Original source metadata remains available."
                        )
                    except (ValueError, OSError) as error:
                        st.error(str(error))
    with st.expander("Metadata audit trail"):
        audit = audit_history(settings, limit=100)
        if audit:
            table(pd.DataFrame(audit), height=300)
        else:
            empty("No metadata changes have been recorded for this dataset.")
