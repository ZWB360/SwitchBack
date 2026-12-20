"""The SwitchBack park intelligence dashboard."""

from __future__ import annotations

import hashlib
import hmac
import logging
import os
import time
from collections.abc import Mapping
from pathlib import Path

import duckdb
import streamlit as st
from dotenv import dotenv_values

from ridequeues.config import Settings
from ridequeues.dashboard.components import (
    footer,
    header,
    park_strip,
    style,
)
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.panels.operations import operational_status
from ridequeues.dashboard.selectors import _dates
from ridequeues.dashboard.views.compare_parks import compare_parks
from ridequeues.dashboard.views.downtime import downtime
from ridequeues.dashboard.views.health import health
from ridequeues.dashboard.views.overview import overview
from ridequeues.dashboard.views.park_directory import park_directory
from ridequeues.dashboard.views.park_patterns import park_patterns
from ridequeues.dashboard.views.ride_explorer import ride_explorer
from ridequeues.dashboard.views.trip_planner import trip_planner
from ridequeues.dashboard.views.watchlist import evaluate_saved_watches, watchlist
from ridequeues.dashboard.views.workbench import workbench
from ridequeues.preferences import PreferenceStore
from ridequeues.warehouse import published_database

LOG = logging.getLogger(__name__)


@st.fragment(run_every=30)
def automatic_refresh(seconds: int) -> None:
    """Re-read publications; this timer never collects external data."""
    if seconds <= 0:
        return
    now = time.monotonic()
    previous = float(st.session_state.setdefault("last_automatic_refresh", now))
    if now - previous >= seconds:
        st.session_state["last_automatic_refresh"] = now
        st.rerun(scope="app")


def dashboard_environment(path: Path = Path(".env")) -> dict[str, str]:
    """Read UI settings without changing worker or caller process configuration."""
    file_values = {key: value for key, value in dotenv_values(path).items() if value is not None}
    return {**file_values, **os.environ}


def authenticated(environment: Mapping[str, str] | None = None) -> bool:
    """Optional deployment password gate, before reading or rendering park data."""
    configured = os.environ if environment is None else environment
    expected = configured.get("RQ_DASHBOARD_PASSWORD", "")
    if not expected:
        return True
    fingerprint = hashlib.sha256(expected.encode("utf-8")).hexdigest()
    if st.session_state.get("access_fingerprint") == fingerprint:
        st.session_state.pop("access_password", None)
        return True
    header(
        "A private view of the park.",
        "Enter the shared workspace password to open this SwitchBack dashboard.",
        "SwitchBack · Workspace access",
    )
    with st.form("workspace_access"):
        provided = st.text_input("Workspace password", type="password", key="access_password")
        submitted = st.form_submit_button("Open dashboard")
    if submitted:
        if hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
            st.session_state["access_fingerprint"] = fingerprint
            st.rerun()
        st.error("That password was not recognized.")
    footer()
    return False


def dataset_directory(is_demo: bool, environment: Mapping[str, str] | None = None) -> Path:
    """Keep demonstration data and live data physically isolated."""
    values = os.environ if environment is None else environment
    configured = values.get("RQ_DATA_DIR")
    configured_demo = values.get("RQ_IS_DEMO", "false").lower() in {"true", "1", "yes"}
    if configured and is_demo == configured_demo:
        return Path(configured)
    root = values.get("RQ_DATA_ROOT")
    if root:
        return Path(root) / ("demo" if is_demo else "live")
    if configured and Path(configured).name in {"demo", "live"}:
        return Path(configured).parent / ("demo" if is_demo else "live")
    return Path("data") / ("demo" if is_demo else "live")


VIEWS = {
    "Overview": overview,
    "Ride explorer": ride_explorer,
    "Park patterns": park_patterns,
    "Downtime": downtime,
    "Compare parks": compare_parks,
    "Trip planner": trip_planner,
    "Data workbench": workbench,
    "Data health": health,
    "Park directory": park_directory,
    "Watchlist & alerts": watchlist,
}

# Navigation order is the registry order; each page is registered exactly once.
PAGES = list(VIEWS)


def main() -> None:
    environment = dashboard_environment()
    st.set_page_config(
        page_title="SwitchBack · Park intelligence",
        page_icon="🎢",
        layout="wide",
        initial_sidebar_state="auto",
    )
    style()
    if not authenticated(environment):
        return
    with st.sidebar:
        st.markdown(
            '<div class="brand">'
            '<span class="brand-mark">'
            '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128" width="32" height="32">'
            '<rect width="128" height="128" rx="30" fill="#173328"/>'
            '<rect x="6" y="6" width="116" height="116" rx="24" fill="none" stroke="#E5C072" stroke-opacity="0.65" stroke-width="5"/>'
            '<path d="M 32 92 L 88 92 C 100 92, 100 64, 80 64 L 48 64 C 28 64, 28 36, 40 36 L 96 36" '
            'fill="none" stroke="#FBF6EB" stroke-width="11" stroke-linecap="round" stroke-linejoin="round"/>'
            '<circle cx="96" cy="36" r="10" fill="#E5C072"/>'
            "</svg></span>SwitchBack</div>"
            '<div class="brand-note">THEME PARK QUEUE INTELLIGENCE</div>',
            unsafe_allow_html=True,
        )
        st.markdown("[Powered by Queue-Times.com](https://queue-times.com/)")
        env_demo = environment.get(
            "RQ_IS_DEMO", "true" if not environment.get("RQ_DATA_DIR") else "false"
        ).lower() in {"true", "1", "yes"}
        dataset = st.radio(
            "Dataset",
            ["Sample demo", "Live data"],
            index=0 if env_demo else 1,
            horizontal=True,
            key="dataset",
        )
    is_demo = dataset == "Sample demo"
    directory = dataset_directory(is_demo, environment)
    if is_demo:
        st.info(
            "SAMPLE DEMO · Real park and ride names, generated queue history. Every chart, metric, and forecast on this dataset is synthetic and is not current park information."
        )
    try:
        settings = Settings(data_dir=directory, is_demo=is_demo)
        st.session_state["active_data_directory"] = str(directory)
        st.session_state["active_is_demo"] = is_demo
        store = PreferenceStore(directory)
        with st.sidebar, st.expander("Workspace profile & preferences"):
            profile = (
                st.selectbox("Workspace profile", store.profiles(), key=f"profile_{dataset}")
                or "default"
            )
            st.session_state["active_profile"] = profile
            new_profile = st.text_input(
                "Profile name", placeholder="e.g. weekend-trips", key=f"new_profile_{dataset}"
            )
            if st.button("Create profile"):
                try:
                    store.update(new_profile, {}, "profile.created")
                    st.rerun()
                except (ValueError, OSError) as error:
                    st.error(str(error))
            st.caption(
                "Profiles separate preferences within this shared workspace. They are not private user accounts."
            )
        preferences = store.get(profile)
        database = published_database(settings)
        if database is None or not Path(database).exists():
            raise FileNotFoundError(f"No published warehouse under {directory}")
        data = DashboardData(Path(database))
        parks = data.parks()
        if parks.empty:
            raise FileNotFoundError(
                "The published warehouse contains no monitored park observations."
            )
        demo_flags = set(bool(value) for value in parks["is_demo"])
        if demo_flags != {is_demo}:
            st.error(
                "Dataset identity mismatch. This publication's synthetic/live label does not match the selected dataset. Correct the deployment data directory before serving it."
            )
            return
        with st.sidebar:
            names = dict(zip(parks["park_id"], parks["park_name"], strict=True))
            favorite_only = (
                st.toggle("Favorite parks only", value=False, key=f"favorites_only_{dataset}")
                if preferences.favorite_parks
                else False
            )
            if favorite_only:
                names = {
                    key: value for key, value in names.items() if key in preferences.favorite_parks
                }
            if not names:
                st.info(
                    "Favorite parks will appear after they have a published observation. Turn off the favorites filter to explore other parks."
                )
                return
            park_id = st.selectbox(
                "Your park",
                list(names),
                format_func=lambda value: names[value],
                key=f"park_{dataset}",
            )
            if park_id is None:
                return
            st.divider()
            page = st.radio("Explore", PAGES, key="navigation", label_visibility="collapsed")
            start, end = _dates(data, int(park_id), dataset)
            st.caption(
                "History filters affect date-based analyses. Latest queues and precomputed forecast patterns use their own recorded timelines."
            )
            if st.button("Refresh data", width="stretch"):
                st.cache_data.clear()
                st.rerun()
            refresh_options = {
                0: "Manual refresh",
                30: "Every 30 seconds",
                60: "Every minute",
                300: "Every 5 minutes",
            }
            refresh_seconds = st.selectbox(
                "Dashboard refresh",
                list(refresh_options),
                index=list(refresh_options).index(preferences.refresh_seconds),
                format_func=lambda value: refresh_options[value],
                key=f"refresh_{dataset}_{profile}",
            )
            if refresh_seconds is not None and refresh_seconds != preferences.refresh_seconds:
                preferences = store.update(
                    profile, {"refresh_seconds": refresh_seconds}, "refresh.changed"
                )
            st.caption(
                "Refresh checks the latest published data; collection continues independently."
            )
            if environment.get("RQ_DASHBOARD_PASSWORD") and st.button("Sign out", width="stretch"):
                st.session_state.pop("access_fingerprint", None)
                st.rerun()
            st.markdown("[Powered by Queue-Times.com](https://queue-times.com/)")
            st.caption("Posted queue estimates. Independent analytical project.")
        park = parks[parks["park_id"] == park_id].iloc[0]
        preferences = evaluate_saved_watches(data, store, profile)
        unread = [item for item in preferences.notifications if not item.get("acknowledged")]
        if unread:
            st.sidebar.info(f"{len(unread)} unread local notifications · open Watchlist & alerts")
        park_strip(str(park["park_name"]), str(park["country"]), str(park["timezone"]), is_demo)
        if page != "Data health":
            operational_status(compact=True)
        VIEWS[page](data, park, start, end)
        automatic_refresh(preferences.refresh_seconds)
    except FileNotFoundError:
        header(
            "Your next park day starts here.",
            "The dashboard is ready. Publish a dataset to bring its queue intelligence to life.",
            "Welcome to SwitchBack",
        )
        st.markdown(
            '<div class="empty-panel"><h2>No published data yet</h2><p>Load the sample to explore the full experience, or run a collection and warehouse build for real observations.</p></div>',
            unsafe_allow_html=True,
        )
        if is_demo:
            st.code("ridequeues demo --days 28", language="bash")
            st.caption(
                "Run this command from the project directory, then refresh this page. The sample keeps generated waits separate from live observations."
            )
        else:
            st.code("ridequeues collect\nridequeues build", language="bash")
            st.caption(
                "Run the collector and build worker using the same RQ_DATA_DIR as this dashboard. The app reads published results."
            )
        st.sidebar.caption(f"Selected data directory: {directory}")
    except (duckdb.Error, OSError, ValueError, KeyError) as error:
        LOG.exception("Unable to read dashboard publication")
        st.error(
            "This data publication could not be loaded. Rebuild the warehouse and refresh the dashboard. Your existing raw captures remain available for replay."
        )
        with st.expander("Diagnostic detail"):
            st.code(f"{type(error).__name__}: {error}", language=None)
    finally:
        footer()
