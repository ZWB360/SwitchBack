"""The active dataset, preferences store, and profile for this Streamlit session."""

from __future__ import annotations

from pathlib import Path

import streamlit as st

from ridequeues.config import Settings
from ridequeues.preferences import PreferenceStore


def _context() -> tuple[Settings, PreferenceStore, str]:
    settings = Settings(
        data_dir=Path(st.session_state["active_data_directory"]),
        is_demo=bool(st.session_state["active_is_demo"]),
    )
    return (
        settings,
        PreferenceStore(settings.data_dir),
        str(st.session_state.get("active_profile", "default")),
    )
