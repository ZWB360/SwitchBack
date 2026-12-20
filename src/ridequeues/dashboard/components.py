"""Visual primitives shared by every dashboard page."""

from __future__ import annotations

import math
from html import escape
from typing import TYPE_CHECKING

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

if TYPE_CHECKING:
    from streamlit.elements.lib.column_types import ColumnConfig

NAVY = "#17362A"
TEAL = "#0B6B7C"
GOLD = "#A85E00"
COLORS = [TEAL, GOLD, "#962362", "#16549B", "#673282", "#3B7A68", "#8C5E14", "#B84A39"]
WEEKDAYS = {
    1: "Monday",
    2: "Tuesday",
    3: "Wednesday",
    4: "Thursday",
    5: "Friday",
    6: "Saturday",
    7: "Sunday",
}

CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:opsz,wght@12..96,400;12..96,500;12..96,600;12..96,700;12..96,800&display=swap');
html, body, [class*="css"], [data-testid="stApp"] {
  font-family: 'Bricolage Grotesque', system-ui, -apple-system, sans-serif;
  font-variant-numeric: tabular-nums;
  background-color: #F9F3E6;
  color: #15261F;
}
[data-testid="stHeader"] {background: rgba(249, 243, 230, 0.88); backdrop-filter: blur(8px);}
.block-container {max-width: 1480px; padding-top: 2rem; padding-bottom: 2rem;}
h1,h2,h3 {font-family: 'Bricolage Grotesque', sans-serif; letter-spacing: -.025em; color: #17362A;}
h1 {font-size: 2.35rem !important; font-weight: 800 !important;}
h2 {font-size: 1.45rem !important; padding-top: .6rem !important;}
h3 {font-size: 1.13rem !important;}
[data-testid="stSidebar"] {background: linear-gradient(180deg, #1A3A2E 0%, #132A21 100%); border-right: 2px solid #C69A4B;}
[data-testid="stSidebar"] h1,[data-testid="stSidebar"] h2,[data-testid="stSidebar"] h3,
[data-testid="stSidebar"] p,[data-testid="stSidebar"] label,[data-testid="stSidebar"] .stCaption {color: #F6F0E2;}
[data-testid="stSidebar"] [data-testid="stRadio"] p {color: #EAE2CE;}
[data-testid="stSidebar"] a {color: #E8C06A;}
[data-testid="stSidebar"] button p {color: #15261F;}
[data-testid="stSidebar"] [data-testid="stExpander"] {background: #FFFDF8; border-color: rgba(232,192,106,0.35);}
[data-testid="stSidebar"] [data-testid="stExpander"] p,
[data-testid="stSidebar"] [data-testid="stExpander"] label,
[data-testid="stSidebar"] [data-testid="stExpander"] summary {color: #15261F;}
[data-testid="stSidebar"] hr {border-color: rgba(232, 192, 106, 0.25);}
[data-testid="stMetric"] {background:#FFFDF8;border:1px solid rgba(21,38,31,0.12);border-radius:14px;padding:18px 20px;box-shadow:0 2px 8px rgba(21,38,31,0.04);}
[data-testid="stMetricLabel"] {font-size:.78rem;text-transform:uppercase;letter-spacing:.06em;color:#5C5447;font-weight:700;}
[data-testid="stMetricValue"] {font-family:'Bricolage Grotesque',sans-serif;font-weight:800;color:#17362A;font-size:2rem;}
[data-testid="stPlotlyChart"], [data-testid="stDataFrame"] {border-radius:14px;overflow:hidden;border:1px solid rgba(21,38,31,0.10);}
[data-testid="stExpander"] {border:1px solid rgba(21,38,31,0.12);border-radius:12px;background:#FFFDF8;}
[data-testid="stAlert"] {border-radius:12px;}
.brand {display:flex;align-items:center;gap:11px;color:#FBF6EB;font-family:'Bricolage Grotesque',sans-serif;font-weight:800;font-size:25px;letter-spacing:-0.6px;margin-bottom:2px;}
.brand-mark {width:32px;height:32px;display:inline-flex;align-items:center;justify-content:center;flex-shrink:0;}
.brand-note {font-size:9.5px;letter-spacing:1.8px;font-weight:700;color:#E5C072;opacity:0.86;margin:0 0 24px 43px;}
.eyebrow {font-size:11px;letter-spacing:1.6px;text-transform:uppercase;font-weight:800;color:#8C5E14;margin:4px 0 6px;}
.page-subtitle {font-size:15px;line-height:1.6;color:#5C5447;margin-bottom:20px;max-width:900px;}
.park-strip {display:flex;gap:16px;flex-wrap:wrap;align-items:center;border-bottom:1px solid rgba(21,38,31,0.13);padding:0 0 14px;margin:6px 0 22px;color:#5C5447;font-size:13px;}
.park-strip strong {color:#17362A;font-size:16px;}
.pill {font-size:10px;font-weight:800;letter-spacing:.8px;border:1px solid rgba(11,107,124,0.35);padding:4px 10px;border-radius:999px;color:#0B6B7C;background:rgba(11,107,124,0.10);}
.insight {background:#EFE7D6;border-left:3.5px solid #0B6B7C;border-radius:0 12px 12px 0;padding:15px 19px;color:#15261F;line-height:1.6;margin:10px 0 20px;}
.empty-panel {background:#FFFDF8;border:1px dashed rgba(21,38,31,0.25);padding:40px;border-radius:16px;margin:20px 0;}
.empty-panel h2 {margin-top:0;}
.footer {border-top:1px solid rgba(21,38,31,0.13);margin-top:40px;padding-top:18px;display:flex;justify-content:space-between;flex-wrap:wrap;gap:10px;font-size:12px;color:#5C5447;}
.footer a {font-weight:700;color:#0B6B7C;}
@media(max-width:768px) {.block-container{padding:4.5rem 1rem 1rem;}h1{font-size:1.9rem!important;}[data-testid="stMetric"]{padding:12px;}}
</style>
"""


def style() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def header(title: str, subtitle: str, section: str = "Park intelligence") -> None:
    st.markdown(f'<div class="eyebrow">{escape(section)}</div>', unsafe_allow_html=True)
    st.title(title)
    st.markdown(f'<div class="page-subtitle">{escape(subtitle)}</div>', unsafe_allow_html=True)


def park_strip(name: str, country: str, timezone: str, is_demo: bool) -> None:
    label = "SAMPLE DATA" if is_demo else "COLLECTED DATA"
    st.markdown(
        f'<div class="park-strip"><strong>{escape(name)}</strong><span>{escape(country)}</span>'
        f'<span>{escape(timezone)}</span><span class="pill">{label}</span></div>',
        unsafe_allow_html=True,
    )


def insight(text: str) -> None:
    st.markdown(f'<div class="insight">{escape(text)}</div>', unsafe_allow_html=True)


def number(value: object, suffix: str = "", decimals: int = 0) -> str:
    if value is None or value is pd.NA or value is pd.NaT:
        return "—"
    try:
        numeric = float(str(value))
        if not math.isfinite(numeric):
            return "—"
        return f"{numeric:,.{decimals}f}{suffix}"
    except (TypeError, ValueError):
        return str(value)


def timestamp(value: object) -> str:
    if value is None or value is pd.NA or value is pd.NaT:
        return "No observation yet"
    instant = pd.Timestamp(str(value))
    # Warehouse receipt/source timestamps are UTC. Preserve the instant for
    # aware input; interpret legacy naive warehouse values as UTC explicitly.
    instant = instant.tz_localize("UTC") if instant.tzinfo is None else instant.tz_convert("UTC")
    return instant.strftime("%d %b %Y, %H:%M UTC")


def chart(figure: go.Figure, height: int = 350, key: str | None = None) -> None:
    figure.update_layout(
        template="plotly_white",
        height=height,
        margin=dict(l=20, r=20, t=24, b=24),
        font=dict(family="Bricolage Grotesque, sans-serif", color=NAVY, size=12),
        paper_bgcolor="#FFFDF8",
        plot_bgcolor="#FFFDF8",
        colorway=COLORS,
        legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
        hoverlabel=dict(bgcolor=NAVY, font_color="#FBF6EB"),
    )
    figure.update_xaxes(showgrid=False, zeroline=False)
    figure.update_yaxes(gridcolor="#EAE1CE", zeroline=False)
    st.plotly_chart(
        figure, width="stretch", config={"displaylogo": False, "scrollZoom": False}, key=key
    )


def table(
    frame: pd.DataFrame,
    labels: dict[str, ColumnConfig | str | None] | None = None,
    height: int = 430,
) -> None:
    columns = dict(labels or {})
    for name in frame.columns:
        if isinstance(frame[name].dtype, pd.DatetimeTZDtype):
            existing = columns.get(name)
            if name not in columns or isinstance(existing, str):
                label = existing if isinstance(existing, str) else f"{name} · UTC"
                columns[name] = st.column_config.DatetimeColumn(label, timezone="UTC")
    st.dataframe(frame, width="stretch", hide_index=True, height=height, column_config=columns)


def download(frame: pd.DataFrame, filename: str, label: str = "Download CSV") -> None:
    exported = frame.copy()
    if "is_demo" not in exported and "active_is_demo" in st.session_state:
        exported["is_demo"] = bool(st.session_state["active_is_demo"])
    st.download_button(
        label,
        exported.to_csv(index=False).encode("utf-8"),
        filename,
        mime="text/csv",
        key=f"download_{filename}",
    )


def empty(
    message: str = "No observations match these filters. Try a wider date range or another park.",
) -> None:
    st.info(message)


def footer() -> None:
    st.markdown(
        '<div class="footer"><span><a href="https://queue-times.com/" target="_blank" rel="noopener noreferrer">'
        "Powered by Queue-Times.com</a> · SwitchBack analytics</span>"
        "<span>Posted waits · Park-local patterns · Transparent forecasts</span></div>",
        unsafe_allow_html=True,
    )
