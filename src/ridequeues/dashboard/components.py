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

NAVY = "#172D42"
TEAL = "#007F79"
GOLD = "#D99A29"
COLORS = [TEAL, "#4776A5", GOLD, "#9868A6", "#D56853", "#4D937B", "#72869A", "#BA7B45"]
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
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@400;500;600;700;800&display=swap');
html, body, [class*="css"], [data-testid="stApp"] {font-family: 'DM Sans', sans-serif;}
.block-container {max-width: 1480px; padding-top: 2rem; padding-bottom: 2rem;}
h1,h2,h3 {font-family: 'Manrope', sans-serif; letter-spacing: -.035em; color: #172D42;}
h1 {font-size: 2.35rem !important; font-weight: 800 !important;}
h2 {font-size: 1.45rem !important; padding-top: .6rem !important;}
h3 {font-size: 1.13rem !important;}
[data-testid="stSidebar"] {background: #172D42;}
[data-testid="stSidebar"] h1,[data-testid="stSidebar"] h2,[data-testid="stSidebar"] h3,
[data-testid="stSidebar"] p,[data-testid="stSidebar"] label,[data-testid="stSidebar"] .stCaption {color: #E7EEF4;}
[data-testid="stSidebar"] [data-testid="stRadio"] p {color: #DBE5ED;}
[data-testid="stSidebar"] a {color: #83D9CC;}
[data-testid="stSidebar"] button p {color: #172D42;}
[data-testid="stSidebar"] [data-testid="stExpander"] p,
[data-testid="stSidebar"] [data-testid="stExpander"] label,
[data-testid="stSidebar"] [data-testid="stExpander"] summary {color: #172D42;}
[data-testid="stSidebar"] hr {border-color: #395066;}
[data-testid="stMetric"] {background:#FFFFFF;border:1px solid #DFE6EC;border-radius:14px;padding:18px 20px;}
[data-testid="stMetricLabel"] {font-size:.82rem;text-transform:uppercase;letter-spacing:.055em;color:#6D7E8E;}
[data-testid="stMetricValue"] {font-family:'Manrope',sans-serif;font-weight:800;color:#172D42;font-size:2rem;}
[data-testid="stPlotlyChart"], [data-testid="stDataFrame"] {border-radius:14px;overflow:hidden;}
[data-testid="stExpander"] {border:1px solid #DFE6EC;border-radius:12px;background:#FFFFFF;}
[data-testid="stAlert"] {border-radius:10px;}
.brand {display:flex;align-items:center;gap:11px;color:#FFF;font-family:'Manrope',sans-serif;font-weight:800;font-size:26px;letter-spacing:-1px;margin-bottom:2px;}
.brand-mark {width:31px;height:31px;border:2px solid #72CFBF;border-radius:10px;display:flex;align-items:center;justify-content:center;color:#72CFBF;font-size:22px;}
.brand-note {font-size:10px;letter-spacing:2px;font-weight:700;color:#91A8BD;margin:0 0 26px 43px;}
.eyebrow {font-size:11px;letter-spacing:1.6px;text-transform:uppercase;font-weight:700;color:#007F79;margin:4px 0 6px;}
.page-subtitle {font-size:15px;line-height:1.65;color:#607489;margin-bottom:20px;max-width:900px;}
.park-strip {display:flex;gap:16px;flex-wrap:wrap;align-items:center;border-bottom:1px solid #DFE6EC;padding:0 0 16px;margin:6px 0 24px;color:#607489;font-size:13px;}
.park-strip strong {color:#172D42;font-size:16px;}
.pill {font-size:10px;font-weight:700;letter-spacing:.8px;border:1px solid #A8D8D0;padding:4px 9px;border-radius:20px;color:#007F79;background:#ECF7F4;}
.insight {background:#EAF5F2;border-left:3px solid #007F79;border-radius:0 10px 10px 0;padding:16px 20px;color:#214E4B;line-height:1.6;margin:10px 0 20px;}
.empty-panel {background:white;border:1px dashed #C8D4DE;padding:40px;border-radius:16px;margin:20px 0;}
.empty-panel h2 {margin-top:0;}
.footer {border-top:1px solid #DCE5EC;margin-top:40px;padding-top:18px;display:flex;justify-content:space-between;flex-wrap:wrap;gap:10px;font-size:12px;color:#687F92;}
.footer a {font-weight:700;color:#007F79;}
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
        font=dict(family="DM Sans, sans-serif", color=NAVY, size=12),
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        colorway=COLORS,
        legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
        hoverlabel=dict(bgcolor=NAVY, font_color="white"),
    )
    figure.update_xaxes(showgrid=False, zeroline=False)
    figure.update_yaxes(gridcolor="#EDF1F5", zeroline=False)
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
        "Powered by Queue-Times.com</a> · RideLens analytics</span>"
        "<span>Posted waits · Park-local patterns · Transparent forecasts</span></div>",
        unsafe_allow_html=True,
    )
