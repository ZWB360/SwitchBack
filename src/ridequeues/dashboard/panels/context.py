"""Weather, calendar, and external-history context panels."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.dashboard.components import TEAL, chart, download, empty, table
from ridequeues.dashboard.session import _context


def external_history(park_id: int) -> None:
    with st.expander("Additional published daily history"):
        settings, _, _ = _context()
        if settings.is_demo:
            st.caption(
                "External published history is kept in the live dataset and is not blended with generated demonstration waits."
            )
            return
        try:
            from ridequeues.history import read_daily_history

            rows = read_daily_history(settings, park_id)
        except (ImportError, FileNotFoundError):
            rows = []
        if not rows:
            empty(
                "No independently published daily history is available for this park. The pipeline never invents missing dates or ride-level observations."
            )
            return
        frame = pd.DataFrame(rows).sort_values("local_date")
        st.caption(
            f"Available coverage: {frame.iloc[0]['local_date']} through {frame.iloc[-1]['local_date']}. This provider's daily aggregation is separate from this project's ride-level history."
        )
        chart(
            px.line(
                frame,
                x="local_date",
                y="average_wait_minutes",
                markers=True,
                color_discrete_sequence=[TEAL],
                labels={
                    "local_date": "Date",
                    "average_wait_minutes": "Provider daily average · min",
                },
                hover_data=["samples", "crowd_level"],
            ),
            290,
        )
        table(frame, height=260)
        download(frame, f"switchback-{park_id}-external-daily-history.csv")
        st.markdown(
            "Daily history: [RopeDropNews](https://ropedropnews.com/) · [Creative Commons Attribution 4.0](https://creativecommons.org/licenses/by/4.0/). Each record retains its source URL and retrieval timestamp."
        )


def weather_and_calendar(park: pd.Series, start: date, end: date) -> None:
    with st.expander("Weather and calendar context", expanded=True):
        settings, _, _ = _context()
        if settings.is_demo:
            st.caption(
                "Weather and calendar enrichment is shown for live parks only. Real weather is not blended into generated queue history."
            )
            return
        from ridequeues.enrichment import holidays_for_park, schedules_for_park, weather_for_park

        days = st.date_input(
            "Context dates",
            value=(start, end),
            key=f"context_dates_{int(park['park_id'])}_{start}_{end}",
            help="Explore collected weather context or captured future forecasts independently from the history filter.",
        )
        if not isinstance(days, tuple) or len(days) != 2:
            st.caption("Choose both a start and end date for the context view.")
            return
        context_start, context_end = list(days)
        if (context_end - context_start).days > 92:
            st.info("Select at most 93 days for an interactive weather view.")
            return
        weather = pd.DataFrame(
            weather_for_park(
                settings,
                int(park["park_id"]),
                context_start - timedelta(days=1),
                context_end + timedelta(days=1),
            )
        )
        if weather.empty:
            empty(
                "No weather enrichment has been captured for these dates. The background enrichment job can add supported weather without changing queue observations."
            )
        else:
            weather["valid_at"] = pd.to_datetime(weather["valid_at"], utc=True)
            local = weather["valid_at"].dt.tz_convert(str(park["timezone"]))
            weather["park_local_hour"] = local.dt.tz_localize(None)
            weather = weather[(local.dt.date >= context_start) & (local.dt.date <= context_end)]
            if not weather.empty:
                chosen = st.selectbox(
                    "Weather measure",
                    ["temperature_c", "precipitation_mm", "wind_speed_kph"],
                    format_func=lambda value: {
                        "temperature_c": "Temperature · °C",
                        "precipitation_mm": "Precipitation · mm",
                        "wind_speed_kph": "Wind speed · km/h",
                    }[value],
                )
                chart(
                    px.line(
                        weather,
                        x="park_local_hour",
                        y=chosen,
                        color="dataset_kind",
                        color_discrete_sequence=[TEAL, "#D99A29"],
                        labels={
                            "park_local_hour": f"Park-local time · {park['timezone']}",
                            "dataset_kind": "Weather dataset",
                        },
                        hover_data=["available_at", "source"],
                    ),
                    310,
                )
                st.caption(
                    "Forecast captures and historical reanalysis are labeled separately. Availability timestamps record when the pipeline obtained the data; future observed weather is never treated as information known earlier."
                )
                table(
                    weather,
                    {
                        "park_id": None,
                        "is_demo": None,
                        "valid_at": st.column_config.DatetimeColumn(
                            "Weather valid · UTC", timezone="UTC"
                        ),
                        "park_local_hour": "Park-local hour",
                        "available_at": "Available to this pipeline · UTC",
                        "source": st.column_config.LinkColumn("Source"),
                    },
                    230,
                )
                download(weather, f"switchback-{int(park['park_id'])}-weather-context.csv")
            else:
                empty("No weather rows fall inside the selected park-local dates.")
        schedules = pd.DataFrame(
            schedules_for_park(settings, int(park["park_id"]), context_start, context_end)
        )
        st.markdown("**Published operating calendar**")
        if schedules.empty:
            empty(
                "No recent published schedule is available for this park and date range. Missing hours do not mean the park is closed."
            )
        else:
            for field in ["opens_at", "closes_at"]:
                if field in schedules:
                    instants = pd.to_datetime(schedules[field], utc=True, errors="coerce")
                    schedules[f"{field}_local"] = instants.dt.tz_convert(
                        str(park["timezone"])
                    ).astype(str)
            table(
                schedules,
                {
                    "park_id": None,
                    "provider_entity_id": None,
                    "is_demo": None,
                    "opens_at": None,
                    "closes_at": None,
                    "opens_at_local": "Opens · park local",
                    "closes_at_local": "Closes · park local",
                    "entry_type": "Provider entry type",
                    "interval_valid": "Valid interval",
                    "validation_error": "Source interval issue",
                    "payload_json": None,
                    "source": st.column_config.LinkColumn("Source"),
                },
                240,
            )
            st.caption(
                "The provider entity is matched by exact name and nearby coordinates. This is a published third-party schedule, not direct operator confirmation. Only valid explicit OPERATING intervals constrain itinerary recommendations. Invalid source intervals and other entry types remain informational; their dates are never silently repaired."
            )
            st.markdown("Published schedules: [ThemeParks.wiki](https://themeparks.wiki/).")
        holidays: list[dict[str, Any]] = []
        for year in range(context_start.year, context_end.year + 1):
            holidays.extend(holidays_for_park(settings, int(park["park_id"]), year))
        holiday_frame = pd.DataFrame(holidays)
        st.markdown("**Public holiday context**")
        if holiday_frame.empty:
            empty("No supported holiday calendar is available for this park and year.")
        else:
            holiday_frame = holiday_frame[
                (holiday_frame["local_date"] >= context_start.isoformat())
                & (holiday_frame["local_date"] <= context_end.isoformat())
            ].copy()
            if holiday_frame.empty:
                st.caption("The available calendar lists no public holidays in this date range.")
            else:
                holiday_frame["scope_note"] = holiday_frame["is_national"].map(
                    {True: "National", False: "Regional · check subdivisions"}
                )
                table(
                    holiday_frame,
                    {
                        "local_date": "Holiday date",
                        "name": "Holiday",
                        "scope_note": "Geographic scope",
                        "subdivisions_json": "Source subdivisions",
                        "source": st.column_config.LinkColumn("Source"),
                    },
                    230,
                )
        st.caption(
            "Regional holidays are not automatically assigned to a park without verified subdivision matching. Weather and holidays provide context; correlation does not establish a cause for queues or closures."
        )
        st.markdown(
            "Weather: [Open-Meteo](https://open-meteo.com/) · [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Holiday calendar: [Nager.Date](https://date.nager.at/)."
        )
