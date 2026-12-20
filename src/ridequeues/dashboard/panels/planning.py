"""Forecast comparison, itineraries, and saved plans."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

import pandas as pd
import plotly.express as px
import streamlit as st

from ridequeues.config import Settings
from ridequeues.dashboard.components import chart, download, empty, insight, table, timestamp
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.session import _context
from ridequeues.planner import VisitWindow, build_itinerary


def forecast_comparison(data: DashboardData, park_id: int, ride_ids: list[int]) -> None:
    with st.expander("Compare forecast models · 15 / 30 / 60 minutes", expanded=True):
        if not data.has_table("mart_forecast_horizons"):
            empty("Model comparison becomes available after the next full analytical build.")
            return
        publication = data.publication()
        if "history_refreshed_at" in publication and pd.notna(
            publication.iloc[0]["history_refreshed_at"]
        ):
            st.caption(
                f"Historical features last refreshed {timestamp(publication.iloc[0]['history_refreshed_at'])}. Forecast origins and targets are shown separately below."
            )
        forecasts = data.forecast_models(park_id, ride_ids)
        if forecasts.empty:
            empty("No current forecast model has enough usable evidence for these rides.")
        else:
            horizon = st.selectbox(
                "Forecast horizon", [15, 30, 60], format_func=lambda value: f"In {value} minutes"
            )
            shown = forecasts[forecasts["horizon_minutes"] == horizon]
            if (
                not bool(st.session_state.get("active_is_demo", False))
                and (
                    pd.to_datetime(shown["target_at"], utc=True) < pd.Timestamp.now(tz="UTC")
                ).all()
            ):
                st.warning(
                    "These forecast targets have already passed. They describe the last published model run; refresh after the worker publishes new forecasts."
                )
            forecast_columns = [
                "ride_name",
                "model_name",
                "predicted_wait_minutes",
                "lower_wait_minutes",
                "upper_wait_minutes",
                "support_kind",
                "support_count",
                "confidence_label",
                "calibration_count",
                "origin_at",
                "target_at",
            ]
            table(
                shown[[name for name in forecast_columns if name in shown]],
                {
                    "park_id": None,
                    "ride_id": None,
                    "is_demo": None,
                    "ride_name": "Ride",
                    "model_name": "Model",
                    "predicted_wait_minutes": st.column_config.NumberColumn(
                        "Estimate · min", format="%.1f"
                    ),
                    "lower_wait_minutes": st.column_config.NumberColumn(
                        "Lower band · min", format="%.1f"
                    ),
                    "upper_wait_minutes": st.column_config.NumberColumn(
                        "Upper band · min", format="%.1f"
                    ),
                    "support_kind": "Evidence unit",
                    "support_count": "Evidence count",
                    "calibration_count": "Prior residuals",
                    "origin_at": st.column_config.DatetimeColumn(
                        "Forecast made · UTC", timezone="UTC"
                    ),
                    "target_at": st.column_config.DatetimeColumn("Target · UTC", timezone="UTC"),
                },
                290,
            )
        if data.has_table("mart_forecast_comparison"):
            paired = data.forecast_paired_summary(park_id, ride_ids)
            if not paired.empty:
                st.markdown("**Skill against persistence on matching observations**")
                paired["horizon_minutes"] = paired["horizon_minutes"].astype(str)
                chart(
                    px.bar(
                        paired,
                        x="model_name",
                        y="skill_vs_persistence_pct",
                        color="horizon_minutes",
                        barmode="group",
                        labels={
                            "model_name": "Model",
                            "skill_vs_persistence_pct": "Error reduction vs persistence · %",
                            "horizon_minutes": "Horizon",
                        },
                        hover_data=[
                            "comparison_points",
                            "model_mae_minutes",
                            "persistence_mae_minutes",
                        ],
                    ),
                    290,
                )
                st.caption(
                    "Each model is compared with persistence on identical forecast origins and observed targets. Positive skill means lower error; negative skill means persistence did better. Aggregate skill uses weighted error totals, not an average of percentages. The zero-error baseline has no defined percentage skill."
                )
        if data.has_table("mart_forecast_evaluation"):
            evaluation = data.forecast_evaluation(park_id, ride_ids)
            if evaluation.empty:
                empty(
                    "Chronological holdout evaluation needs more usable transitions in the history."
                )
            else:
                comparison = data.forecast_evaluation_summary(park_id, ride_ids)
                comparison["horizon_minutes"] = comparison["horizon_minutes"].astype(str)
                chart(
                    px.bar(
                        comparison,
                        x="model_name",
                        y="mae_minutes",
                        color="horizon_minutes",
                        barmode="group",
                        labels={
                            "model_name": "Model",
                            "mae_minutes": "Mean absolute error · minutes",
                            "horizon_minutes": "Horizon",
                        },
                        hover_data=["test_points", "evaluated_rides", "coverage_pct"],
                    ),
                    320,
                )
                st.caption(
                    "Model error and interval coverage are weighted by evaluated points across the selected rides. Different models can have different usable evaluation samples; compare their sample support alongside error."
                )
                evaluation_columns = [
                    "ride_name",
                    "model_name",
                    "horizon_minutes",
                    "mae_minutes",
                    "bias_minutes",
                    "test_points",
                    "test_days",
                    "interval_points",
                    "coverage_pct",
                    "mean_interval_width",
                    "test_start_at",
                    "test_end_at",
                ]
                table(
                    evaluation[[name for name in evaluation_columns if name in evaluation]],
                    {
                        "ride_name": "Ride",
                        "model_name": "Model",
                        "horizon_minutes": "Horizon · min",
                        "mae_minutes": st.column_config.NumberColumn(
                            "Mean absolute error · min", format="%.1f"
                        ),
                        "bias_minutes": st.column_config.NumberColumn("Bias · min", format="%.1f"),
                        "coverage_pct": st.column_config.NumberColumn(
                            "Interval coverage · %", format="%.1f"
                        ),
                        "test_points": "Test points",
                        "test_days": "Test days",
                        "interval_points": "Calibrated interval points",
                        "mean_interval_width": "Average band width · min",
                    },
                    260,
                )
        st.caption(
            "Persistence uses one current reading. Seasonal support counts matching historical days; adaptive seasonal also uses recent queue deviations and trend, not weather. Bands remain unavailable until at least ten prior matured forecast residuals exist. Error is weighted by test points; band coverage is weighted by calibrated interval points. Evaluation is chronological: future observations cannot train or calibrate an earlier prediction. Sparse samples do not establish a winning model."
        )


def itinerary_builder(
    data: DashboardData,
    park: pd.Series,
    forecast: pd.DataFrame,
    ride_ids: list[int],
    visit_date: date,
    hours: tuple[int, int],
    *,
    evidence_label: str = "Historical days",
    planning_mode: str = "historical_weekday_slots",
) -> None:
    settings, store, profile = _context()
    with st.expander("Turn these windows into a personal itinerary", expanded=True):
        st.caption(
            "Give each must-do ride a unique priority. Each is placed in its lowest supported wait window that fits without overlapping another ride or your break."
        )
        ride_names = dict(zip(forecast["ride_id"], forecast["ride_name"], strict=True))
        priorities = pd.DataFrame(
            {
                "priority": range(1, len(ride_ids) + 1),
                "ride_id": ride_ids,
                "ride_name": [ride_names.get(value, f"Ride {value}") for value in ride_ids],
            }
        )
        ordered = st.data_editor(
            priorities,
            hide_index=True,
            width="stretch",
            disabled=["ride_id", "ride_name"],
            column_config={
                "ride_id": None,
                "ride_name": "Must-do ride",
                "priority": st.column_config.NumberColumn(
                    "Priority", min_value=1, max_value=len(ride_ids), step=1
                ),
            },
            key=f"itinerary_priority_{int(park['park_id'])}_{visit_date}_{','.join(map(str, ride_ids))}",
        )
        if ordered["priority"].isna().any() or ordered["priority"].duplicated().any():
            st.warning(
                "Assign each ride a different priority number before building the itinerary."
            )
            return
        ride_ids = ordered.sort_values("priority")["ride_id"].tolist()
        a, b, c = st.columns(3)
        activity = a.number_input("Ride / boarding allowance · min", 1, 90, 10)
        transition = b.number_input(
            "Personal transition allowance · min",
            0,
            120,
            10,
            help="A buffer you choose. Ride coordinates and verified walking paths are not available, so this is not a calculated walking time.",
        )
        take_break = c.checkbox("Reserve a lunch break", value=True)
        breaks = [VisitWindow(12 * 60, 13 * 60)] if take_break else []
        operating, schedule_rows = published_operating_windows(settings, park, visit_date)
        if operating is None:
            st.caption(
                "No recent matched-provider operating schedule is available for this date. Your visit window and supported forecast slots constrain this plan; verify hours with the park."
            )
        else:
            labels = [
                f"{window.start_minute // 60:02}:{window.start_minute % 60:02}–{window.end_minute // 60:02}:{window.end_minute % 60:02}"
                for window in operating
            ]
            st.caption(
                f"Constrained to published operating windows: {', '.join(labels)} local. Provider matching checks name and coordinates; this is not direct operator confirmation."
            )
            st.markdown("Published hours: [ThemeParks.wiki](https://themeparks.wiki/).")
        itinerary, missing = build_itinerary(
            cast(list[dict[str, Any]], forecast.to_dict("records")),
            ride_ids,
            VisitWindow(hours[0] * 60, hours[1] * 60),
            breaks,
            int(activity),
            int(transition),
            operating_windows=operating,
        )
        if not itinerary:
            empty(
                "No selected ride can fit these allowances and supported forecast slots. Broaden the visit hours or reduce the buffers."
            )
            return
        frame = pd.DataFrame(itinerary)
        visible = [
            "ride_name",
            "suggested_time",
            "finish_time",
            "predicted_wait_minutes",
            "lower_wait_minutes",
            "upper_wait_minutes",
            "support_count",
        ]
        table(
            frame[visible],
            {
                "ride_name": "Ride",
                "suggested_time": "Join queue · local",
                "finish_time": "Next available · local",
                "predicted_wait_minutes": "Estimated wait · min",
                "support_count": evidence_label,
            },
            min(430, len(frame) * 35 + 40),
        )
        if missing:
            st.warning(
                f"{len(missing)} prioritized ride(s) could not fit a supported slot. They remain unscheduled rather than receiving invented times."
            )
        insight(
            "This greedy schedule honors your visit window, forecast gaps, activity allowance, optional 12:00–13:00 break, and recently captured published operating windows when available. Verify hours and attraction availability before visiting; these estimates are not reservations."
        )
        download(
            frame[visible],
            f"switchback-{int(park['park_id'])}-{visit_date}-itinerary.csv",
            "Export this itinerary",
        )
        name = st.text_input(
            "Save plan as", value=f"{park['park_name']} · {visit_date}", max_chars=100
        )
        if st.button("Save this plan"):
            prefs = store.get(profile)
            plan = {
                "plan_id": uuid4().hex,
                "name": name.strip(),
                "park_id": int(park["park_id"]),
                "visit_date": visit_date.isoformat(),
                "created_at": datetime.now(UTC).isoformat(),
                "is_demo": bool(park["is_demo"]),
                "warehouse_version": Path(data.database).name,
                "ride_ids": ride_ids,
                "unscheduled_ride_ids": missing,
                "activity_allowance_minutes": int(activity),
                "transition_allowance_minutes": int(transition),
                "planning_mode": planning_mode,
                "published_schedules": schedule_rows,
                "rows": frame[visible].to_dict("records"),
            }
            if not name.strip():
                st.error("Give the plan a name before saving it.")
            else:
                store.update(profile, {"plans": [*prefs.plans, plan]}, "trip_plan.saved")
                st.success("Plan saved with its evidence version and assumptions.")


def published_operating_windows(
    settings: Settings, park: pd.Series, selected_date: date
) -> tuple[list[VisitWindow] | None, list[dict[str, Any]]]:
    if settings.is_demo:
        return None, []
    from ridequeues.enrichment import schedules_for_park

    rows = schedules_for_park(settings, int(park["park_id"]), selected_date, selected_date)
    verified = [row for row in rows if row.get("verified")]
    windows: list[VisitWindow] = []
    for row in verified:
        if (
            row.get("entry_type") != "OPERATING"
            or row.get("interval_valid") is False
            or not row.get("opens_at")
            or not row.get("closes_at")
        ):
            continue
        opened = pd.Timestamp(row["opens_at"]).tz_convert(str(park["timezone"]))
        closed = pd.Timestamp(row["closes_at"]).tz_convert(str(park["timezone"]))
        start = max(
            0, (opened.date() - selected_date).days * 1440 + opened.hour * 60 + opened.minute
        )
        end = min(
            1440, (closed.date() - selected_date).days * 1440 + closed.hour * 60 + closed.minute
        )
        if start < end:
            windows.append(VisitWindow(start, end))
    if windows:
        return windows, verified
    return None, verified


def near_term_plan(data: DashboardData, park: pd.Series, ride_ids: list[int]) -> None:
    if not data.has_table("mart_forecast_horizons"):
        return
    forecasts = data.forecast_models(int(park["park_id"]), ride_ids)
    if forecasts.empty:
        return
    forecasts = forecasts[forecasts["model_name"] == "persistence"].copy()
    now = pd.Timestamp.now(tz=str(park["timezone"]))
    targets = pd.to_datetime(forecasts["target_at"], utc=True).dt.tz_convert(str(park["timezone"]))
    forecasts = forecasts[(targets.dt.date == now.date()) & (targets > now)].copy()
    if forecasts.empty:
        return
    targets = pd.to_datetime(forecasts["target_at"], utc=True).dt.tz_convert(str(park["timezone"]))
    forecasts["start_minute"] = targets.dt.hour * 60 + targets.dt.minute
    forecasts["slot_index"] = forecasts["start_minute"] // 15
    st.subheader("A useful next hour, while history grows")
    st.caption(
        "This near-term scenario uses the persistence model's actual 15/30/60-minute targets. It carries current posted waits forward and does not invent a full-day historical pattern. Only future targets from the current publication are eligible."
    )
    itinerary_builder(
        data,
        park,
        forecasts,
        ride_ids,
        now.date(),
        (now.hour, min(24, now.hour + 2)),
        evidence_label="Current readings",
        planning_mode="near_term_persistence",
    )


def saved_plans(park_id: int) -> None:
    _, store, profile = _context()
    plans = [plan for plan in store.get(profile).plans if plan.get("park_id") == park_id]
    if not plans:
        return
    with st.expander("Saved plans for this park"):
        by_id = {plan["plan_id"]: plan for plan in plans}
        selected = st.selectbox(
            "Saved plan", list(by_id), format_func=lambda value: str(by_id[value]["name"])
        )
        if selected is not None:
            plan = by_id[selected]
            st.caption(
                f"Saved {plan['created_at']} · Predictions are a snapshot of the saved evidence, not a live update."
            )
            frame = pd.DataFrame(plan["rows"])
            table(frame, height=260)
            download(frame, f"switchback-saved-plan-{selected}.csv")
