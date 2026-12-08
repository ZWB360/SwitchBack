"""Transparent greedy itinerary scheduling from supported forecast windows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class VisitWindow:
    start_minute: int
    end_minute: int

    def __post_init__(self) -> None:
        if not 0 <= self.start_minute < self.end_minute <= 1440:
            raise ValueError("Visit windows must fit within one local day")


def build_itinerary(
    forecast_rows: list[dict[str, Any]],
    ride_ids: list[int],
    visit: VisitWindow,
    breaks: list[VisitWindow] | None = None,
    activity_minutes: int = 10,
    transition_minutes: int = 10,
    park_hours: VisitWindow | None = None,
    operating_windows: list[VisitWindow] | None = None,
) -> tuple[list[dict[str, Any]], list[int]]:
    """Place prioritized rides without overlap; never invent missing predictions.

    Each ride chooses its lowest predicted supported slot that fits the remaining
    schedule, honoring user priorities. The transition allowance is explicitly
    user supplied and is not a measured walking-time estimate.
    """
    if activity_minutes < 1 or transition_minutes < 0:
        raise ValueError("Activity duration must be positive and transition allowance nonnegative")
    start = max(visit.start_minute, park_hours.start_minute if park_hours else 0)
    end = min(visit.end_minute, park_hours.end_minute if park_hours else 1440)
    occupied = [(item.start_minute, item.end_minute) for item in (breaks or [])]
    result: list[dict[str, Any]] = []
    missing: list[int] = []
    for ride_id in dict.fromkeys(ride_ids):
        options = sorted(
            [row for row in forecast_rows if int(row["ride_id"]) == ride_id],
            key=lambda row: (float(row["predicted_wait_minutes"]), int(row["slot_index"])),
        )
        selected: dict[str, Any] | None = None
        for option in options:
            minute = int(option.get("start_minute", int(option["slot_index"]) * 15))
            duration = (
                int(float(option["predicted_wait_minutes"]) + 0.999)
                + activity_minutes
                + transition_minutes
            )
            finish = minute + duration
            if (
                minute < start
                or finish > end
                or any(minute < right and finish > left for left, right in occupied)
            ):
                continue
            if operating_windows is not None and not any(
                minute >= window.start_minute and finish <= window.end_minute
                for window in operating_windows
            ):
                continue
            selected = {
                **option,
                "start_minute": minute,
                "end_minute": finish,
                "suggested_time": f"{minute // 60:02}:{minute % 60:02}",
                "finish_time": f"{finish // 60:02}:{finish % 60:02}",
                "activity_allowance_minutes": activity_minutes,
                "transition_allowance_minutes": transition_minutes,
            }
            occupied.append((minute, finish))
            break
        if selected is None:
            missing.append(ride_id)
        else:
            result.append(selected)
    return sorted(result, key=lambda row: row["start_minute"]), missing
