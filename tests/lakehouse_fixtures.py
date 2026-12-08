"""A small raw dataset holding every case where a Spark translation of dbt goes wrong.

The demo data contains none of them: no NULLs, no sub-second times, no duplicate
listings, no future sources, no collisions or conflicts, no registry rows and
one UTC offset per park (spec Section 6). So silver's equivalence gate is this
hand-built dataset. It is written with the collector's own writers, so every
file sits in its real ``dt=`` folder, then built into a dbt warehouse with the
real pipeline, and silver must match that warehouse table for table.

The parks:

- 601, UTC: the rides, conflicts, rename and late audit of
  ``test_incremental_warehouse.py:186``, plus most single-row cases.
- 602, America/New_York: the fall-back hour (01:30 local twice on 2026-11-01)
  and a local date before the UTC date.
- 603, Asia/Kolkata (+05:30): two complete polls at the same time, and a local
  date after the UTC date.
- 604: catalogue UTC, corrected by the registry to America/Los_Angeles, as in
  ``test_incremental_warehouse.py:266``.
- 605: no catalogue or registry row, so dbt localizes it in UTC; its last poll's
  log has no time, right after a ride's last poll.
- 606: in the registry only; it never polls.
- 607, UTC: ride history (part 3b's spec Section 4): a NULL name, a land
  flipping between NULL/NULL and ''/-1, and a rename between adjacent polls, in
  polls five minutes apart. Rides of 601 that stop appearing show a permanent
  disappearance, 702 a gap and a rename.

``tests/test_lakehouse_equivalence.py`` checks that the built warehouse shows
each case.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

from ridequeues.config import Settings
from ridequeues.ingestion.contracts import initialize_optional_raw, write_optional
from ridequeues.ingestion.storage import (
    initialize_raw,
    write_collection_log,
    write_parks,
    write_wait_times,
)
from ridequeues.warehouse import build_warehouse

BASE = datetime(2026, 9, 1, 10, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MICROSECOND = timedelta(microseconds=1)
# New York leaves daylight time at 06:00 UTC on Sunday 2026-11-01, so 05:30 and
# 06:30 UTC are both 01:30 local, first at -04:00 and then at -05:00.
FALL_BACK = datetime(2026, 11, 1, 5, 30, tzinfo=UTC)


class Listing(NamedTuple):
    """One ride as a poll's payload lists it: one raw wait times row."""

    ride_id: int
    name: str | None
    is_open: bool | None
    wait: int | None
    source: datetime | None  # the source's own update time (source_updated_at)
    land: tuple[int, str] | None = None


def _at(minutes: float) -> datetime:
    return BASE + timedelta(minutes=minutes)


def build_edge_case_dataset(tmp_path: Path) -> Settings:
    """Write the edge-case raw dataset under ``tmp_path`` and build its dbt warehouse.

    Returns the dataset's settings; the warehouse is ``published_database(settings)``.
    """
    settings = write_edge_case_raw(tmp_path)
    build_warehouse(settings)
    return settings


def write_edge_case_raw(tmp_path: Path) -> Settings:
    """Write the edge-case raw dataset under ``tmp_path``, without building a warehouse.

    The PySpark practice track (``practice/_kit/data.py``) reads these raw files on
    their own, and builds the warehouse only for its comparisons with dbt.
    """
    settings = Settings(_env_file=None, data_dir=tmp_path, is_demo=True)
    _catalogue_and_registry(settings)
    _park_601(settings)
    _park_602(settings)
    _park_603(settings)
    _parks_604_and_605(settings)
    _park_607(settings)
    initialize_raw(settings)
    initialize_optional_raw(settings)
    return settings


def _catalogue_and_registry(settings: Settings) -> None:
    """Two park catalogue snapshots, and the owner's registry corrections."""
    first, later = BASE - timedelta(days=1), BASE + timedelta(days=1)
    write_parks(
        [
            _park(601, "Fixture park", "UTC", first),
            _park(602, "New York park", "America/New_York", first),
            _park(603, "Kolkata park", "Asia/Kolkata", first),
            _park(604, "Source park", "UTC", first, operator_id=4),
            _park(607, "History park", "UTC", first),
        ],
        settings,
        first,
        "cat-a",
    )
    write_parks(
        [
            # A newer row wins: dbt keeps each park's latest catalogue row.
            _park(601, "Fixture park renamed", "UTC", later),
            # Two rows tied on observed_at: dbt orders by name with NULLs last, so
            # it keeps the named one (Spark would sort the NULL first).
            _park(603, "Kolkata park", "Asia/Kolkata", later),
            _park(603, None, "Asia/Kolkata", later, lat=2.0),
        ],
        settings,
        later,
        "cat-b",
    )
    corrected = _registry(604, "Reviewed park", "America/Los_Angeles", _at(3))
    write_optional(
        settings,
        "park_registry",
        [
            corrected,
            # A paused park only the registry knows. With no catalogue row, its empty
            # source columns stay NULL and its empty flags take dbt's '[]' default.
            _registry(
                606,
                "Paused park",
                "Europe/London",
                _at(3),
                source_name=None,
                source_lat=None,
                source_lon=None,
                source_timezone=None,
                enabled=False,
                available=False,
                geography_flags_json=None,
            ),
        ],
        _at(3),
        "reg-a",
    )
    # The latest registry rows for 604 tie on observed_at; dbt keeps the one with
    # a display name (NULLs last). Each registry column wins only where it is set.
    write_optional(
        settings,
        "park_registry",
        [
            {**corrected, "observed_at": _at(120), "operator": None, "enabled": None},
            {
                **corrected,
                "observed_at": _at(120),
                "display_name": None,
                "geography_flags_json": '["Name pending"]',
            },
        ],
        _at(120),
        "reg-b",
    )


def _park_601(settings: Settings) -> None:
    """Park 601 (UTC): the incremental-warehouse scenario and the single-row cases."""
    alpha, beta, unknown = 701, 702, 703
    # test_incremental_warehouse.py:186: a conflicting wait for one source time
    # (701 at BASE: 10, 10, then 30), a ride renamed (702), a ride whose state is
    # unknown with no source time in several polls (703), an audit that arrived
    # late there, and a failed poll.
    _poll(
        settings,
        601,
        "c000",
        _at(0),
        [
            Listing(alpha, "Alpha", True, 10, _at(0)),
            Listing(beta, "Beta", True, 20, _at(0)),
            Listing(unknown, "Unavailable", None, None, None),
        ],
    )
    _poll(
        settings,
        601,
        "c005",
        _at(5),
        [
            Listing(alpha, "Alpha", True, 10, _at(0)),
            Listing(beta, "Beta", False, 0, _at(5)),
            Listing(unknown, "Unavailable", None, None, None),
        ],
    )
    _poll(
        settings,
        601,
        "c010",
        _at(10),
        [
            Listing(alpha, "Alpha", True, 30, _at(0)),
            Listing(unknown, "Unavailable", True, None, None),
        ],
    )
    for minute in (12, 15, 45):
        _poll(
            settings,
            601,
            f"c{minute:03d}",
            _at(minute),
            [
                Listing(alpha, "Alpha", True, 25 if minute < 45 else 40, _at(minute)),
                Listing(beta, "Renamed", True, 25 if minute < 45 else 30, _at(minute)),
            ],
        )
    _poll(settings, 601, "c020", _at(20), [], status=503, error="failure")

    # Ages and times on the edges of dbt's rules. The poll's time ends .000001;
    # dbt is stale above 20 minutes (1,200 s) or more than 5 minutes ahead.
    at = _at(50) + MICROSECOND
    _poll(
        settings,
        601,
        "c050",
        at,
        [
            Listing(711, "Age 1200 s", True, 5, at - 1200 * SECOND),
            Listing(712, "Age 1201 s", True, 5, at - 1201 * SECOND),
            Listing(713, "Ahead 4:59", True, 5, at + 299 * SECOND),
            Listing(714, "Ahead 5:01", True, 5, at + 301 * SECOND),
            Listing(715, "Source at .12", True, 5, _at(49) + timedelta(milliseconds=120)),
            Listing(717, "Too long", True, 601, at - 60 * SECOND),
            Listing(718, "Negative", True, -1, at - 60 * SECOND),
            Listing(719, "Longest", True, 600, at - 60 * SECOND),
        ],
    )
    # 0.2 s apart but across a second boundary: DuckDB's datediff counts 1 second.
    at = _at(55) + timedelta(milliseconds=1100)
    _poll(
        settings,
        601,
        "c055",
        at,
        [Listing(716, "Boundary", True, 5, _at(55) + timedelta(milliseconds=900))],
    )
    # NULL tie-break values: dbt keeps the named row over a NULL name, and a known
    # source time over a NULL one (DESC with NULLs last). Logged as two rides, so
    # the poll is complete and the winners reach the readings.
    _poll(
        settings,
        601,
        "c060",
        _at(60),
        [
            Listing(721, "Named", True, 5, _at(59)),
            Listing(721, None, True, 6, _at(59)),
            Listing(722, "Gamma", True, 5, None),
            Listing(722, "Gamma", True, 7, _at(58)),
        ],
        logged=2,
    )
    # One ride listed twice with different lands: dbt's order ties fully, so DuckDB
    # may keep either. The collector logs every listing (3), so the poll is incomplete.
    _poll(
        settings,
        601,
        "c065",
        _at(65),
        [
            Listing(731, "Twin", True, 5, _at(64), land=(1, "North")),
            Listing(731, "Twin", True, 5, _at(64), land=(2, "South")),
            Listing(732, "Single", True, 5, _at(64)),
        ],
    )
    # An exact replay: the poll's wait times file and log file both land twice.
    _poll(
        settings,
        601,
        "c070",
        _at(70),
        [
            Listing(741, "Replayed A", True, 5, _at(69)),
            Listing(742, "Replayed B", True, 10, _at(69)),
        ],
        replay=True,
    )
    # An incomplete poll: the log says three rides, the payload has two.
    _poll(
        settings,
        601,
        "c075",
        _at(75),
        [
            Listing(alpha, "Alpha", True, 40, _at(45)),
            Listing(beta, "Renamed", True, 30, _at(45)),
        ],
        logged=3,
    )
    # Wait times whose log row never arrived.
    _poll(settings, 601, "c080", _at(80), [Listing(alpha, "Alpha", True, 45, _at(80))], audit=False)
    # A complete poll with no rides: the log says 0 and there are none.
    _poll(settings, 601, "c085", _at(85), [])
    # A failed poll logged twice at the same time with different errors: dbt orders
    # the log by observed_at only, so DuckDB may keep either row.
    _log(settings, 601, "c090", _at(90), 0, status=503, error="timeout", duration_ms=30_000.0)
    _log(settings, 601, "c090", _at(90), 0, status=503, error="reset", duration_ms=12.0)
    # One ride id in two parks, received at the same time in the same cycle: the
    # reading's first receipt is decided by park_id, and park_collision is true.
    _poll(settings, 601, "c100", _at(100), [Listing(9001, "Shared A", True, 15, _at(99))])


def _park_602(settings: Settings) -> None:
    """Park 602 (America/New_York): the fall-back hour, and a local date before UTC's."""
    _poll(settings, 602, "c100", _at(100), [Listing(9001, "Shared B", True, 15, _at(99))])
    late_evening = datetime(2026, 9, 2, 3, tzinfo=UTC)  # 23:00 on 2026-09-01 in New York
    _poll(
        settings,
        602,
        "n0300",
        late_evening,
        [
            Listing(801, "Coaster", True, 20, late_evening - 120 * SECOND),
            Listing(802, "Carousel", True, 5, late_evening - 120 * SECOND),
        ],
    )
    for cycle, at, wait, opened in (
        ("n0530", FALL_BACK, 25, True),
        ("n0630", FALL_BACK + timedelta(hours=1), 30, False),
    ):
        _poll(
            settings,
            602,
            cycle,
            at,
            [
                Listing(801, "Coaster", True, wait, at - 60 * SECOND),
                Listing(802, "Carousel", opened, 5 if opened else 0, at - 60 * SECOND),
            ],
        )


def _park_603(settings: Settings) -> None:
    """Park 603 (Asia/Kolkata, +05:30): equal poll times, and a local date after UTC's."""
    midnight = datetime(2026, 9, 1, 18, 30, tzinfo=UTC)  # 00:00 on 2026-09-02 in Kolkata
    _poll(
        settings, 603, "k1830", midnight, [Listing(851, "Tower", True, 10, midnight - 30 * SECOND)]
    )
    # Two complete polls at the same time: dbt numbers them by observed_at, then
    # cycle_id. Ride 852 has no source time in either, so both receipts are one
    # reading keyed by that time, with poll_count 2.
    noon = datetime(2026, 9, 1, 12, tzinfo=UTC)
    for cycle in ("k-b", "k-a"):
        _poll(
            settings,
            603,
            cycle,
            noon,
            [
                Listing(851, "Tower", True, 15, noon - 120 * SECOND),
                Listing(852, "Wheel", None, None, None),
            ],
        )


def _parks_604_and_605(settings: Settings) -> None:
    """Park 604, localized in the registry's zone, and park 605, in no catalogue at all."""
    for minute in (0, 5):
        _poll(
            settings,
            604,
            f"c{minute:03d}",
            _at(minute),
            [
                Listing(6041, "Reviewed coaster", True, 10, _at(minute)),
                Listing(6042, "Other", True, 20, _at(minute)),
            ],
        )
    _poll(
        settings,
        605,
        "c005",
        _at(5),
        [
            Listing(6051, "Mystery ride", True, 5, _at(4)),
            Listing(6052, "Vanished", True, 5, _at(4)),
        ],
    )
    # A complete poll whose log row has no observed_at: dbt sorts it last when it
    # numbers the park's polls (Spark would sort it first). Ride 6052 is missing
    # from it, but a version ends at the log's time of the poll after it, here
    # NULL, so 6052's version stays current and has no retired row.
    _poll(
        settings,
        605,
        "c010",
        _at(10),
        [Listing(6051, "Mystery ride", True, 5, _at(9))],
        audit=False,
    )
    _log(settings, 605, "c010", _at(10), 1, timeless=True)


def _park_607(settings: Settings) -> None:
    """Park 607 (UTC): ride history, in three complete polls five minutes apart.

    - Ride 6071's only listing in the second poll has no name. ``ride_name <>
      previous`` is NULL there, so no version starts, and grouping by the raw
      name gives a NULL version over that poll beside the named one over all
      three, ending in a retired row.
    - Ride 6072's land flips from NULL/NULL to ''/-1 and back: equal after dbt's
      coalesce, so again no version starts, and the raw values overlap.
    - In both, the reading of the second poll falls in both versions, so it is
      in dbt's fact twice; the third poll's reading is exactly at the second
      version's valid_to, which leaves it out of that one.
    - Ride 6073 is renamed from the second poll to the third: its reading at the
      rename is exactly at the old version's valid_to, so only the new one has it.

    The polls have distinct times: two versions starting at one instant would
    meet an ordering dbt leaves open (``lead(valid_from)``).
    """
    for minute, sandwich, land, name in (
        (200, "Sandwich", None, "Old name"),
        (205, None, (-1, ""), "Old name"),
        (210, "Sandwich", None, "New name"),
    ):
        at = _at(minute)
        _poll(
            settings,
            607,
            f"c{minute:03d}",
            at,
            [
                Listing(6071, sandwich, True, 10, at),
                Listing(6072, "Flip", True, 15, at, land=land),
                Listing(6073, name, True, 20, at),
            ],
        )


def _poll(
    settings: Settings,
    park_id: int,
    cycle_id: str,
    at: datetime,
    listings: list[Listing],
    *,
    logged: int | None = None,
    status: int = 200,
    error: str | None = None,
    audit: bool = True,
    replay: bool = False,
) -> None:
    """Land one poll as the collector does: its wait times file and its log row.

    The log's ``ride_count`` is the number of listings unless ``logged`` says
    otherwise; ``replay`` lands both files a second time with the same bytes.
    """
    rows = [_wait_row(settings, park_id, cycle_id, at, listing) for listing in listings]
    for _ in range(2 if replay else 1):
        if rows:
            write_wait_times(rows, settings, park_id, at, cycle_id)
        if audit:
            count = len(rows) if logged is None else logged
            _log(settings, park_id, cycle_id, at, count, status=status, error=error)


def _log(
    settings: Settings,
    park_id: int,
    cycle_id: str,
    at: datetime,
    ride_count: int,
    *,
    status: int = 200,
    error: str | None = None,
    duration_ms: float = 1.0,
    timeless: bool = False,
) -> None:
    """Land one collection log row in the poll's day folder; ``timeless`` leaves its time NULL."""
    row = {
        "cycle_id": cycle_id,
        "park_id": park_id,
        "observed_at": None if timeless else at,
        "http_status": status,
        "ride_count": ride_count,
        "duration_ms": duration_ms,
        "error": error,
        "is_demo": settings.is_demo,
    }
    write_collection_log([row], settings, park_id, at, cycle_id)


def _wait_row(
    settings: Settings, park_id: int, cycle_id: str, at: datetime, listing: Listing
) -> dict[str, Any]:
    land_id, land_name = listing.land or (None, None)
    return {
        "cycle_id": cycle_id,
        "park_id": park_id,
        "ride_id": listing.ride_id,
        "ride_name": listing.name,
        "land_id": land_id,
        "land_name": land_name,
        "observed_at": at,
        "source_updated_at": listing.source,
        "wait_minutes": listing.wait,
        "is_open": listing.is_open,
        "is_demo": settings.is_demo,
        "payload_json": None,
    }


def _park(
    park_id: int, name: str | None, timezone: str, at: datetime, **changes: Any
) -> dict[str, Any]:
    """One catalogue row, as the collector's park catalogue writes it."""
    return {
        "park_id": park_id,
        "name": name,
        "operator": "Fixture",
        "operator_id": 1,
        "country": "Fixture",
        "continent": "Fixture",
        "lat": 1.0,
        "lon": 1.0,
        "timezone": timezone,
        "observed_at": at,
        "is_demo": True,
        **changes,
    }


def _registry(
    park_id: int, display_name: str | None, timezone: str, at: datetime, **changes: Any
) -> dict[str, Any]:
    """One park registry row: an owner's correction of the catalogue."""
    return {
        "park_id": park_id,
        "source_name": "Source park",
        "display_name": display_name,
        "operator": "Registry operator",
        "country": "United States",
        "continent": "North America",
        "lat": 33.8,
        "lon": -117.9,
        "timezone": timezone,
        "source_lat": 1.0,
        "source_lon": 1.0,
        "source_timezone": "UTC",
        "enabled": True,
        "available": True,
        "geography_flags_json": '["Coordinates reviewed"]',
        "observed_at": at,
        "is_demo": True,
        **changes,
    }
