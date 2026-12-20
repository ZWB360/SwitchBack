"""Bounded, read-only HTTP API over immutable warehouse publications."""

from __future__ import annotations

import hmac
import math
from datetime import UTC, date, datetime, timedelta, tzinfo
from decimal import Decimal
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query, Response, Security
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, Field

from ridequeues.actual_waits import list_actual_waits, record_actual_wait
from ridequeues.config import Settings, load_park_ids
from ridequeues.live_tail import read_live_raw_overlay, read_ride_today_series
from ridequeues.mobile_app import ICON_SVG, MANIFEST_JSON, MOBILE_APP_HTML, SERVICE_WORKER_JS
from ridequeues.themeparks_live import enrich_live_rides_with_themeparks
from ridequeues.warehouse import published_database


class ActualWaitSubmission(BaseModel):
    park_id: int = Field(ge=1)
    ride_id: int = Field(ge=1)
    ride_name: str = Field(min_length=1, max_length=160)
    entered_at: datetime
    boarded_at: datetime
    actual_minutes: float = Field(ge=0, le=360)
    posted_minutes: int | None = Field(default=None, ge=0, le=600)
    submitted_by: str = Field(default="", max_length=40)
    note: str = Field(default="", max_length=200)


def _safe_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def _weather_condition(code: int | None) -> str:
    if code is None:
        return ""
    if code == 0:
        return "Clear"
    if code in (1, 2):
        return "Partly Cloudy"
    if code == 3:
        return "Cloudy"
    if code in (45, 48):
        return "Fog"
    if code in (51, 53, 55, 56, 57):
        return "Drizzle"
    if code in (61, 63, 65, 66, 67, 80, 81, 82):
        return "Rain"
    if code in (71, 73, 75, 77, 85, 86):
        return "Snow"
    if code in (95, 96, 99):
        return "Storm"
    return "Fair"


def _format_clock_12h(dt: datetime) -> str:
    hour = dt.hour % 12 or 12
    suffix = "AM" if dt.hour < 12 else "PM"
    return f"{hour}:{dt.minute:02d} {suffix}" if dt.minute else f"{hour} {suffix}"


def _read_live_context(
    settings: Settings,
    park_id: int,
    enriched_rides: list[dict[str, Any]],
) -> tuple[dict[int, tuple[int, int]], dict[str, Any]]:
    """Fetch per-ride typical waits, park crowd baseline, weather, and hours from published DuckDB."""
    ride_typicals: dict[int, tuple[int, int]] = {}
    context: dict[str, Any] = {
        "weather": None,
        "hours": None,
        "crowd_baseline": None,
    }
    try:
        db_path = published_database(settings)
    except (FileNotFoundError, ValueError, OSError):
        return ride_typicals, context

    now_utc = datetime.now(UTC)
    utc_hour = now_utc.hour
    try:
        with duckdb.connect(str(db_path), read_only=True) as db:
            db.execute("SET TimeZone = 'UTC'")
            # 1. Per-ride typical wait for this hour (+/- 1h) across recent 30 days
            try:
                rows = db.execute(
                    """select ride_id,
                              cast(round(median(wait_minutes)) as integer) as typical_wait,
                              cast(count(distinct local_date) as integer) as typical_days
                       from fact_wait_observation
                       where park_id = ?
                         and is_open and wait_minutes is not null
                         and local_date >= current_date - 30
                         and (
                           abs(extract(hour from observed_at) - ?) <= 1
                           or abs(extract(hour from observed_at) - ?) >= 23
                         )
                       group by ride_id""",
                    [park_id, utc_hour, utc_hour],
                ).fetchall()
                for rid, tw, tdays in rows:
                    if rid is not None and tw is not None and tdays is not None:
                        ride_typicals[int(rid)] = (int(tw), int(tdays))
            except duckdb.Error:
                pass

            # 2. Park-relative crowd baseline for this hour (+/- 1h) across recent 30 days
            try:
                crow = db.execute(
                    """select cast(round(median(wait_minutes)) as integer) as typical_med,
                              cast(count(distinct local_date) as integer) as typical_days
                       from fact_wait_observation
                       where park_id = ?
                         and is_open and wait_minutes is not null
                         and local_date >= current_date - 30
                         and (
                           abs(extract(hour from observed_at) - ?) <= 1
                           or abs(extract(hour from observed_at) - ?) >= 23
                         )""",
                    [park_id, utc_hour, utc_hour],
                ).fetchone()
                if crow and crow[0] is not None and crow[1] is not None:
                    typ_med, typ_days = int(crow[0]), int(crow[1])
                    open_waits = sorted(
                        int(r["wait_minutes"])
                        for r in enriched_rides
                        if r.get("wait_minutes") is not None
                        and (
                            r.get("operational_status") == "OPERATING"
                            or (
                                r.get("is_open")
                                and r.get("operational_status") not in ("DOWN", "REFURBISHMENT")
                            )
                        )
                    )
                    live_med = open_waits[len(open_waits) // 2] if open_waits else None
                    delta_pct: int | None = None
                    if live_med is not None and typ_days >= 2 and typ_med >= 5:
                        delta_pct = round(((live_med - typ_med) / typ_med) * 100)
                    context["crowd_baseline"] = {
                        "typical_median_wait": typ_med,
                        "typical_days": typ_days,
                        "delta_pct": delta_pct,
                    }
            except duckdb.Error:
                pass

            # 3. Current weather from mart_weather_current
            try:
                wrow = db.execute(
                    """select temperature_c, weather_code, precipitation_mm
                       from mart_weather_current
                       where park_id = ?
                       order by valid_at desc
                       limit 1""",
                    [park_id],
                ).fetchone()
                if wrow and wrow[0] is not None:
                    tc = float(wrow[0])
                    if math.isfinite(tc):
                        wcode = int(wrow[1]) if wrow[1] is not None else None
                        precip = float(wrow[2]) if wrow[2] is not None else 0.0
                        context["weather"] = {
                            "temp_f": round(tc * 9.0 / 5.0 + 32.0),
                            "temp_c": round(tc),
                            "condition": _weather_condition(wcode),
                            "precipitation_mm": round(precip, 1) if math.isfinite(precip) else 0.0,
                        }
            except duckdb.Error:
                pass

            # 4. Operating hours from mart_operating_hours
            try:
                hrows = db.execute(
                    """select local_date, opens_at, closes_at, timezone
                       from mart_operating_hours
                       where park_id = ?
                         and upper(coalesce(entry_type, '')) = 'OPERATING'
                         and opens_at is not null and closes_at is not null
                         and local_date >= current_date - 1
                       order by local_date, opens_at
                       limit 14""",
                    [park_id],
                ).fetchall()
                if hrows:
                    tz_name = str(hrows[0][3] or "UTC")
                    tz: tzinfo
                    try:
                        tz = ZoneInfo(tz_name)
                    except ZoneInfoNotFoundError:
                        tz = UTC
                    now_local = now_utc.astimezone(tz)
                    today_local = now_local.date()
                    today_row = None
                    next_row = None
                    for ldate, opens_at, closes_at, _ in hrows:
                        op = (
                            opens_at.replace(tzinfo=UTC)
                            if opens_at.tzinfo is None
                            else opens_at.astimezone(UTC)
                        )
                        cl = (
                            closes_at.replace(tzinfo=UTC)
                            if closes_at.tzinfo is None
                            else closes_at.astimezone(UTC)
                        )
                        if (op <= now_utc <= cl or ldate == today_local) and today_row is None:
                            today_row = (ldate, op, cl)
                        if op > now_utc and next_row is None:
                            next_row = (ldate, op, cl)
                    today_label: str | None = None
                    is_within = False
                    if today_row is not None:
                        _, op, cl = today_row
                        today_label = f"{_format_clock_12h(op.astimezone(tz))} – {_format_clock_12h(cl.astimezone(tz))}"
                        is_within = op <= now_utc <= cl
                    next_label: str | None = None
                    if not is_within and next_row is not None:
                        _, op, _ = next_row
                        op_local = op.astimezone(tz)
                        day_diff = (op_local.date() - today_local).days
                        if day_diff == 0:
                            day_word = "today"
                        elif day_diff == 1:
                            day_word = "tomorrow"
                        else:
                            day_word = op_local.strftime("%a %b ") + str(op_local.day)
                        next_label = f"Opens {day_word} {_format_clock_12h(op_local)}"
                    context["hours"] = {
                        "today_label": today_label,
                        "is_within_hours": is_within,
                        "next_open_label": next_label,
                    }
            except duckdb.Error:
                pass
    except duckdb.Error:
        pass
    return ride_typicals, context


def create_app(settings: Settings | None = None) -> FastAPI:
    configured = settings or Settings()
    app = FastAPI(
        title="RideQueues Data API",
        version="0.2.0",
        description=(
            "Read-only posted wait observations and modeled metrics. Times are UTC unless a "
            "park-local field is explicitly named. Demo data are labeled. "
            "Powered by Queue-Times.com (https://queue-times.com/)."
        ),
    )
    key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

    def authorize(key: str | None = Security(key_header)) -> None:
        if configured.api_key and (
            key is None
            or not hmac.compare_digest(key.encode("utf-8"), configured.api_key.encode("utf-8"))
        ):
            raise HTTPException(status_code=401, detail="A valid X-API-Key header is required")

    def read(response: Response, sql: str, params: list[Any] | None = None) -> dict[str, Any]:
        try:
            path = published_database(configured)
        except (FileNotFoundError, ValueError, OSError) as exc:
            raise HTTPException(503, "No valid warehouse publication is available") from exc
        try:
            with duckdb.connect(str(path), read_only=True) as connection:
                connection.execute("SET TimeZone='UTC'")
                result = connection.execute(sql, params or [])
                names = [column[0] for column in result.description]
                rows = [
                    {name: _safe_value(value) for name, value in zip(names, row, strict=True)}
                    for row in result.fetchall()
                ]
                metadata = connection.execute(
                    "select version, built_at, is_demo from warehouse_metadata"
                ).fetchone()
        except duckdb.Error as exc:
            raise HTTPException(
                503, "The requested model is not available in this publication"
            ) from exc
        assert metadata is not None
        response.headers["X-RideQueues-Version"] = metadata[0]
        response.headers["Cache-Control"] = "private, max-age=30"
        return {
            "version": metadata[0],
            "built_at": metadata[1],
            "is_demo": metadata[2],
            "attribution": "Powered by Queue-Times.com · https://queue-times.com/",
            "count": len(rows),
            "data": rows,
        }

    def date_window(start: date | None, end: date | None) -> tuple[date, date]:
        last = end or datetime.now(UTC).date()
        first = start or last - timedelta(days=30)
        if first > last or (last - first).days > 366:
            raise HTTPException(422, "Use an ordered date range of no more than 366 days")
        return first, last

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/app", status_code=307)

    @app.get("/app", include_in_schema=False)
    def mobile_app() -> HTMLResponse:
        return HTMLResponse(
            content=MOBILE_APP_HTML,
            headers={"Cache-Control": "no-cache"},
        )

    @app.get("/app/config", include_in_schema=False)
    def mobile_app_config() -> JSONResponse:
        tracked_ids: list[int] = []
        if configured.parks_file.is_file():
            try:
                tracked_ids = load_park_ids(configured.parks_file)
            except (OSError, ValueError):
                tracked_ids = []
        return JSONResponse(
            content={
                "requires_api_key": bool(configured.api_key),
                "park_selection_mode": configured.park_selection_mode,
                "tracked_park_ids": tracked_ids,
                "favorite_park_ids": [],
            },
            headers={"Cache-Control": "no-cache"},
        )

    @app.get("/manifest.webmanifest", include_in_schema=False)
    def manifest() -> JSONResponse:
        return JSONResponse(
            content=MANIFEST_JSON,
            media_type="application/manifest+json",
            headers={"Cache-Control": "public, max-age=3600"},
        )

    @app.get("/sw.js", include_in_schema=False)
    def service_worker() -> Response:
        return Response(
            content=SERVICE_WORKER_JS,
            media_type="application/javascript",
            headers={"Cache-Control": "no-cache"},
        )

    @app.get("/icon.svg", include_in_schema=False)
    def app_icon() -> Response:
        return Response(
            content=ICON_SVG,
            media_type="image/svg+xml",
            headers={"Cache-Control": "public, max-age=86400"},
        )

    @app.get("/health", tags=["Health"])
    def health() -> dict[str, str]:
        try:
            published_database(configured)
        except (FileNotFoundError, ValueError, OSError):
            raise HTTPException(503, "Waiting for a warehouse publication") from None
        return {"status": "ok", "service": "ridequeues-api"}

    protected = [Depends(authorize)]

    @app.get("/v1/parks", dependencies=protected, tags=["Parks"])
    def parks(
        response: Response,
        continent: str | None = None,
        country: str | None = None,
        search: Annotated[str, Query(max_length=200)] = "",
    ) -> dict[str, Any]:
        return read(
            response,
            """select p.*,h.history_days,h.last_collected_at,h.rides_seen
               from dim_park p left join mart_data_health h using(park_id)
               where (? is null or p.continent=?) and (? is null or p.country=?)
               and contains(lower(p.park_name),lower(?)) order by p.park_name""",
            [continent, continent, country, country, search],
        )

    @app.get("/v1/parks/{park_id}/rides", dependencies=protected, tags=["Parks"])
    def rides(
        response: Response,
        park_id: int,
        fresh_only: bool = False,
        open_only: bool = False,
    ) -> dict[str, Any]:
        return read(
            response,
            """select * from mart_live_board where park_id=?
               and (not ? or not is_stale) and (not ? or is_open)
               order by wait_minutes desc nulls last, ride_id""",
            [park_id, fresh_only, open_only],
        )

    @app.get("/v1/parks/{park_id}/live", dependencies=protected, tags=["Parks"])
    def live_rides(response: Response, park_id: int) -> dict[str, Any]:
        payload = read(
            response,
            "select * from mart_live_board where park_id=? order by wait_minutes desc nulls last, ride_id",
            [park_id],
        )
        rows, freshest_at, live_source = read_live_raw_overlay(
            configured,
            park_id,
            payload["data"],
            payload["built_at"],
        )
        enriched, shows, used_tp = enrich_live_rides_with_themeparks(configured, park_id, rows)
        _, actual_summary = list_actual_waits(configured, park_id, limit=1)
        ride_typicals, park_context = _read_live_context(configured, park_id, enriched)
        for row in enriched:
            rid = row.get("ride_id")
            row["actual_wait_summary"] = (
                actual_summary.get(int(rid)) if isinstance(rid, int) else None
            )
            typ = ride_typicals.get(int(rid)) if isinstance(rid, int) else None
            if typ is not None:
                typ_wait, typ_days = typ
                row["typical_wait_minutes"] = typ_wait
                row["typical_days"] = typ_days
                wm = row.get("wait_minutes")
                row["typical_delta_minutes"] = (
                    int(wm) - typ_wait if isinstance(wm, int) and typ_days >= 2 else None
                )
            else:
                row["typical_wait_minutes"] = None
                row["typical_days"] = 0
                row["typical_delta_minutes"] = None
        attribution = (
            "Powered by Queue-Times.com & ThemeParks.wiki" if used_tp else payload["attribution"]
        )
        response.headers["Cache-Control"] = "private, max-age=15"
        return {
            **payload,
            "attribution": attribution,
            "live_source": live_source,
            "live_observed_at": freshest_at,
            "themeparks_enriched": used_tp,
            "park_context": park_context,
            "shows": shows,
            "count": len(enriched),
            "data": enriched,
        }

    @app.post("/v1/actual-waits", dependencies=protected, tags=["Actual Waits"])
    def create_actual_wait(submission: ActualWaitSubmission) -> dict[str, Any]:
        try:
            saved = record_actual_wait(
                configured,
                park_id=submission.park_id,
                ride_id=submission.ride_id,
                ride_name=submission.ride_name,
                entered_at=submission.entered_at,
                boarded_at=submission.boarded_at,
                actual_minutes=submission.actual_minutes,
                posted_minutes=submission.posted_minutes,
                submitted_by=submission.submitted_by,
                note=submission.note,
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        return {"status": "recorded", "data": saved}

    @app.get("/v1/parks/{park_id}/actual-waits", dependencies=protected, tags=["Actual Waits"])
    def park_actual_waits(
        park_id: int,
        ride_id: int | None = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> dict[str, Any]:
        entries, summary = list_actual_waits(configured, park_id, ride_id=ride_id, limit=limit)
        return {
            "park_id": park_id,
            "count": len(entries),
            "summary": {str(k): v for k, v in summary.items()},
            "data": entries,
        }

    @app.get("/v1/parks/{park_id}/rides/{ride_id}/today", dependencies=protected, tags=["Parks"])
    def ride_today(
        response: Response,
        park_id: int,
        ride_id: int,
        hours: Annotated[int, Query(ge=1, le=24)] = 12,
    ) -> dict[str, Any]:
        points = read_ride_today_series(configured, park_id, ride_id, hours=hours)
        if not points:
            # Fall back to the latest local day in published DuckDB when raw tail has no recent files.
            payload = read(
                response,
                """select observed_at, wait_minutes, is_open
                   from fact_wait_observation
                   where park_id=? and ride_id=?
                     and local_date=(select max(local_date) from fact_wait_observation where park_id=? and ride_id=?)
                   order by observed_at limit 200""",
                [park_id, ride_id, park_id, ride_id],
            )
            return {
                "park_id": park_id,
                "ride_id": ride_id,
                "source": "warehouse_latest_day",
                "count": payload["count"],
                "data": payload["data"],
            }
        response.headers["Cache-Control"] = "private, max-age=30"
        return {
            "park_id": park_id,
            "ride_id": ride_id,
            "source": "raw_tail",
            "count": len(points),
            "data": points,
        }

    @app.get(
        "/v1/parks/{park_id}/rides/{ride_id}/history", dependencies=protected, tags=["History"]
    )
    def ride_history(
        response: Response,
        park_id: int,
        ride_id: int,
        days: Annotated[int, Query(ge=1, le=14)] = 7,
    ) -> dict[str, Any]:
        daily_payload = read(
            response,
            """with bounds as (
                   select max(local_date) as max_d
                   from fact_wait_observation
                   where park_id=? and ride_id=?
               )
               select local_date,
                      cast(round(avg(wait_minutes) filter (where is_open and wait_minutes is not null)) as integer) as avg_wait,
                      cast(max(wait_minutes) filter (where is_open and wait_minutes is not null) as integer) as peak_wait,
                      cast(min(wait_minutes) filter (where is_open and wait_minutes is not null) as integer) as min_wait,
                      cast(count(*) filter (where is_open) as integer) as open_samples,
                      cast(count(*) as integer) as total_samples
               from fact_wait_observation, bounds
               where park_id=? and ride_id=?
                 and bounds.max_d is not null
                 and local_date >= bounds.max_d - (? - 1)
               group by local_date
               order by local_date""",
            [park_id, ride_id, park_id, ride_id, days],
        )
        hourly_payload = read(
            response,
            """with bounds as (
                   select max(local_date) as max_d
                   from fact_wait_observation
                   where park_id=? and ride_id=?
               )
               select local_date,
                      date_trunc('hour', observed_at) as observed_at,
                      cast(round(avg(wait_minutes)) as integer) as wait_minutes,
                      cast(max(wait_minutes) as integer) as peak_minutes,
                      cast(count(*) as integer) as samples
               from fact_wait_observation, bounds
               where park_id=? and ride_id=?
                 and bounds.max_d is not null
                 and local_date >= bounds.max_d - (? - 1)
                 and is_open and wait_minutes is not null
               group by local_date, date_trunc('hour', observed_at)
               order by observed_at""",
            [park_id, ride_id, park_id, ride_id, days],
        )
        response.headers["Cache-Control"] = "private, max-age=60"
        return {
            "park_id": park_id,
            "ride_id": ride_id,
            "days": days,
            "daily": daily_payload["data"],
            "hourly": hourly_payload["data"],
            "count": hourly_payload["count"],
        }

    @app.get("/v1/parks/{park_id}/daily", dependencies=protected, tags=["History"])
    def daily(
        response: Response, park_id: int, start: date | None = None, end: date | None = None
    ) -> dict[str, Any]:
        first, last = date_window(start, end)
        return read(
            response,
            "select * from mart_park_daily where park_id=? and local_date between ? and ? order by local_date",
            [park_id, first, last],
        )

    @app.get("/v1/parks/{park_id}/observations", dependencies=protected, tags=["History"])
    def observations(
        response: Response,
        park_id: int,
        start: date | None = None,
        end: date | None = None,
        ride_id: int | None = None,
        limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
        offset: Annotated[int, Query(ge=0, le=1_000_000)] = 0,
    ) -> dict[str, Any]:
        first, last = date_window(start, end)
        return read(
            response,
            """select ride_id,park_id,observed_at,source_updated_at,wait_minutes,is_open,
                      local_date,is_stale,is_outlier,poll_count,is_demo
               from fact_wait_observation where park_id=? and local_date between ? and ?
               and (? is null or ride_id=?)
               order by observed_at,ride_id,source_updated_at limit ? offset ?""",
            [park_id, first, last, ride_id, ride_id, limit, offset],
        )

    @app.get("/v1/parks/{park_id}/forecasts", dependencies=protected, tags=["Forecasts"])
    def forecasts(
        response: Response,
        park_id: int,
        ride_id: int | None = None,
        limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
    ) -> dict[str, Any]:
        return read(
            response,
            """select * from mart_forecast where park_id=? and (? is null or ride_id=?)
               order by forecast_local_date,slot_index,ride_id limit ?""",
            [park_id, ride_id, ride_id, limit],
        )

    @app.get("/v1/data-health", dependencies=protected, tags=["Health"])
    def data_health(response: Response) -> dict[str, Any]:
        return read(response, "select * from mart_data_health order by park_id")

    @app.get("/v1/parks/{park_id}/forecast-horizons", dependencies=protected, tags=["Forecasts"])
    def forecast_horizons(
        response: Response,
        park_id: int,
        ride_id: int | None = None,
        model: Literal["persistence", "seasonal", "adaptive_seasonal"] | None = None,
        limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
    ) -> dict[str, Any]:
        return read(
            response,
            """select * from mart_forecast_horizons where park_id=?
               and (? is null or ride_id=?) and (? is null or model_name=?)
               order by ride_id,horizon_minutes,model_name limit ?""",
            [park_id, ride_id, ride_id, model, model, limit],
        )

    @app.get("/v1/parks/{park_id}/forecast-evaluation", dependencies=protected, tags=["Forecasts"])
    def forecast_evaluation(
        response: Response,
        park_id: int,
        ride_id: int | None = None,
        limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
    ) -> dict[str, Any]:
        return read(
            response,
            """select * from mart_forecast_evaluation where park_id=?
               and (? is null or ride_id=?)
               order by ride_id,horizon_minutes,model_name limit ?""",
            [park_id, ride_id, ride_id, limit],
        )

    return app
