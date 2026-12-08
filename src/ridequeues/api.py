"""Bounded, read-only HTTP API over immutable warehouse publications."""

from __future__ import annotations

import hmac
import math
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Annotated, Any, Literal

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query, Response, Security
from fastapi.security import APIKeyHeader

from ridequeues.config import Settings
from ridequeues.warehouse import published_database


def _safe_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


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
