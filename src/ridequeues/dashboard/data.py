"""Small, parameterized SQL interface to immutable warehouse publications.

Aggregation happens in DuckDB, never in the Streamlit render loop. Every request
opens a short-lived read-only connection, so the ETL writer is never blocked by a
browser session. The cache includes the publication path and modification time.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import streamlit as st


@st.cache_data(ttl=60, max_entries=256, show_spinner=False)
def query(database: str, version: int, sql: str, params: tuple[Any, ...] = ()) -> pd.DataFrame:
    """Execute application-owned SQL; ``version`` intentionally invalidates cache."""
    del version
    with duckdb.connect(database, read_only=True) as connection:
        # DuckDB otherwise inherits the host's timezone for TIMESTAMPTZ display
        # and time bucketing. UTC is the application contract for receipt times.
        connection.execute("SET TimeZone = 'UTC'")
        return connection.execute(sql, list(params)).fetchdf()


class DashboardData:
    def __init__(self, database: Path) -> None:
        self.database = str(database.resolve())
        self.version = database.stat().st_mtime_ns

    def read(self, sql: str, *params: Any) -> pd.DataFrame:
        return query(self.database, self.version, sql, tuple(params))

    def has_table(self, name: str) -> bool:
        return bool(
            self.read(
                "select count(*) as n from information_schema.tables where table_schema = 'main' and table_name = ?",
                name,
            ).iloc[0]["n"]
        )

    def publication(self) -> pd.DataFrame:
        return self.read("select * from warehouse_metadata")

    def watch_observations(self, park_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select park_id,ride_id,ride_name,is_open,wait_minutes,source_updated_at,observed_at,
                is_stale or (not is_demo and date_diff('minute',observed_at,current_timestamp)>30) as is_stale,
                is_outlier from mart_live_board where park_id in (select unnest(?::BIGINT[]))
        """,
            park_ids,
        )

    def forecast_models(self, park_id: int, ride_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select f.*,r.ride_name from mart_forecast_horizons f
            join mart_live_board r using(park_id,ride_id)
            where f.park_id=? and (?::BIGINT[]=[] or f.ride_id in(select unnest(?::BIGINT[])))
            order by r.ride_name,horizon_minutes,model_name
        """,
            park_id,
            ride_ids,
            ride_ids,
        )

    def forecast_evaluation(self, park_id: int, ride_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select e.*,r.ride_name from mart_forecast_evaluation e
            join mart_live_board r using(park_id,ride_id)
            where e.park_id=? and (?::BIGINT[]=[] or e.ride_id in(select unnest(?::BIGINT[])))
            order by r.ride_name,horizon_minutes,mae_minutes
        """,
            park_id,
            ride_ids,
            ride_ids,
        )

    def forecast_evaluation_summary(self, park_id: int, ride_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select model_name,horizon_minutes,sum(test_points) as test_points,
                count(distinct ride_id) as evaluated_rides,
                sum(mae_minutes*test_points)/nullif(sum(test_points),0) as mae_minutes,
                sum(bias_minutes*test_points)/nullif(sum(test_points),0) as bias_minutes,
                sum(interval_points) as interval_points,
                sum(coverage_pct*interval_points)/nullif(sum(interval_points),0) as coverage_pct
            from mart_forecast_evaluation where park_id=?
                and (?::BIGINT[]=[] or ride_id in(select unnest(?::BIGINT[])))
            group by model_name,horizon_minutes order by horizon_minutes,mae_minutes
        """,
            park_id,
            ride_ids,
            ride_ids,
        )

    def parks(self) -> pd.DataFrame:
        return self.read("""
            select p.*, h.history_days, h.last_collected_at,
                   h.rides_seen, h.is_demo as health_is_demo
            from dim_park p join mart_data_health h using (park_id)
            order by park_name
        """)

    def forecast_paired_summary(self, park_id: int, ride_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select model_name,horizon_minutes,sum(comparison_points) as comparison_points,
                sum(model_mae_minutes*comparison_points)/nullif(sum(comparison_points),0) as model_mae_minutes,
                sum(persistence_mae_minutes*comparison_points)/nullif(sum(comparison_points),0) as persistence_mae_minutes,
                100*(1-sum(model_mae_minutes*comparison_points)/nullif(sum(persistence_mae_minutes*comparison_points),0)) as skill_vs_persistence_pct
            from mart_forecast_comparison where park_id=?
                and (?::BIGINT[]=[] or ride_id in(select unnest(?::BIGINT[])))
            group by model_name,horizon_minutes order by horizon_minutes,model_name
            """,
            park_id,
            ride_ids,
            ride_ids,
        )

    def bounds(self, park_id: int) -> pd.DataFrame:
        return self.read(
            """
            select min(local_date) as first_date, max(local_date) as last_date
            from mart_park_daily where park_id = ?
        """,
            park_id,
        )

    def rides(self, park_id: int) -> pd.DataFrame:
        return self.read(
            """
            select ride_id, ride_name, land_name, ride_type, include_in_comparison
            from mart_live_board where park_id = ? order by ride_name
        """,
            park_id,
        )

    def featured_rides(self, park_id: int, count: int) -> pd.DataFrame:
        return self.read(
            """
            select d.ride_id, avg(d.avg_wait_minutes) as historical_avg_wait
            from mart_ride_daily d join mart_live_board r using (park_id, ride_id)
            where d.park_id = ? and r.include_in_comparison
            group by d.ride_id having count(d.avg_wait_minutes) > 0
            order by historical_avg_wait desc, d.ride_id limit ?
        """,
            park_id,
            count,
        )

    def overview(self, park_id: int) -> pd.DataFrame:
        return self.read(
            """
            select count(*) as tracked,
                count(*) filter (where is_open and wait_minutes is not null) as open_rides,
                count(*) filter (where not is_open and wait_minutes is not null) as closed_rides,
                count(*) filter (where is_open is null or wait_minutes is null) as unknown_rides,
                count(*) filter (where is_stale) as stale_rides,
                round(avg(wait_minutes) filter
                    (where is_open and not is_stale and not is_outlier and include_in_comparison), 1) as avg_wait,
                quantile_cont(wait_minutes, .9) filter
                    (where is_open and not is_stale and not is_outlier and include_in_comparison) as p90_wait,
                min(wait_minutes) filter
                    (where is_open and not is_stale and not is_outlier and include_in_comparison) as shortest_wait,
                max(observed_at) as observed_at, max(source_updated_at) as source_updated_at
            from mart_live_board where park_id = ?
        """,
            park_id,
        )

    def board(
        self,
        park_id: int,
        status: str = "All statuses",
        fresh_only: bool = False,
        attractions_only: bool = False,
        search: str = "",
        sort: str = "Longest waits",
    ) -> pd.DataFrame:
        return self.read(
            """
            select ride_id, ride_name, coalesce(land_name, 'Park-wide') as land_name,
                case when is_stale then 'Stale · ' else '' end ||
                case when is_open and wait_minutes is null then 'Open · wait unavailable'
                     when is_open then 'Open' when is_open is false then 'Closed' else 'Unknown' end as status,
                case when is_open then wait_minutes end as wait_minutes,
                wait_change_15m, predicted_wait_30m, prediction_support,
                prediction_lower, prediction_upper, ride_type,
                source_updated_at, observed_at, source_age_minutes,
                is_stale, is_outlier, include_in_comparison
            from mart_live_board
            where park_id = ?
              and (? = 'All statuses' or (? = 'Open' and is_open) or (? = 'Closed' and not is_open) or (? = 'Unknown' and is_open is null))
              and (not ? or not is_stale)
              and (not ? or include_in_comparison)
              and contains(lower(ride_name), lower(?))
            order by is_stale, not is_open,
                case when ? = 'Longest waits' then wait_minutes end desc nulls last,
                case when ? = 'Shortest waits' then wait_minutes end asc nulls last,
                ride_name
        """,
            park_id,
            status,
            status,
            status,
            status,
            fresh_only,
            attractions_only,
            search,
            sort,
            sort,
        )

    def daily(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select * from mart_park_daily
            where park_id = ? and local_date between ? and ? order by local_date
        """,
            park_id,
            start,
            end,
        )

    def daily_insights(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select count(*) as days, round(avg(avg_wait_minutes), 1) as avg_wait,
                round(avg(crowd_index), 1) as crowd_index,
                round(avg(basket_coverage) * 100, 1) as basket_coverage_pct,
                sum(observations) as observations,
                arg_min(local_date, avg_wait_minutes) as quietest_date,
                min(avg_wait_minutes) as quietest_wait
            from mart_park_daily where park_id = ? and local_date between ? and ?
        """,
            park_id,
            start,
            end,
        )

    def ride_daily(self, park_id: int, ride_ids: list[int], start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select d.*, r.ride_name from mart_ride_daily d
            join mart_live_board r using (park_id, ride_id)
            where d.park_id = ? and d.ride_id in (select unnest(?::BIGINT[]))
                and d.local_date between ? and ? order by d.local_date, r.ride_name
        """,
            park_id,
            ride_ids,
            start,
            end,
        )

    def timeline(self, park_id: int, ride_ids: list[int], start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select ride_id, ride_name, date_trunc('hour', observed_at) as observed_hour,
                round(avg(wait_minutes) filter (where is_open and not is_stale and not is_outlier and not source_conflict and not park_collision), 1) as avg_wait_minutes,
                count(*) as observations
            from fact_wait_observation
            where park_id = ? and ride_id in (select unnest(?::BIGINT[]))
                and local_date between ? and ?
            group by ride_id, ride_name, observed_hour order by observed_hour
        """,
            park_id,
            ride_ids,
            start,
            end,
        )

    def curve(self, park_id: int, ride_ids: list[int], weekday: int) -> pd.DataFrame:
        return self.read(
            """
            select c.*, r.ride_name from mart_wait_curve c
            join mart_live_board r using (park_id, ride_id)
            where c.park_id = ? and c.ride_id in (select unnest(?::BIGINT[]))
                and day_of_week = ? order by slot_index, ride_name
        """,
            park_id,
            ride_ids,
            weekday,
        )

    def histogram(self, park_id: int, ride_ids: list[int]) -> pd.DataFrame:
        return self.read(
            """
            select h.*, r.ride_name from mart_wait_histogram h
            join mart_live_board r using (park_id, ride_id)
            where h.park_id = ? and h.ride_id in (select unnest(?::BIGINT[]))
            order by wait_bucket_start, ride_name
        """,
            park_id,
            ride_ids,
        )

    def heatmap(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select day_of_week, hour_of_day, round(avg(f.wait_minutes), 1) as avg_wait_minutes,
                count(*) as observations
            from fact_wait_observation f
            join mart_live_board r using (park_id, ride_id)
            where f.park_id = ? and f.local_date between ? and ?
                and f.is_open and not f.is_stale and not f.is_outlier and not f.source_conflict and not f.park_collision and r.include_in_comparison
            group by day_of_week, hour_of_day order by day_of_week, hour_of_day
        """,
            park_id,
            start,
            end,
        )

    def pattern_insights(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            with hours as (
                select f.day_of_week, f.hour_of_day, avg(f.wait_minutes) as avg_wait,
                    count(*) as observations
                from fact_wait_observation f join mart_live_board r using (park_id, ride_id)
                where f.park_id = ? and f.local_date between ? and ?
                    and f.is_open and not f.is_stale and not f.is_outlier and not f.source_conflict and not f.park_collision and r.include_in_comparison
                group by f.day_of_week, f.hour_of_day
            ) select * from hours where observations >= 10 order by avg_wait limit 3
        """,
            park_id,
            start,
            end,
        )

    def day_profile(self, park_id: int, selected_date: date) -> pd.DataFrame:
        return self.read(
            """
            select p.*, d.ride_name from mart_day_profile p
            join dim_ride d using (park_id, ride_id)
            where p.park_id = ? and p.local_date = ? and d.is_current
            order by d.ride_name, p.slot_index
        """,
            park_id,
            selected_date,
        )

    def downtime(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select d.ride_id, r.ride_name, round(sum(d.estimated_downtime_minutes), 0) as downtime_minutes,
                round(sum(d.open_minutes), 0) as open_minutes,
                round(100.0 * sum(d.open_minutes) /
                    nullif(sum(d.open_minutes + d.estimated_downtime_minutes), 0), 1) as availability_pct,
                sum(d.observations) as observations,
                bool_and(d.seasonally_closed) as seasonally_closed
            from mart_ride_daily d join mart_live_board r using (park_id, ride_id)
            where d.park_id = ? and d.local_date between ? and ?
            group by d.ride_id, r.ride_name order by downtime_minutes desc, ride_name
        """,
            park_id,
            start,
            end,
        )

    def downtime_totals(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select round(sum(estimated_downtime_minutes) / 60.0, 1) as downtime_hours,
                round(100.0 * sum(open_minutes) /
                    nullif(sum(open_minutes + estimated_downtime_minutes), 0), 1) as availability_pct,
                count(distinct ride_id) filter (where estimated_downtime_minutes > 0) as impacted_rides
            from mart_ride_daily where park_id = ? and local_date between ? and ?
        """,
            park_id,
            start,
            end,
        )

    def episodes(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select r.ride_name, e.started_at, e.ended_at, e.estimated_downtime_minutes, e.observations
            from mart_downtime_episodes e join mart_live_board r using (park_id, ride_id)
            where e.park_id = ? and e.local_date between ? and ?
            order by e.started_at desc limit 500
        """,
            park_id,
            start,
            end,
        )

    def compare(self, park_ids: list[int], start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select p.park_name, d.* from mart_park_daily d join dim_park p using (park_id)
            where d.park_id in (select unnest(?::BIGINT[])) and local_date between ? and ?
            order by local_date, park_name
        """,
            park_ids,
            start,
            end,
        )

    def compare_summary(self, park_ids: list[int], start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select p.park_name, p.country, count(*) as history_days,
                round(avg(d.avg_wait_minutes), 1) as avg_wait_minutes,
                round(avg(d.crowd_index), 1) as crowd_index,
                round(avg(d.basket_coverage) * 100, 1) as basket_coverage_pct,
                sum(d.observations) as observations
            from mart_park_daily d join dim_park p using (park_id)
            where d.park_id in (select unnest(?::BIGINT[])) and local_date between ? and ?
            group by p.park_name, p.country order by crowd_index
        """,
            park_ids,
            start,
            end,
        )

    def forecast_dates(self, park_id: int) -> pd.DataFrame:
        return self.read(
            """
            select distinct forecast_local_date from mart_forecast where park_id = ?
            order by forecast_local_date
        """,
            park_id,
        )

    def forecast(
        self,
        park_id: int,
        ride_ids: list[int],
        visit_date: date,
        first_hour: int = 0,
        last_hour: int = 24,
        min_support: int = 1,
    ) -> pd.DataFrame:
        return self.read(
            """
            select f.*, r.ride_name from mart_forecast f
            join mart_live_board r using (park_id, ride_id)
            where f.park_id = ? and f.ride_id in (select unnest(?::BIGINT[]))
                and forecast_local_date = ? and slot_index >= ? and slot_index < ?
                and support_count >= ?
            order by slot_index, ride_name
        """,
            park_id,
            ride_ids,
            visit_date,
            first_hour * 4,
            last_hour * 4,
            min_support,
        )

    def best_windows(
        self,
        park_id: int,
        ride_ids: list[int],
        visit_date: date,
        first_hour: int,
        last_hour: int,
        min_support: int,
    ) -> pd.DataFrame:
        return self.read(
            """
            with ranked as (
                select f.*, r.ride_name,
                    row_number() over (partition by f.ride_id
                        order by predicted_wait_minutes, support_count desc, slot_index) as rank
                from mart_forecast f join mart_live_board r using (park_id, ride_id)
                where f.park_id = ? and f.ride_id in (select unnest(?::BIGINT[]))
                    and forecast_local_date = ? and slot_index >= ? and slot_index < ?
                    and support_count >= ?
            ) select ride_name, slot_time as suggested_time, predicted_wait_minutes,
                lower_wait_minutes, upper_wait_minutes, support_count, confidence_label
            from ranked where rank = 1 order by suggested_time, ride_name
        """,
            park_id,
            ride_ids,
            visit_date,
            first_hour * 4,
            last_hour * 4,
            min_support,
        )

    def backtest(self, park_id: int, ride_ids: list[int] | None = None) -> pd.DataFrame:
        return self.read(
            """
            select b.*, r.ride_name from mart_backtest b
            join mart_live_board r using (park_id, ride_id)
            where b.park_id = ? and (?::BIGINT[] is null or b.ride_id in (select unnest(?::BIGINT[])))
            order by test_points desc, ride_name
        """,
            park_id,
            ride_ids,
            ride_ids,
        )

    def health(self) -> pd.DataFrame:
        return self.read("""
            select p.park_name, h.*,
                greatest(0, date_diff('minute', h.last_collected_at, current_timestamp)) as age_now_minutes
            from mart_data_health h join dim_park p using (park_id) order by park_name
        """)

    def records(
        self,
        park_id: int,
        ride_ids: list[int],
        start: date,
        end: date,
        include_stale: bool,
        include_outliers: bool,
        limit: int,
    ) -> pd.DataFrame:
        return self.read(
            """
            select observation_key, park_id, ride_id, ride_name, land_name,
                local_date, local_time, observed_at_local, observed_at, source_updated_at,
                is_open, wait_minutes, is_stale, is_outlier, source_conflict, park_collision, poll_count, is_demo
            from fact_wait_observation
            where park_id = ? and local_date between ? and ?
                and (?::BIGINT[] = [] or ride_id in (select unnest(?::BIGINT[])))
                and (? or not is_stale) and (? or not is_outlier)
            order by observed_at desc, ride_id limit ?
        """,
            park_id,
            start,
            end,
            ride_ids,
            ride_ids,
            include_stale,
            include_outliers,
            limit,
        )

    def record_summary(self, park_id: int, start: date, end: date) -> pd.DataFrame:
        return self.read(
            """
            select count(*) as observations, count(distinct ride_id) as rides,
                count(*) filter (where is_stale) as stale_rows,
                count(*) filter (where is_outlier) as outlier_rows,
                count(*) filter (where source_conflict) as source_conflicts,
                sum(poll_count) - count(*) as collapsed_polls
            from fact_wait_observation where park_id = ? and local_date between ? and ?
        """,
            park_id,
            start,
            end,
        )
