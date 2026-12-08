{{ config(materialized=('incremental' if var('registered_raw', false) else 'table'), unique_key=['cycle_id','park_id','ride_id'], incremental_strategy='delete+insert') }}
with ranked as (
 select *, row_number() over (partition by cycle_id, park_id, ride_id order by observed_at, source_updated_at desc, ride_name) as row_rank,
 count(*) over (partition by cycle_id, park_id, ride_id) as raw_row_count
 from {{ raw_table('wait_times') }} w
 {% if is_incremental() and var('registered_raw', false) %}
 where exists (select 1 from warehouse_dirty_polls p where w.park_id=p.park_id and w.cycle_id=p.cycle_id)
 {% endif %}
), localized as (
 select w.cycle_id, w.park_id, w.ride_id, w.ride_name, w.land_id, w.land_name,
 w.observed_at, w.source_updated_at, w.wait_minutes, w.is_open, w.is_demo, w.raw_row_count,
 {{ local_ts('w.observed_at', "coalesce(p.timezone, 'UTC')") }} as local_time,
 {{ minutes_between('w.source_updated_at', 'w.observed_at') }} as source_age_minutes
 from ranked w left join {{ ref('stg_parks') }} p using(park_id) where row_rank = 1
)
select cycle_id,park_id,ride_id,ride_name,land_id,land_name,observed_at,source_updated_at,
       wait_minutes,is_open,is_demo,raw_row_count,source_age_minutes,
       cast(local_time as time) as local_time,{{ local_iso8601('observed_at','local_time') }} as observed_at_local,
       cast(local_time as date) as local_date,
       cast({{ iso_weekday('local_time') }} as integer) as day_of_week,
       cast(extract(hour from local_time) as integer) as hour_of_day,
       cast(extract(hour from local_time) * 4 + floor(extract(minute from local_time) / 15) as integer) as slot_index,
       coalesce(source_age_minutes > {{ var('stale_after_minutes') }} or source_age_minutes < -5, true) as is_stale,
       coalesce(wait_minutes < 0 or wait_minutes > {{ var('max_wait_minutes') }}, false) as is_outlier,
       wait_minutes is null or is_open is null or source_updated_at is null as is_unknown
from localized
