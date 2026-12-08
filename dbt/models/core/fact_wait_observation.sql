{{ config(materialized=('incremental' if var('registered_raw', false) else 'table'), incremental_strategy='append', pre_hook='{{ clear_changed_sources() }}') }}
with complete_readings as (
 select w.*,coalesce(w.source_updated_at,w.observed_at) as source_identity_at,
 w.source_updated_at is null as source_timestamp_missing from {{ ref('stg_wait_times') }} w join {{ ref('int_complete_polls') }} c using(cycle_id,park_id)
 {% if is_incremental() and var('registered_raw', false) %}
 where exists (select 1 from warehouse_dirty_sources d where w.ride_id=d.ride_id
 and (w.source_updated_at=d.source_updated_at or (w.source_updated_at is null and d.source_updated_at is null)))
 {% endif %}
), deduplicated as (
 select *, row_number() over(partition by ride_id,source_timestamp_missing,source_identity_at order by observed_at,cycle_id,park_id) as source_rank,
 count(*) over(partition by ride_id,source_timestamp_missing,source_identity_at) as poll_count,
 max(observed_at) over(partition by ride_id,source_timestamp_missing,source_identity_at) as last_observed_at,
 min(park_id) over(partition by ride_id,source_timestamp_missing,source_identity_at) <> max(park_id) over(partition by ride_id,source_timestamp_missing,source_identity_at) as park_collision,
 min(coalesce(cast(wait_minutes as varchar),'null')) over(partition by ride_id,source_timestamp_missing,source_identity_at) <> max(coalesce(cast(wait_minutes as varchar),'null')) over(partition by ride_id,source_timestamp_missing,source_identity_at)
 or min(coalesce(cast(is_open as integer),-1)) over(partition by ride_id,source_timestamp_missing,source_identity_at) <> max(coalesce(cast(is_open as integer),-1)) over(partition by ride_id,source_timestamp_missing,source_identity_at) as source_conflict
 from complete_readings
)
select md5(cast(f.ride_id as varchar)||':'||coalesce(cast(f.source_updated_at as varchar),'receipt:'||cast(f.observed_at as varchar))) as observation_key,
 d.ride_key,f.park_id,f.ride_id,f.ride_name,f.land_id,f.land_name,f.source_updated_at,f.source_identity_at,f.source_timestamp_missing,f.observed_at,f.last_observed_at,
 f.wait_minutes,f.is_open,f.poll_count,f.source_conflict,f.park_collision,f.is_stale,f.is_outlier,f.is_unknown,f.source_age_minutes,
 f.local_date,cast(f.local_time as time) as local_time,
 f.observed_at_local,
 f.day_of_week,f.hour_of_day,f.slot_index,f.is_demo
from deduplicated f left join {{ ref('dim_ride') }} d
on f.park_id=d.park_id and f.ride_id=d.ride_id and f.observed_at>=d.valid_from
and (d.valid_to is null or f.observed_at<d.valid_to) and not d.is_retired
where f.source_rank = 1
