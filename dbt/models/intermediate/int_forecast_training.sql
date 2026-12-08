{{ config(tags=['history']) }}
select park_id,ride_id,local_date,day_of_week,slot_index,avg(wait_minutes) as observed_wait_minutes,
 max(observed_at) as latest_observed_at
from {{ ref('fact_wait_observation') }}
where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision
group by 1,2,3,4,5
