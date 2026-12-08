{{ config(tags=['history']) }}
with histogram as (
 select park_id,ride_id,wait_minutes,count(*) as reading_count
 from {{ ref('fact_wait_observation') }}
 where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision
 group by 1,2,3
)
select *,100.0*(sum(reading_count) over(partition by park_id,ride_id order by wait_minutes)
 -0.5*reading_count)/sum(reading_count) over(partition by park_id,ride_id) as historical_percentile
from histogram
