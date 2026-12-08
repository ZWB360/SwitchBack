{{ config(tags=['history']) }}
with bucketed as (
 select park_id,ride_id,cast(floor(wait_minutes/15)*15 as integer) as wait_bucket_start
 from {{ ref('fact_wait_observation') }}
 where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision
)
select park_id,ride_id,wait_bucket_start,
 cast(wait_bucket_start as varchar)||'-'||cast(wait_bucket_start+14 as varchar)||' min' as wait_bucket,
 count(*) as observations
from bucketed group by 1,2,3
