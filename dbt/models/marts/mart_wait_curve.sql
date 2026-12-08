{{ config(tags=['history']) }}
with daily_slots as (
 select park_id,ride_id,local_date,day_of_week,slot_index,avg(wait_minutes) as wait_minutes
 from {{ ref('fact_wait_observation') }}
 where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision group by 1,2,3,4,5
)
select park_id,ride_id,day_of_week,slot_index,{{ slot_label('slot_index') }} as slot_time,
 avg(wait_minutes) as avg_wait_minutes,{{ percentile('wait_minutes',0.5) }} as p50_wait_minutes,
 {{ percentile('wait_minutes',0.9) }} as p90_wait_minutes,count(*) as support_count
from daily_slots group by 1,2,3,4
