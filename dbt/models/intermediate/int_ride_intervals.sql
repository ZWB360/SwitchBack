with lead_rows as (
 select w.*, p.park_is_open,
 max(case when w.is_open and not w.is_stale and not w.is_outlier and not w.is_unknown then 1 else 0 end)
 over(partition by w.park_id,w.ride_id,w.local_date) = 0
 and max(case when not w.is_unknown then 1 else 0 end) over(partition by w.park_id,w.ride_id,w.local_date)=1 as seasonally_closed,
 lead(w.observed_at) over(partition by w.park_id,w.ride_id order by w.observed_at) as next_observed_at,
 lead(w.local_date) over(partition by w.park_id,w.ride_id order by w.observed_at) as next_local_date,
 lead(p.park_is_open) over(partition by w.park_id,w.ride_id order by w.observed_at) as next_park_is_open
 from {{ ref('stg_wait_times') }} w join {{ ref('int_park_polls') }} p using(cycle_id,park_id)
), measured as (
 select *, {{ minutes_between('observed_at','next_observed_at') }} as elapsed_minutes from lead_rows
), intervals as (
 select *, coalesce(elapsed_minutes > {{ var('gap_threshold_minutes') }},false) as is_gap,
 case when elapsed_minutes <= {{ var('gap_threshold_minutes') }} and local_date=next_local_date
 and not is_stale and not is_outlier and not is_unknown and park_is_open and next_park_is_open
 then greatest(0,elapsed_minutes) else 0 end as interval_minutes
 from measured
)
select park_id,ride_id,ride_name,observed_at,next_observed_at,local_date,cast(local_time as time) as local_time,is_open,park_is_open,seasonally_closed,
 interval_minutes,case when is_open then interval_minutes else 0 end as open_minutes,
 case when not is_open and not seasonally_closed then interval_minutes else 0 end as estimated_downtime_minutes,
 is_gap,is_demo
from intervals
