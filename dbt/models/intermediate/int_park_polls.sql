with polls as (
 select w.park_id,w.cycle_id,w.observed_at,w.local_date,w.is_demo,
 count(*) as rides_seen,
 sum(case when not w.is_unknown then 1 else 0 end) as known_rides,
 sum(case when w.is_open and not w.is_stale and not w.is_outlier and not w.is_unknown then 1 else 0 end) as open_rides
 from {{ ref('stg_wait_times') }} w join {{ ref('int_complete_polls') }} c using(cycle_id,park_id)
 left join {{ ref('int_ride_curation') }} o on w.park_id=o.park_id and w.ride_id=o.ride_id
 where coalesce(o.include_in_comparison,true)
 group by 1,2,3,4,5
)
select *, open_rides * 1.0 / nullif(known_rides,0) >= {{ var('park_open_threshold') }} as park_is_open,
 lead(observed_at) over(partition by park_id order by observed_at) as next_poll_at,
 {{ minutes_between('observed_at', 'lead(observed_at) over(partition by park_id order by observed_at)') }} as gap_minutes
from polls
