with marked as (
 select *,case when estimated_downtime_minutes > 0 and
 lag(case when estimated_downtime_minutes>0 then next_observed_at end)
 over(partition by park_id,ride_id,local_date order by observed_at) = observed_at then 0 else 1 end as new_episode
 from {{ ref('int_ride_intervals') }}
), grouped as (
 select *,sum(new_episode) over(partition by park_id,ride_id,local_date order by observed_at) as episode_id from marked
)
select park_id,ride_id,local_date,min(observed_at) as started_at,max(next_observed_at) as ended_at,
 sum(estimated_downtime_minutes) as estimated_downtime_minutes,count(*) as observations
from grouped where estimated_downtime_minutes>0 group by 1,2,3,episode_id
