with waits as (
 select park_id,ride_id,local_date,is_demo,avg(wait_minutes) as avg_wait_minutes,
 {{ percentile('wait_minutes',0.5) }} as p50_wait_minutes,
 {{ percentile('wait_minutes',0.9) }} as p90_wait_minutes,max(wait_minutes) as max_wait_minutes,count(*) as observations
 from {{ ref('fact_wait_observation') }}
 where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision
 group by 1,2,3,4
), ranked_waits as (
 select *,row_number() over(partition by park_id,ride_id,local_date order by observed_at) as opening_rank,
 row_number() over(partition by park_id,ride_id,local_date order by observed_at desc) as closing_rank,
 row_number() over(partition by park_id,ride_id,local_date order by abs(extract(hour from local_time)*60+extract(minute from local_time)-720),observed_at) as midday_rank
 from {{ ref('fact_wait_observation') }} where is_open and not is_stale and not is_outlier and not is_unknown and not source_conflict and not park_collision
), landmarks as (
 select park_id,ride_id,local_date,min(local_time) as ride_open_local,max(local_time) as ride_close_local,
 max(case when opening_rank=1 then wait_minutes end) as wait_at_open,
 max(case when closing_rank=1 then wait_minutes end) as wait_at_close,
 max(case when midday_rank=1 and hour_of_day between 11 and 12 then wait_minutes end) as wait_at_midday
 from ranked_waits group by 1,2,3
), durations as (
 select park_id,ride_id,local_date,is_demo,sum(open_minutes) as open_minutes,
 sum(estimated_downtime_minutes) as estimated_downtime_minutes,
 max(cast(seasonally_closed as integer))=1 as seasonally_closed,
 sum(case when is_gap and park_is_open then {{ minutes_between('observed_at','next_observed_at') }} else 0 end) as data_gap_minutes
 from {{ ref('int_ride_intervals') }} group by 1,2,3,4
)
select coalesce(w.park_id,d.park_id) as park_id,coalesce(w.ride_id,d.ride_id) as ride_id,
 coalesce(w.local_date,d.local_date) as local_date,coalesce(w.is_demo,d.is_demo) as is_demo,
 w.avg_wait_minutes,w.p50_wait_minutes,w.p90_wait_minutes,w.max_wait_minutes,
 coalesce(w.observations,0) as observations,coalesce(d.open_minutes,0) as open_minutes,
 coalesce(d.estimated_downtime_minutes,0) as estimated_downtime_minutes,
 100.0*d.open_minutes/nullif(d.open_minutes+d.estimated_downtime_minutes,0) as availability_pct,
 coalesce(d.seasonally_closed,false) as seasonally_closed,
 coalesce(d.open_minutes,0)+coalesce(d.estimated_downtime_minutes,0) as operating_minutes,
 coalesce(d.data_gap_minutes,0) as data_gap_minutes,l.ride_open_local,l.ride_close_local,l.wait_at_open,l.wait_at_midday,l.wait_at_close
from waits w full outer join durations d on w.park_id=d.park_id and w.ride_id=d.ride_id and w.local_date=d.local_date
left join landmarks l on coalesce(w.park_id,d.park_id)=l.park_id and coalesce(w.ride_id,d.ride_id)=l.ride_id and coalesce(w.local_date,d.local_date)=l.local_date
