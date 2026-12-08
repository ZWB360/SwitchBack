with summary as (
 select park_id,local_date,max(cast(r.is_demo as integer))=1 as is_demo,
 {{ percentile('p50_wait_minutes',0.5) }} as p50_wait_minutes,
 {{ percentile('p90_wait_minutes',0.9) }} as p90_wait_minutes,
 sum(case when observations>0 then 1 else 0 end) as open_ride_count,
 count(*) as tracked_ride_count,sum(observations) as observations,
 sum(estimated_downtime_minutes) as estimated_downtime_minutes
 from {{ ref('mart_ride_daily') }} r
 join {{ ref('dim_ride') }} d using(park_id,ride_id)
 where d.is_current and d.include_in_comparison
 group by 1,2
), crowd as (
 select r.park_id,r.local_date,
 avg(p.historical_percentile) as crowd_index,avg(r.avg_wait_minutes) as avg_wait_minutes,
 count(r.avg_wait_minutes)*1.0/nullif((select count(*) from {{ ref('int_comparison_basket') }} b2 where b2.park_id=r.park_id),0) as basket_coverage
 from {{ ref('mart_ride_daily') }} r join {{ ref('int_comparison_basket') }} b using(park_id,ride_id)
 left join {{ ref('int_ride_daily_percentiles') }} p using(park_id,ride_id,local_date)
 group by 1,2
), hours as (
 select park_id,local_date,min(park_open_local) as park_open_local,max(park_close_local) as park_close_local,
 sum(operating_minutes) as operating_minutes,count(*) as inferred_sessions
 from {{ ref('int_park_sessions') }} group by 1,2
)
select s.*,c.avg_wait_minutes,c.crowd_index,c.basket_coverage,h.park_open_local,h.park_close_local,h.operating_minutes,h.inferred_sessions,
 s.tracked_ride_count as rides_reporting
from summary s left join crowd c using(park_id,local_date) left join hours h using(park_id,local_date)
