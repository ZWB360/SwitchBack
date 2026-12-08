{{ config(tags=['history']) }}
select f.park_id,f.day_of_week,f.hour_of_day,avg(f.wait_minutes) as avg_wait_minutes,count(*) as observations
from {{ ref('fact_wait_observation') }} f
join {{ ref('dim_ride') }} d on f.park_id=d.park_id and f.ride_id=d.ride_id and d.is_current
where f.is_open and not f.is_stale and not f.is_outlier and not f.is_unknown and not f.source_conflict and not f.park_collision and d.include_in_comparison
group by 1,2,3
