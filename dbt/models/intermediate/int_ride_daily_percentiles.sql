select f.park_id,f.ride_id,f.local_date,avg(d.historical_percentile) as historical_percentile
from {{ ref('fact_wait_observation') }} f
join {{ ref('int_ride_wait_distribution') }} d using(park_id,ride_id,wait_minutes)
where f.is_open and not f.is_stale and not f.is_outlier and not f.is_unknown and not f.source_conflict and not f.park_collision
group by 1,2,3
