{{ config(tags=['history']) }}
with history as (
 select park_id,count(distinct local_date) as history_days from {{ ref('mart_ride_daily') }} group by 1
), eligible as (
 select f.park_id,f.ride_id,count(distinct f.local_date) as observed_days
 from {{ ref('stg_wait_times') }} f
 join {{ ref('dim_ride') }} d on f.park_id=d.park_id and f.ride_id=d.ride_id and d.is_current
 where d.include_in_comparison
 group by 1,2
)
select e.*, h.history_days, e.observed_days*1.0/h.history_days as history_coverage
from eligible e join history h using(park_id)
where e.observed_days = h.history_days
