{{ config(tags=['history']) }}
with limits as (select park_id,max(local_date) as final_date from {{ ref('int_forecast_training') }} group by 1)
select t.park_id,t.ride_id,t.local_date,t.slot_index,t.observed_wait_minutes,
 avg(h.observed_wait_minutes) as predicted_wait_minutes,
 {{ percentile('h.observed_wait_minutes',0.1) }} as lower_wait_minutes,
 {{ percentile('h.observed_wait_minutes',0.9) }} as upper_wait_minutes,count(*) as training_days,
 max(h.local_date) as latest_training_date
from {{ ref('int_forecast_training') }} t join limits l using(park_id)
join {{ ref('int_forecast_training') }} h on t.park_id=h.park_id and t.ride_id=h.ride_id
and t.day_of_week=h.day_of_week and t.slot_index=h.slot_index
and h.local_date<t.local_date and h.local_date>={{ add_days('t.local_date','-56') }}
where t.local_date>={{ add_days('l.final_date','-6') }}
group by 1,2,3,4,5 having count(*)>=2
