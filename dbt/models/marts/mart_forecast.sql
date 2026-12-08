{{ config(tags=['history']) }}
with latest as (
 select p.park_id,cast({{ local_ts(clock_ts(), 'p.timezone') }} as date) as as_of_date
 from {{ ref('dim_park') }} p
), offsets as ({{ number_series(7) }}), targets as (
 select l.park_id,l.as_of_date,cast({{ add_days('l.as_of_date', 'o.n') }} as date) as forecast_local_date
 from latest l cross join offsets o
), predictions as (
 select t.park_id,f.ride_id,t.forecast_local_date,f.day_of_week,f.slot_index,
 {{ within_sample('avg(f.observed_wait_minutes)', 'f.observed_wait_minutes') }} as predicted_wait_minutes,
 {{ within_sample(percentile('f.observed_wait_minutes',0.1), 'f.observed_wait_minutes') }} as lower_wait_minutes,
 {{ within_sample(percentile('f.observed_wait_minutes',0.9), 'f.observed_wait_minutes') }} as upper_wait_minutes,count(*) as support_count,
 max(f.latest_observed_at) as training_latest_at
 from targets t join {{ ref('int_forecast_training') }} f
 on t.park_id=f.park_id and {{ iso_weekday('t.forecast_local_date') }}=f.day_of_week
 and f.local_date < t.as_of_date and f.local_date >= {{ add_days('t.as_of_date', '-' ~ var('forecast_training_days',56)) }}
 group by 1,2,3,4,5 having count(*) >= {{ var('forecast_min_days',3) }}
)
select *,{{ slot_label('slot_index') }} as slot_time,
 case when support_count>=6 then 'Moderate support' else 'Limited support' end as confidence_label
from predictions
