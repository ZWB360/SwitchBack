{{ config(tags=['history']) }}
select park_id,ride_id,count(distinct local_date) as test_days,count(*) as test_points,
 avg(abs(predicted_wait_minutes-observed_wait_minutes)) as mae_minutes,
 avg(predicted_wait_minutes-observed_wait_minutes) as bias_minutes,
 100.0*avg(case when observed_wait_minutes between lower_wait_minutes and upper_wait_minutes then 1 else 0 end) as coverage_pct,
 'Trailing 8-week weekday / quarter-hour mean' as baseline_name,
 max(latest_training_date-local_date) as max_training_date_offset
from {{ ref('int_backtest_predictions') }} group by 1,2
