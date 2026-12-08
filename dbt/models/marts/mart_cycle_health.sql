with events as (
 select *,min(observed_at) over(partition by cycle_id) as started_at
 from {{ raw_table('cycle_log') }}
 qualify row_number() over(partition by cycle_id order by observed_at desc,event desc)=1
)
select cycle_id,event,status,started_at,observed_at as last_heartbeat_at,
 case when event='cycle_finished' then observed_at end as completed_at,
 expected_parks,attempted_parks,successful_parks,failed_parks,active_park_id,
 greatest(0,expected_parks-attempted_parks) as unattempted_parks,
 {{ minutes_between('observed_at',clock_ts()) }} as heartbeat_age_minutes,is_demo
from events
