{{ config(severity='error') }}
select park_id,'Weather has future information availability' as failure_reason
from {{ ref('mart_weather_hourly') }} where available_at > {{ clock_ts() }}
union all
select park_id,'Planner schedule has invalid endpoints' as failure_reason
from {{ ref('mart_operating_hours') }} where usable_for_planning and (local_date is null or opens_at is null or closes_at<=opens_at or not verified or not interval_valid or not is_fresh)
