select *,{{ minutes_between('available_at',clock_ts()) }} as issuance_age_minutes
from {{ ref('mart_weather_hourly') }}
where dataset_kind='forecast' and valid_at <= {{ clock_ts() }}
 and valid_at >= {{ add_minutes(clock_ts(),'-90') }}
qualify row_number() over(partition by park_id order by valid_at desc,available_at desc,source)=1
