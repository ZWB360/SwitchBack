with latest as (
 select * from {{ raw_table('weather') }}
 where available_at <= {{ clock_ts() }}
 qualify row_number() over(partition by park_id,valid_at,dataset_kind,source order by available_at desc,observed_at desc)=1
), localized as (
 select w.*,{{ local_ts('w.valid_at','p.timezone') }} as local_civil
 from latest w join {{ ref('dim_park') }} p using(park_id)
)
select park_id,valid_at,observed_at,available_at,source,dataset_kind,
 temperature_c,precipitation_mm,wind_speed_kph,weather_code,lat,lon,is_demo,
 cast(local_civil as date) as local_date,cast(local_civil as time) as local_time
from localized
