with latest as (
 select * from {{ raw_table('holidays') }} where available_at <= {{ clock_ts() }}
 qualify row_number() over(partition by country_code,local_date,name,subdivisions_json order by available_at desc,observed_at desc)=1
)
select p.park_id,h.country_code,h.local_date,h.name,h.local_name,h.holiday_type,h.is_national,
 h.subdivisions_json,h.available_at,h.observed_at,h.source,h.is_demo
from latest h join {{ ref('country_codes') }} c using(country_code)
join {{ ref('dim_park') }} p on p.country=c.country
