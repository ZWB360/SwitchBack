with numbers as ({{ number_series(36525) }}), dates as (
 select cast({{ add_days("cast('2000-01-01' as date)", 'n') }} as date) as date_day from numbers
)
select date_day, extract(year from date_day) as year,extract(month from date_day) as month,
 extract(day from date_day) as day,cast({{ iso_weekday('date_day') }} as integer) as day_of_week,
 {{ iso_weekday('date_day') }} in (6,7) as is_weekend
from dates
