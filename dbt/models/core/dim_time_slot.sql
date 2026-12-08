with numbers as ({{ number_series(96) }})
select cast(n as integer) as slot_index,{{ slot_label('n') }} as slot_time,
 cast(floor(n/4) as integer) as hour_of_day,cast(mod(n,4)*15 as integer) as minute_of_hour
from numbers
