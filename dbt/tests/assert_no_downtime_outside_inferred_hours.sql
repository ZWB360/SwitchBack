select * from {{ ref('int_ride_intervals') }} where estimated_downtime_minutes<0
or estimated_downtime_minutes>{{ var('gap_threshold_minutes') }}
or (estimated_downtime_minutes>0 and (is_open or not park_is_open or seasonally_closed or is_gap))
