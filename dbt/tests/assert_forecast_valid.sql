select * from {{ ref('mart_forecast') }} where support_count<3
or lower_wait_minutes<0 or predicted_wait_minutes<lower_wait_minutes or predicted_wait_minutes>upper_wait_minutes
or upper_wait_minutes>{{ var('max_wait_minutes') }}
