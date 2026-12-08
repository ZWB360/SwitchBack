select park_id,ride_id from {{ ref('dim_ride') }} where is_current group by 1,2 having count(*)<>1
