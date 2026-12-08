select park_id,ride_id from {{ ref('ride_overrides') }} group by 1,2 having count(*)>1
