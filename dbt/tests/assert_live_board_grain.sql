select park_id,ride_id from {{ ref('mart_live_board') }} group by 1,2 having count(*)>1
