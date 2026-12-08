select ride_id,source_timestamp_missing,source_identity_at from {{ ref('fact_wait_observation') }} group by 1,2,3 having count(*)>1
