with counts as (
 select cycle_id, park_id, count(*) as actual_count from {{ ref('stg_wait_times') }} group by 1,2
)
select l.*, row_number() over(partition by l.park_id order by l.observed_at, l.cycle_id) as poll_sequence
from {{ ref('stg_collection_log') }} l left join counts c using(cycle_id, park_id)
where l.http_status = 200 and l.error is null and l.ride_count = coalesce(c.actual_count, 0)
