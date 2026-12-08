{{ config(materialized=('incremental' if var('registered_raw', false) else 'table'), unique_key=['cycle_id','park_id'], incremental_strategy='delete+insert') }}
with ranked as (
 select *, row_number() over (partition by cycle_id, park_id order by observed_at desc) as row_rank
 from {{ raw_table('collection_log') }} l
 {% if is_incremental() and var('registered_raw', false) %}
 where exists (select 1 from warehouse_dirty_polls p where l.park_id=p.park_id and l.cycle_id=p.cycle_id)
 {% endif %}
)
select cycle_id, park_id, observed_at, http_status, ride_count, duration_ms, error, is_demo
from ranked where row_rank = 1
