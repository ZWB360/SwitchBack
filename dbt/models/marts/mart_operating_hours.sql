with snapshots as (
 select *,max(available_at) over(partition by park_id,local_date) as latest_available
 from {{ raw_table('operating_hours') }} where available_at <= {{ clock_ts() }}
)
select park_id,provider_entity_id,local_date,opens_at,closes_at,entry_type,timezone,source,verified,
 observed_at,available_at,is_demo,
 coalesce(interval_valid,true) as interval_valid,validation_error,payload_json,
 {{ minutes_between('available_at',clock_ts()) }} <= 1440 as is_fresh,
 verified and coalesce(interval_valid,true) and local_date is not null and entry_type='OPERATING' and opens_at is not null and closes_at>opens_at
 and {{ minutes_between('available_at',clock_ts()) }} <= 1440 as usable_for_planning
from snapshots where available_at=latest_available
qualify row_number() over(partition by park_id,local_date,entry_type,opens_at,closes_at order by observed_at desc,provider_entity_id)=1
