with edits as (
 select * from {{ raw_table('ride_overrides') }}
 qualify row_number() over(partition by park_id,ride_id order by observed_at desc,actor,reason)=1
)
select coalesce(e.park_id,s.park_id) as park_id,coalesce(e.ride_id,s.ride_id) as ride_id,
 e.ride_name as display_name,e.land_name as display_land_name,
 coalesce(e.ride_type,s.ride_type) as ride_type,
 coalesce(e.include_in_comparison,s.include_in_comparison) as include_in_comparison,
 case when e.ride_id is not null then 'User override' else 'Curated override' end as classification_source,
 e.actor,coalesce(e.reason,s.reason) as reason,e.observed_at as edited_at
from {{ ref('ride_overrides') }} s full outer join edits e using(park_id,ride_id)
