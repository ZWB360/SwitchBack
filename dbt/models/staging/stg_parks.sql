with ranked as (
 select *, row_number() over (partition by park_id order by observed_at desc, name) as row_rank
 from {{ raw_table('parks') }}
)
select coalesce(r.park_id,p.park_id) as park_id, coalesce(r.display_name,p.name) as park_name,
       coalesce(r.operator,p.operator) as operator,p.operator_id,coalesce(r.country,p.country) as country,
       coalesce(r.continent,p.continent) as continent,coalesce(r.lat,p.lat) as lat,coalesce(r.lon,p.lon) as lon,
       coalesce(r.timezone,p.timezone) as timezone,coalesce(r.observed_at,p.observed_at) as observed_at,
       coalesce(r.is_demo,p.is_demo) as is_demo,coalesce(r.enabled,true) as is_enabled,
       coalesce(r.available,true) as is_available,coalesce(r.source_name,p.name) as source_name,
       coalesce(r.source_lat,p.lat) as source_lat,coalesce(r.source_lon,p.lon) as source_lon,
       coalesce(r.source_timezone,p.timezone) as source_timezone,
       coalesce(r.geography_flags_json,'[]') as geography_flags_json,
       r.park_id is not null as has_registry_entry
from (select * from ranked where row_rank=1) p
full outer join {{ ref('stg_park_registry') }} r using(park_id)
