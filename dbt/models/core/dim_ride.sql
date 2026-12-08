with appearances as (
 select w.*, c.poll_sequence,
 lag(c.poll_sequence) over (partition by w.park_id, w.ride_id order by c.poll_sequence) as previous_sequence,
 lag(w.ride_name) over (partition by w.park_id, w.ride_id order by c.poll_sequence) as previous_name,
 lag(coalesce(w.land_name,'')) over (partition by w.park_id, w.ride_id order by c.poll_sequence) as previous_land,
 lag(coalesce(w.land_id,-1)) over (partition by w.park_id, w.ride_id order by c.poll_sequence) as previous_land_id
 from {{ ref('stg_wait_times') }} w join {{ ref('int_complete_polls') }} c using(cycle_id,park_id)
), labeled as (
 select *, sum(case when previous_sequence is null or poll_sequence <> previous_sequence + 1
    or ride_name <> previous_name or coalesce(land_name,'') <> previous_land or coalesce(land_id,-1) <> previous_land_id
    then 1 else 0 end) over(partition by park_id,ride_id order by poll_sequence) as version
 from appearances
), groups as (
 select park_id,ride_id,ride_name,land_id,land_name,is_demo,version,
 min(observed_at) as valid_from,max(observed_at) as last_seen,max(poll_sequence) as last_sequence
 from labeled group by 1,2,3,4,5,6,7
), active as (
 select g.*, c.observed_at as valid_to,
 lead(g.valid_from) over(partition by g.park_id,g.ride_id order by g.valid_from) as next_appearance
 from groups g left join {{ ref('int_complete_polls') }} c on g.park_id=c.park_id and c.poll_sequence=g.last_sequence+1
), versions as (
 select park_id,ride_id,ride_name,land_id,land_name,is_demo,valid_from,valid_to,false as is_retired from active
 union all
 select park_id,ride_id,ride_name,land_id,land_name,is_demo,valid_to as valid_from,next_appearance as valid_to,true as is_retired
 from active where valid_to is not null and (next_appearance is null or valid_to < next_appearance)
)
select md5(cast(v.park_id as varchar)||':'||cast(v.ride_id as varchar)||':'||cast(v.valid_from as varchar)||':'||cast(v.is_retired as varchar)) as ride_key,
 v.park_id,v.ride_id,coalesce(o.display_name,v.ride_name) as ride_name,v.ride_name as source_ride_name,
 v.land_id,coalesce(o.display_land_name,v.land_name) as land_name,v.land_name as source_land_name,
 v.is_demo,v.valid_from,v.valid_to,v.is_retired,v.valid_to is null as is_current,
 coalesce(o.ride_type, 'Unclassified') as ride_type,
 coalesce(o.classification_source,'Unclassified') as classification_source,
 coalesce(o.include_in_comparison, true) as include_in_comparison,
 case when lower(v.ride_name) like '%single%rider%' then 'Separate queue'
      when lower(v.ride_name) like '%restaurant%' or lower(v.ride_name) like '%cafe%' or lower(v.ride_name) like '%kitchen%' then 'Food outlet'
      when lower(v.ride_name) like '%coaster%' or lower(v.ride_name) like '%mountain%' then 'Coaster'
      else 'Needs review' end as suggested_ride_type
from versions v left join {{ ref('int_ride_curation') }} o on v.park_id=o.park_id and v.ride_id=o.ride_id
