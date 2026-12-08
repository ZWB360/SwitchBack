with neighbors as (
 select *,lag(observed_at) over(partition by park_id order by observed_at) as previous_at,
 lag(park_is_open) over(partition by park_id order by observed_at) as previous_open,
 lag(local_date) over(partition by park_id order by observed_at) as previous_date,
 lead(park_is_open) over(partition by park_id order by observed_at) as next_open,
 lead(local_date) over(partition by park_id order by observed_at) as next_date
 from {{ ref('int_park_polls') }}
), marked as (
 select *,case when not coalesce(previous_open,false) or previous_date<>local_date
 or {{ minutes_between('previous_at','observed_at') }}>{{ var('gap_threshold_minutes') }} then 1 else 0 end as new_session,
 case when next_open and next_date=local_date and gap_minutes<={{ var('gap_threshold_minutes') }} then gap_minutes else 0 end as operating_minutes
 from neighbors
), grouped as (
 select *,sum(new_session) over(partition by park_id order by observed_at) as session_id from marked
)
select g.park_id,g.local_date,g.session_id,min(g.observed_at) as started_at,max(g.observed_at) as ended_at,
 cast({{ local_ts('min(g.observed_at)','p.timezone') }} as time) as park_open_local,
 cast({{ local_ts('max(g.observed_at)','p.timezone') }} as time) as park_close_local,
 sum(g.operating_minutes) as operating_minutes,count(*) as observations
from grouped g join {{ ref('dim_park') }} p using(park_id)
where g.park_is_open group by 1,2,3,p.timezone
