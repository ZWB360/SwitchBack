with versions as (
 select *,lead(valid_from) over(partition by park_id,ride_id order by valid_from) as next_start
 from {{ ref('dim_ride') }}
)
select * from versions where valid_to <= valid_from or valid_to > next_start
