with latest as (
 select w.*,row_number() over(partition by w.park_id,w.ride_id order by w.observed_at desc,w.cycle_id desc) as recency
 from {{ ref('stg_wait_times') }} w join {{ ref('int_complete_polls') }} c using(cycle_id,park_id)
), previous as (
 select l.park_id,l.ride_id,w.wait_minutes,
 row_number() over(partition by l.park_id,l.ride_id order by w.observed_at desc) as recency
 from latest l join {{ ref('stg_wait_times') }} w on l.park_id=w.park_id and l.ride_id=w.ride_id
 and w.observed_at <= {{ add_minutes('l.observed_at','-15') }}
 and w.observed_at >= {{ add_minutes('l.observed_at','-30') }}
 where l.recency=1 and w.is_open and not w.is_stale and not w.is_outlier and not w.is_unknown
), enriched as (
 select l.*,d.ride_name as display_ride_name,d.land_name as display_land_name,
 d.ride_type,d.classification_source,d.include_in_comparison,d.suggested_ride_type,
 {{ minutes_between('l.source_updated_at',clock_ts()) }} as current_source_age,
 {{ minutes_between('l.observed_at',clock_ts()) }} as collection_age_minutes,
 case when l.is_open and not l.is_stale and not l.is_outlier and not l.is_unknown then l.wait_minutes-p.wait_minutes end as wait_change_15m,
 {{ local_ts(add_minutes(clock_ts(),'30'), 'k.timezone') }} as forecast_at
 from latest l join {{ ref('dim_ride') }} d on l.park_id=d.park_id and l.ride_id=d.ride_id and d.is_current and not d.is_retired
 join {{ ref('dim_park') }} k on l.park_id=k.park_id
 left join previous p on l.park_id=p.park_id and l.ride_id=p.ride_id and p.recency=1
 where l.recency=1
)
select e.park_id,e.ride_id,e.display_ride_name as ride_name,e.display_land_name as land_name,e.ride_type,e.classification_source,e.include_in_comparison,e.suggested_ride_type,
 e.is_open,e.wait_minutes,e.source_updated_at,e.observed_at,e.current_source_age as source_age_minutes,e.collection_age_minutes,
 coalesce(e.current_source_age>{{ var('stale_after_minutes') }} or e.current_source_age < -5
 or e.collection_age_minutes>{{ var('stale_after_minutes') }},true) as is_stale,
 e.is_outlier,e.is_unknown,e.wait_change_15m,f.predicted_wait_minutes as predicted_wait_30m,
 f.support_count as prediction_support,f.lower_wait_minutes as prediction_lower,f.upper_wait_minutes as prediction_upper,
 e.local_date,cast(e.local_time as time) as local_time,e.is_demo
from enriched e left join {{ ref('mart_forecast') }} f on e.park_id=f.park_id and e.ride_id=f.ride_id
 and cast(e.forecast_at as date)=f.forecast_local_date
 and cast(extract(hour from e.forecast_at)*4+floor(extract(minute from e.forecast_at)/15) as integer)=f.slot_index
