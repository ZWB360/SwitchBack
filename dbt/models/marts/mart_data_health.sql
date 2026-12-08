with history as (
 select park_id,max(case when http_status=200 and error is null then observed_at end) as last_collected_at,
 max(observed_at) as last_attempt_at,
 sum(case when error is not null or http_status <> 200 or http_status is null then 1 else 0 end) as failed_polls,
 count(*) as total_polls
 from {{ ref('stg_collection_log') }} group by 1
), build_snapshot as (
 -- The newest poll this build can see, failed or not: about when raw was snapshotted. Long
 -- builds read raw well before dbt runs, so parks are measured against this, not the clock
 -- mid-build. Failed polls count, so an outage on every park still leaves each one behind.
 select max(last_attempt_at) as newest_attempt_at from history
), facts as (
 select park_id,max(source_updated_at) as last_source_at,
 sum(case when is_outlier then 1 else 0 end) as outlier_rows,
 sum(poll_count-1) as duplicate_rows,sum(case when source_conflict then 1 else 0 end) as source_conflict_rows,
 count(distinct local_date) as history_days
 from {{ ref('fact_wait_observation') }} group by 1
), raw_duplicates as (
 select park_id,sum(raw_row_count-1) as raw_duplicate_rows from {{ ref('stg_wait_times') }} group by 1
), latest as (
 select park_id,count(*) as rides_seen,sum(case when is_stale then 1 else 0 end) as stale_rides,
 sum(case when is_unknown then 1 else 0 end) as unknown_rides
 from {{ ref('mart_live_board') }} group by 1
), gaps as (
 select park_id,sum(case when gap_minutes>{{ var('gap_threshold_minutes') }} then 1 else 0 end) as gap_count,
 max(gap_minutes) as max_gap_minutes from {{ ref('int_park_polls') }} group by 1
)
select p.park_id,h.last_collected_at,h.last_attempt_at,f.last_source_at,
 {{ minutes_between('h.last_collected_at',clock_ts()) }} as collection_age_minutes,
 {{ minutes_between('h.last_collected_at','s.newest_attempt_at') }} as minutes_behind_newest,
 {{ minutes_between('s.newest_attempt_at',clock_ts()) }} as snapshot_age_minutes,
 coalesce(l.rides_seen,0) as rides_seen,coalesce(l.stale_rides,0) as stale_rides,coalesce(l.unknown_rides,0) as unknown_rides,
 coalesce(f.outlier_rows,0) as outlier_rows,coalesce(f.duplicate_rows,0)+coalesce(r.raw_duplicate_rows,0) as duplicate_rows,
 coalesce(f.source_conflict_rows,0) as source_conflict_rows,coalesce(h.failed_polls,0) as failed_polls,coalesce(h.total_polls,0) as total_polls,
 coalesce(g.gap_count,0) as gap_count,g.max_gap_minutes,coalesce(f.history_days,0) as history_days,p.is_demo,
 p.is_enabled and p.is_available as expected_poll,h.last_attempt_at is not null as has_been_attempted,
 case when not(p.is_enabled and p.is_available) then 'Paused or unavailable'
      when {{ minutes_between('s.newest_attempt_at',clock_ts()) }}>180 then 'Collection stopped'
      when h.last_attempt_at is null then 'Never attempted'
      when h.last_collected_at is null then 'No successful collection'
      when {{ minutes_between('h.last_collected_at','s.newest_attempt_at') }}>30 then 'Collection overdue'
      when coalesce(l.rides_seen,0)=0 then 'Successful empty catalogue'
      when l.unknown_rides=l.rides_seen then 'Source unavailable'
      when l.stale_rides=l.rides_seen then 'Source stale'
      else 'Collecting' end as collection_status
from {{ ref('dim_park') }} p left join history h using(park_id)
left join facts f using(park_id) left join latest l using(park_id)
left join gaps g using(park_id) left join raw_duplicates r using(park_id)
cross join build_snapshot s
