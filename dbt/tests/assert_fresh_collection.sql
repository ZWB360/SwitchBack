{{ config(severity='error') }}
-- Freshness is relative to the newest collection attempt in this build, because a long build
-- snapshots raw well before dbt runs. A separate row catches a collector that stopped. On live
-- the build clock is when this model ran, so the 3 hours include the build's own duration.
select park_id, 'Collection missing or more than 30 minutes behind the newest attempt' as failure_reason
from {{ ref('mart_data_health') }}
where expected_poll and (minutes_behind_newest > 30 or last_collected_at is null)
union all
select cast(null as bigint) as park_id, 'Newest collection attempt is more than 3 hours older than the build clock' as failure_reason
where exists (select 1 from {{ ref('mart_data_health') }} where expected_poll and snapshot_age_minutes > 180)
union all
select cast(null as bigint) as park_id, 'No ride observations in warehouse' as failure_reason
where not exists (select 1 from {{ ref('fact_wait_observation') }})
