{{ config(materialized='view') }}
select *,observed_at as observed_at_utc,
 source_age_minutes*60 as staleness_seconds,local_date as park_local_date,local_time as park_local_time
from {{ ref('fact_wait_observation') }}
