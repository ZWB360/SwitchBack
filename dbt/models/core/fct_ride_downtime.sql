{{ config(materialized='view') }}
select *,estimated_downtime_minutes as duration_minutes,local_date as park_local_date
from {{ ref('mart_downtime_episodes') }}
