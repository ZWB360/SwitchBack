{{ config(materialized='view') }}
select * from {{ ref('dim_time_slot') }}
