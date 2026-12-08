{{ config(severity='warn') }}
select * from {{ ref('fact_wait_observation') }} where is_outlier or source_conflict or park_collision
