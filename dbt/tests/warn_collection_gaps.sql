{{ config(severity='warn') }}
select * from {{ ref('int_park_polls') }} where gap_minutes>{{ var('gap_threshold_minutes') }} and park_is_open
