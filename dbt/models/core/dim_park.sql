select *,park_name as name from {{ ref('stg_parks') }}
