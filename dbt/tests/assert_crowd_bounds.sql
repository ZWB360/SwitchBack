select * from {{ ref('mart_park_daily') }} where crowd_index not between 0 and 100 or basket_coverage not between 0 and 1
