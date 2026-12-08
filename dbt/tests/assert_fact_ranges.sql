select * from {{ ref('fact_wait_observation') }}
where poll_count < 1 or slot_index not between 0 and 95 or day_of_week not between 1 and 7
or (not is_outlier and wait_minutes not between 0 and {{ var('max_wait_minutes') }})

or is_unknown <> (wait_minutes is null or is_open is null or source_updated_at is null)
or source_timestamp_missing <> (source_updated_at is null)
