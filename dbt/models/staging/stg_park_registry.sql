select * from {{ raw_table('park_registry') }}
qualify row_number() over(partition by park_id order by observed_at desc,display_name)=1
