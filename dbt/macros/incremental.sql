{% macro clear_changed_sources() -%}
{% if is_incremental() and var('registered_raw', false) %}
delete from {{ this }} f where exists (
 select 1 from warehouse_dirty_sources d where f.ride_id=d.ride_id
 and (f.source_updated_at=d.source_updated_at or (f.source_updated_at is null and d.source_updated_at is null))
)
{% else %}select 1{% endif %}
{%- endmacro %}
