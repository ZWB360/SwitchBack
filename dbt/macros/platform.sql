{% macro raw_table(name) -%}{{ return(adapter.dispatch('raw_table', 'ridequeues')(name)) }}{%- endmacro %}
{% macro duckdb__raw_table(name) -%}
{% if var('registered_raw', false) %}raw_{{ name }}{% else %}
read_parquet('{{ var("raw_dir") | replace("\\", "/") | replace("'", "''") }}/{{ name }}/**/*.parquet', union_by_name=true, hive_partitioning=false)
{% endif %}
{%- endmacro %}
{% macro snowflake__raw_table(name) -%}
{{ env_var('SNOWFLAKE_RAW_DATABASE', 'RIDEQUEUES') }}.{{ env_var('SNOWFLAKE_RAW_SCHEMA', 'RAW') }}.{{ name }}
{%- endmacro %}

{% macro local_ts(ts, tz) -%}{{ return(adapter.dispatch('local_ts', 'ridequeues')(ts, tz)) }}{%- endmacro %}
{% macro duckdb__local_ts(ts, tz) -%}timezone({{ tz }}, {{ ts }}){%- endmacro %}
{% macro snowflake__local_ts(ts, tz) -%}convert_timezone('UTC', {{ tz }}, {{ ts }}::timestamp_ntz){%- endmacro %}

{# A local civil projection is not an instant. Persist it only with its row's UTC offset. #}
{% macro local_iso8601(utc_ts, local_civil) -%}{{ return(adapter.dispatch('local_iso8601', 'ridequeues')(utc_ts, local_civil)) }}{%- endmacro %}
{% macro utc_offset_suffix(offset_minutes) -%}
(case when {{ offset_minutes }} < 0 then '-' else '+' end)
|| lpad(cast(cast(floor(abs({{ offset_minutes }}) / 60) as integer) as varchar), 2, '0')
|| ':' || lpad(cast(cast(mod(abs({{ offset_minutes }}), 60) as integer) as varchar), 2, '0')
{%- endmacro %}
{% macro duckdb__local_iso8601(utc_ts, local_civil) -%}
strftime({{ local_civil }}, '%Y-%m-%dT%H:%M:%S.%f')
|| {{ utc_offset_suffix("datediff('minute', timezone('UTC', " ~ utc_ts ~ "), " ~ local_civil ~ ")") }}
{%- endmacro %}
{% macro snowflake__local_iso8601(utc_ts, local_civil) -%}
to_char({{ local_civil }}, 'YYYY-MM-DD"T"HH24:MI:SS.FF6')
|| {{ utc_offset_suffix("datediff('minute', convert_timezone('UTC', " ~ utc_ts ~ ")::timestamp_ntz, " ~ local_civil ~ ")") }}
{%- endmacro %}

{% macro minutes_between(a, b) -%}datediff('second', {{ a }}, {{ b }}) / 60.0{%- endmacro %}
{% macro iso_weekday(ts) -%}{{ return(adapter.dispatch('iso_weekday', 'ridequeues')(ts)) }}{%- endmacro %}
{% macro duckdb__iso_weekday(ts) -%}extract(isodow from {{ ts }}){%- endmacro %}
{% macro snowflake__iso_weekday(ts) -%}dayofweekiso({{ ts }}){%- endmacro %}

{% macro percentile(col, q) -%}percentile_cont({{ q }}) within group (order by {{ col }}){%- endmacro %}
{# A mean or percentile lies within its sample's range, but each aggregate rounds independently:
   a constant sample can yield a statistic one ULP outside it. Clamping removes only that rounding. #}
{% macro within_sample(stat, col) -%}least(greatest({{ stat }}, min({{ col }})), max({{ col }})){%- endmacro %}
{% macro slot_label(col) -%}lpad(cast(floor({{ col }} / 4) as integer)::varchar, 2, '0') || ':' || lpad(cast(mod({{ col }},4) * 15 as integer)::varchar,2,'0'){%- endmacro %}
{% macro add_days(col, days) -%}{{ return(adapter.dispatch('add_days', 'ridequeues')(col, days)) }}{%- endmacro %}
{% macro duckdb__add_days(col, days) -%}{{ col }} + ({{ days }}) * interval '1 day'{%- endmacro %}
{% macro snowflake__add_days(col, days) -%}dateadd('day', {{ days }}, {{ col }}){%- endmacro %}
{% macro add_minutes(col, minutes) -%}{{ return(adapter.dispatch('add_minutes', 'ridequeues')(col, minutes)) }}{%- endmacro %}
{% macro duckdb__add_minutes(col, minutes) -%}{{ col }} + ({{ minutes }}) * interval '1 minute'{%- endmacro %}
{% macro snowflake__add_minutes(col, minutes) -%}dateadd('minute', {{ minutes }}, {{ col }}){%- endmacro %}
{% macro clock_ts() -%}
{% if var('is_demo', false) %}(select max(observed_at) from {{ ref('stg_collection_log') }}){% else %}current_timestamp{% endif %}
{%- endmacro %}
{% macro number_series(n) -%}{{ return(adapter.dispatch('number_series', 'ridequeues')(n)) }}{%- endmacro %}
{% macro duckdb__number_series(n) -%}select range as n from range({{ n }}){%- endmacro %}
{% macro snowflake__number_series(n) -%}select row_number() over (order by seq4()) - 1 as n from table(generator(rowcount => {{ n }})){%- endmacro %}
