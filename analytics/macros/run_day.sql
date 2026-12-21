{#- The UTC day a daily run processes (var run_date, YYYY-MM-DD), offset by whole days, as a
    timestamp with time zone, so filters on event_time prune Iceberg's day partitions. -#}
{% macro run_day(offset_days=0) -%}
  (TIMESTAMP '{{ var("run_date") }} 00:00:00 UTC' + INTERVAL '{{ offset_days }}' DAY)
{%- endmacro %}
