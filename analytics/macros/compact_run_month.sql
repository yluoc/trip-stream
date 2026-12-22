{#- Post-hook of the daily incremental models. Each delete+insert run leaves a new data file and
    a delete file in its month; compacting that month keeps scans at one file per month (two
    months of runs had left ~100 files and ~40 delete files per table). Expiring snapshots deletes
    the files the compaction replaced; a week covers a re-run's reads and time travel for a bad
    day. -#}
{% macro compact_run_month(column, is_date=false) -%}
  {%- set start = "date_trunc('month', date '" ~ var('run_date') ~ "')" if is_date
      else "date_trunc('month', " ~ run_day() ~ ")" -%}
  ALTER TABLE {{ this }} EXECUTE optimize
  WHERE {{ column }} >= {{ start }} AND {{ column }} < {{ start }} + INTERVAL '1' MONTH
{%- endmacro %}

{% macro expire_snapshots() -%}
  ALTER TABLE {{ this }} EXECUTE expire_snapshots(retention_threshold => '7d')
{%- endmacro %}
