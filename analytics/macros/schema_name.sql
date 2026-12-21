{#- Models land in the schema named by +schema (analytics), not dbt's <target>_<schema>. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ custom_schema_name or target.schema }}
{%- endmacro %}
