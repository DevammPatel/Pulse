{#
  Use a model's `+schema` as the schema name as it is.

  dbt's default glues it onto the target schema, which would put the marts in
  `analytics_analytics` and the staging views in `analytics_staging`.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
