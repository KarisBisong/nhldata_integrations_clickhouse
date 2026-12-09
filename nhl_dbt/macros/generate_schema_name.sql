{#
    By default dbt prefixes custom schemas with the target schema
    (staging + marts -> "staging_marts"). Use the custom schema name
    as-is so ClickHouse databases are simply "staging" and "marts".
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
