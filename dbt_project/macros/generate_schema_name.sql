{# By default dbt names schemas "<target_schema>_<custom_schema>" (e.g. public_staging).
   This override uses the custom schema name as-is, so models land in "staging"/"marts". #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
