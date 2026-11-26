{% macro generate_schema_name(custom_schema_name, node) -%}
  {# Iceberg namespaces are explicit contract names, not dbt environment prefixes. #}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name | trim }}
  {%- endif -%}
{%- endmacro %}
