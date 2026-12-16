{#- Enterprise convention: environments are separated by DATABASE (DXP_DEV / DXP_TEST / DXP_PROD),
    so schemas keep stable, contract-able names (SILVER, GOLD, C360, ML, OPS) in every environment. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}{%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
