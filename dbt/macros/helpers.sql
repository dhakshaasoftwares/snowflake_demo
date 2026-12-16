{# Portable helpers: identical SQL on DuckDB and Snowflake. #}
{% macro as_of() -%} cast('{{ var("as_of_date") }}' as date) {%- endmacro %}
{% macro feature_cutoff() -%} cast('{{ var("feature_cutoff_date") }}' as date) {%- endmacro %}

{% macro normalise_email(col) -%} nullif(lower(trim({{ col }})), '') {%- endmacro %}

{% macro normalise_phone(col) -%} nullif(replace(replace(replace({{ col }}, ' ', ''), '+', ''), '-', ''), '') {%- endmacro %}

{# Deterministic surrogate key from business keys (dbt_utils-style, no package dependency). #}
{% macro surrogate_key(cols) -%}
  md5({% for c in cols %}coalesce(cast({{ c }} as varchar), '_null_'){% if not loop.last %} || '|' || {% endif %}{% endfor %})
{%- endmacro %}

{% macro to_date(col) -%} cast({{ col }} as date) {%- endmacro %}
