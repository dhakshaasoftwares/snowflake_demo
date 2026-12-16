{#-
  Governance-by-design hook (runs as a post-hook on every model).

  Column `meta` in the model YAML mirrors the data contract:
      meta: {classification: confidential, pii: direct}
  Model `meta` may declare consumers and a row access policy:
      meta: {access_roles: [C360_ANALYST, C360_DATA_SCIENTIST],
             row_access_policy: {name: GOVERNANCE.POLICIES.RAP_CUSTOMER_SEGMENT, columns: [segment]}}

  On Snowflake this:
    1. sets object tags GOVERNANCE.TAGS.DATA_CLASSIFICATION / PII_TYPE on each column. The masking
       policies are attached to the TAGS (snowflake/01_governance.sql), so tagging == masking, and a
       newly-added PII column is protected the moment it is tagged, with no per-table policy work;
    2. attaches the declared row access policy (re-applied each build: CREATE OR REPLACE drops it);
    3. grants SELECT to the declared consumer roles (least privilege; no PUBLIC grants).
  On any other target (DuckDB in local/CI) the exact same statements are recorded in
  ops.governance_plan instead of executed, so tests can assert what Snowflake will receive.
-#}
{% macro governance_statements() %}
  {%- set stmts = [] -%}
  {%- set kind = 'view' if model.config.materialized == 'view' else 'table' -%}
  {%- for col_name, col in model.columns.items() -%}
    {%- set m = col.meta or {} -%}
    {%- if m.get('classification') -%}
      {%- do stmts.append("alter " ~ kind ~ " " ~ this ~ " modify column " ~ col_name ~
            " set tag GOVERNANCE.TAGS.DATA_CLASSIFICATION = '" ~ m['classification'] ~ "'") -%}
    {%- endif -%}
    {%- if m.get('pii') -%}
      {%- do stmts.append("alter " ~ kind ~ " " ~ this ~ " modify column " ~ col_name ~
            " set tag GOVERNANCE.TAGS.PII_TYPE = '" ~ m['pii'] ~ "'") -%}
    {%- endif -%}
  {%- endfor -%}
  {%- set rap = (model.config.meta or {}).get('row_access_policy') -%}
  {%- if rap and kind == 'table' -%}
    {%- do stmts.append("alter table " ~ this ~ " add row access policy " ~ rap['name'] ~
          " on (" ~ (rap['columns'] | join(', ')) ~ ")") -%}
  {%- endif -%}
  {%- for role in (model.config.meta or {}).get('access_roles', []) -%}
    {%- do stmts.append("grant select on " ~ kind ~ " " ~ this ~ " to role " ~ role) -%}
  {%- endfor -%}
  {{ return(stmts) }}
{% endmacro %}

{% macro apply_governance() %}
  {%- if not execute or model.config.materialized == 'ephemeral' -%}
    {{ return("select 1") }}
  {%- endif -%}
  {%- set stmts = governance_statements() -%}
  {%- if target.type == 'snowflake' -%}
    {#- One statement per call: the Snowflake connector disallows multi-statement by default. -#}
    {%- for stmt in stmts -%}
      {%- do run_query(stmt) -%}
    {%- endfor -%}
  {%- else -%}
    {%- do run_query("delete from ops.governance_plan where model = '" ~ model.name ~ "'") -%}
    {%- for stmt in stmts -%}
      {%- do run_query("insert into ops.governance_plan values ('" ~ model.name ~ "', '" ~ stmt | replace("'", "''") ~ "', current_timestamp)") -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return("select 1 /* governance: " ~ stmts | length ~ " statements */") }}
{% endmacro %}

{# on-run-start: create the plan table once (avoids catalog races between parallel threads). #}
{% macro governance_init() %}
  {%- if target.type != 'snowflake' -%}
    create schema if not exists ops;
    create table if not exists ops.governance_plan (model varchar, stmt varchar, planned_at timestamp);
  {%- else -%}
    select 1
  {%- endif -%}
{% endmacro %}
