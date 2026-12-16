-- Daily usage per party / MSISDN / event type.
-- Incremental paved-road pattern: re-process a trailing window (late-arriving CDRs) with delete+insert,
-- which compiles to MERGE-free DELETE/INSERT on Snowflake and DuckDB alike.
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['event_date', 'msisdn', 'event_type'],
    on_schema_change='append_new_columns'
) }}

with events as (
    select * from {{ ref('stg_network__usage_events') }}
    {% if is_incremental() %}
    where event_date >= (select {{ dbt.dateadd('day', -3, 'max(event_date)') }} from {{ this }})
    {% endif %}
)
select
    e.event_date,
    e.msisdn,
    x.party_id,
    e.event_type,
    count(*)                                 as event_count,
    sum(e.volume_mb)                         as volume_mb,
    sum(e.duration_s)                        as duration_s,
    count(distinct e.cell_id)                as distinct_cells
from events e
left join {{ ref('int_party_xref') }} x on x.msisdn = e.msisdn
group by 1, 2, 3, 4
