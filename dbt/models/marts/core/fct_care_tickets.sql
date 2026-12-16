select
    t.ticket_id,
    {{ surrogate_key(['t.customer_id']) }}  as party_id,
    t.category,
    t.channel,
    t.opened_at,
    t.resolved_at,
    {{ dbt.datediff('t.opened_at', 't.resolved_at', 'hour') }} as hours_to_resolve,
    t.csat
from {{ ref('stg_care__tickets') }} t
