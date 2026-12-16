-- Latest state per ticket (API delivers upserts).
select
    ticket_id,
    customer_id,
    category,
    channel,
    cast(opened_at as timestamp)     as opened_at,
    cast(resolved_at as timestamp)   as resolved_at,
    cast(csat as integer)            as csat,
    cast(updated_at as timestamp)    as updated_at
from {{ source('bronze', 'care_tickets') }}
qualify row_number() over (partition by ticket_id order by updated_at desc, _ingested_at desc) = 1
