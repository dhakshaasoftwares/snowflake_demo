-- Authoritative de-duplication of the at-least-once stream (bronze keeps cross-batch dupes + late events).
select
    event_id,
    msisdn,
    event_type,
    cast(event_ts as timestamp)          as event_ts,
    cast(event_ts as date)               as event_date,
    cast(volume_mb as double)            as volume_mb,
    cast(duration_s as integer)          as duration_s,
    cell_id,
    cast(_ingested_at as timestamp)      as ingested_at
from {{ source('bronze', 'usage_events') }}
qualify row_number() over (partition by event_id order by _ingested_at) = 1
