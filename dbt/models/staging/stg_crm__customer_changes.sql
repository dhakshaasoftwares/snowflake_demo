-- One row per CRM change event, typed and normalised. Duplicated deliveries of the same lsn collapse.
select
    customer_id,
    first_name,
    last_name,
    {{ normalise_email('email') }}          as email,
    {{ normalise_phone('phone') }}          as phone,
    nric,
    cast(date_of_birth as date)             as date_of_birth,
    segment,
    city,
    status,
    _op                                      as cdc_op,
    cast(_lsn as bigint)                     as cdc_lsn,
    cast(_source_ts as timestamp)            as changed_at,
    cast(_ingested_at as timestamp)          as ingested_at
from {{ source('bronze', 'crm_customers_cdc') }}
qualify row_number() over (partition by customer_id, _lsn order by _ingested_at desc) = 1
