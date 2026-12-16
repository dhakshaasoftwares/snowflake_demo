-- SCD2 history built from the CDC log. Ordered by LSN (commit order), never by arrival order, so a
-- late-delivered old event becomes history instead of overwriting current state.
with ordered as (
    select
        *,
        lead(changed_at) over (partition by customer_id order by cdc_lsn)       as next_changed_at,
        row_number()     over (partition by customer_id order by cdc_lsn desc)  as recency_rank
    from {{ ref('stg_crm__customer_changes') }}
)
select
    {{ surrogate_key(['customer_id', 'cdc_lsn']) }}   as customer_version_sk,
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    nric,
    date_of_birth,
    segment,
    city,
    case when cdc_op = 'd' then 'TERMINATED' else status end as status,
    cdc_op,
    cdc_lsn,
    changed_at                                        as valid_from,
    next_changed_at                                   as valid_to,
    recency_rank = 1                                  as is_current,
    cdc_op = 'd'                                      as is_deleted
from ordered
