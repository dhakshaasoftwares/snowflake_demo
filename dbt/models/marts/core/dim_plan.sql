-- Product plan dimension, SCD2 on price/allowance changes.
select
    {{ surrogate_key(['plan_code', 'updated_at']) }}                         as plan_sk,
    plan_code,
    plan_name,
    monthly_fee_sgd,
    data_allowance_gb,
    is_5g,
    updated_at                                                             as valid_from,
    lead(updated_at) over (partition by plan_code order by updated_at)    as valid_to,
    row_number() over (partition by plan_code order by updated_at desc) = 1 as is_current
from {{ ref('stg_catalogue__plans') }}
