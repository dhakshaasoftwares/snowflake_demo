-- Every version of every plan (incremental API appends new versions on change).
select
    plan_code,
    plan_name,
    cast(monthly_fee_sgd as decimal(10, 2))   as monthly_fee_sgd,
    cast(data_allowance_gb as integer)        as data_allowance_gb,
    cast(is_5g as boolean)                    as is_5g,
    cast(updated_at as timestamp)             as updated_at
from {{ source('bronze', 'product_plans') }}
qualify row_number() over (partition by plan_code, updated_at order by _ingested_at desc) = 1
