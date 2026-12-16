-- Invoice grain. Restated files re-deliver an invoice: keep the latest delivery.
with src as (
    select *
    from {{ source('bronze', 'billing_invoices') }}
    qualify row_number() over (partition by invoice_id order by _ingested_at desc) = 1
)
select
    invoice_id,
    billing_account_id,
    msisdn,
    {{ normalise_email('email') }}               as email,
    plan_code,
    cast(invoice_month as date)                  as invoice_month,
    cast(amount_sgd as decimal(12, 2))           as amount_sgd,
    cast(due_date as date)                       as due_date,
    cast(paid_date as date)                      as paid_date,
    paid_date is null                            as is_unpaid,
    case
        when paid_date is not null then {{ dbt.datediff('cast(due_date as date)', 'cast(paid_date as date)', 'day') }}
        else {{ dbt.datediff('cast(due_date as date)', as_of(), 'day') }}
    end                                          as days_past_due,
    cast(_ingested_at as timestamp)              as ingested_at
from src
