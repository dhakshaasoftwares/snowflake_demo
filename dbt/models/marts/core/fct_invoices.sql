-- Invoice fact (grain: invoice). Conformed to party and plan.
select
    i.invoice_id,
    x.party_id,
    i.billing_account_id,
    i.plan_code,
    i.invoice_month,
    i.amount_sgd,
    i.due_date,
    i.paid_date,
    i.is_unpaid,
    i.days_past_due,
    i.days_past_due > 0       as is_late
from {{ ref('stg_billing__invoices') }} i
left join {{ ref('int_party_xref') }} x on x.billing_account_id = i.billing_account_id
