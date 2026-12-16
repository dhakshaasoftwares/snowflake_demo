-- Identity resolution: link each billing account / MSISDN to one CRM party.
-- Deterministic rules, applied in priority order, every link carries its rule + confidence
-- (explainable and auditable; a probabilistic matcher can be added as rule 3 without changing consumers).
--   1. EMAIL_EXACT  : normalised billing email = CRM email
--   2. MSISDN_PHONE : billing MSISDN = normalised CRM phone
with crm as (
    select customer_id, email, phone
    from {{ ref('int_customer_history') }}
    where is_current
),
accounts as (
    select billing_account_id, msisdn, email
    from {{ ref('stg_billing__invoices') }}
    qualify row_number() over (partition by billing_account_id order by invoice_month desc) = 1
),
candidates as (
    select a.billing_account_id, a.msisdn, c.customer_id, 'EMAIL_EXACT' as match_rule, 1 as rule_priority, 1.00 as match_confidence
    from accounts a join crm c on a.email = c.email
    union all
    select a.billing_account_id, a.msisdn, c.customer_id, 'MSISDN_PHONE', 2, 0.95
    from accounts a join crm c on a.msisdn = c.phone
),
best as (
    select *
    from candidates
    qualify row_number() over (partition by billing_account_id order by rule_priority) = 1
)
select
    {{ surrogate_key(['c.customer_id']) }}   as party_id,
    c.customer_id                            as crm_customer_id,
    b.billing_account_id,
    b.msisdn,
    b.match_rule,
    b.match_confidence
from crm c
left join best b on b.customer_id = c.customer_id
