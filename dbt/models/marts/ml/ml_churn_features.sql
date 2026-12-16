-- AI-ready feature set for churn propensity. Point-in-time correct: every feature uses only data
-- available on feature_cutoff_date; the label is churn AFTER the cutoff (no target leakage).
-- Responsible-AI control: no direct identifiers or national IDs (enforced by tests/test_governance.py).
with cust as (
    select * from {{ ref('dim_customer') }}
    where valid_from <= {{ feature_cutoff() }}
      and (valid_to is null or valid_to > {{ feature_cutoff() }})
      and status <> 'TERMINATED'                       -- population: active at cutoff
),
first_seen as (
    select party_id, min(valid_from) as first_seen_at from {{ ref('dim_customer') }} group by 1
),
label as (
    select party_id, max(case when status = 'TERMINATED' and valid_from > {{ feature_cutoff() }} then 1 else 0 end) as churned
    from {{ ref('dim_customer') }}
    group by 1
),
usage as (
    select
        party_id,
        sum(case when event_date > {{ dbt.dateadd('day', -30, feature_cutoff()) }} then volume_mb else 0 end)             as data_mb_30d,
        sum(case when event_date <= {{ dbt.dateadd('day', -30, feature_cutoff()) }} then volume_mb else 0 end) / 2.0     as data_mb_prev_avg_30d,
        sum(case when event_date > {{ dbt.dateadd('day', -30, feature_cutoff()) }} then duration_s else 0 end) / 60.0    as voice_min_30d,
        count(distinct case when event_date > {{ dbt.dateadd('day', -30, feature_cutoff()) }} then event_date end)       as active_days_30d
    from {{ ref('fct_usage_daily') }}
    where event_date > {{ dbt.dateadd('day', -90, feature_cutoff()) }} and event_date <= {{ feature_cutoff() }}
    group by 1
),
inv as (
    select
        party_id,
        count(*) as invoices,
        avg(amount_sgd) as avg_invoice_sgd,
        avg(case
              when paid_date is not null and paid_date <= {{ feature_cutoff() }} then case when paid_date > due_date then 1.0 else 0.0 end
              when due_date < {{ feature_cutoff() }} then 1.0          -- unpaid and overdue at cutoff
              else 0.0 end) as late_payment_ratio
    from {{ ref('fct_invoices') }}
    where invoice_month <= {{ feature_cutoff() }}
    group by 1
),
plan as (
    select party_id, plan_code
    from {{ ref('fct_invoices') }}
    where invoice_month <= {{ feature_cutoff() }}
    qualify row_number() over (partition by party_id order by invoice_month desc) = 1
),
care as (
    select
        party_id,
        count(*) as tickets_90d,
        sum(case when category = 'NETWORK' then 1 else 0 end) as network_tickets_90d,
        avg(case when resolved_at <= {{ feature_cutoff() }} then csat end) as avg_csat_90d
    from {{ ref('fct_care_tickets') }}
    where opened_at > {{ dbt.dateadd('day', -90, feature_cutoff()) }} and opened_at <= {{ feature_cutoff() }}
    group by 1
)
select
    c.party_id,
    c.segment,
    p.plan_code,
    dp.monthly_fee_sgd,
    {{ dbt.datediff('f.first_seen_at', feature_cutoff(), 'day') }}               as tenure_days,
    coalesce(u.data_mb_30d, 0)                                                   as data_mb_30d,
    coalesce(u.data_mb_30d, 0) / nullif(coalesce(u.data_mb_prev_avg_30d, 0), 0)  as data_trend_ratio,
    coalesce(u.voice_min_30d, 0)                                                 as voice_min_30d,
    coalesce(u.active_days_30d, 0)                                               as active_days_30d,
    coalesce(i.avg_invoice_sgd, 0)                                               as avg_invoice_sgd,
    coalesce(i.late_payment_ratio, 0)                                            as late_payment_ratio,
    coalesce(k.tickets_90d, 0)                                                   as tickets_90d,
    coalesce(k.network_tickets_90d, 0)                                           as network_tickets_90d,
    k.avg_csat_90d,
    l.churned                                                                    as label_churned,
    {{ feature_cutoff() }}                                                       as feature_cutoff_date
from cust c
left join first_seen f on f.party_id = c.party_id
left join label      l on l.party_id = c.party_id
left join usage      u on u.party_id = c.party_id
left join inv        i on i.party_id = c.party_id
left join plan       p on p.party_id = c.party_id
left join {{ ref('dim_plan') }} dp on dp.plan_code = p.plan_code and dp.is_current
left join care       k on k.party_id = c.party_id
