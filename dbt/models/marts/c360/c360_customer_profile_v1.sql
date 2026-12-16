-- C360 customer profile: the published data product (contracts/c360_customer_profile.yaml).
-- Grain: one row per party. Contract-enforced: column names/types can't drift without a version bump.
with cust as (
    select * from {{ ref('dim_customer') }} where is_current
),
first_seen as (
    select party_id, min(valid_from) as first_seen_at
    from {{ ref('dim_customer') }}
    group by 1
),
inv as (
    select
        party_id,
        avg(case when invoice_month >= {{ dbt.dateadd('month', -3, as_of()) }} then amount_sgd end) as arpu_3m_sgd,
        avg(case when is_late then 1.0 else 0.0 end)                                           as late_payment_ratio
    from {{ ref('fct_invoices') }}
    where party_id is not null
    group by 1
),
latest_plan as (
    select party_id, plan_code
    from {{ ref('fct_invoices') }}
    where party_id is not null
    qualify row_number() over (partition by party_id order by invoice_month desc) = 1
),
usage as (
    select party_id, sum(volume_mb) as data_mb_30d
    from {{ ref('fct_usage_daily') }}
    where event_date > {{ dbt.dateadd('day', -30, as_of()) }} and event_date <= {{ as_of() }}
    group by 1
),
care as (
    select party_id, count(*) as tickets_90d, avg(csat) as avg_csat_90d
    from {{ ref('fct_care_tickets') }}
    where opened_at > {{ dbt.dateadd('day', -90, as_of()) }}
    group by 1
),
scored as (
    select
        c.*,
        f.first_seen_at,
        i.arpu_3m_sgd,
        i.late_payment_ratio,
        p.plan_code                                  as current_plan_code,
        coalesce(u.data_mb_30d, 0)                   as data_mb_30d,
        coalesce(k.tickets_90d, 0)                   as tickets_90d,
        k.avg_csat_90d,
        (case when coalesce(i.late_payment_ratio, 0) > 0.3 then 2 else 0 end
         + case when coalesce(k.tickets_90d, 0) >= 3 then 2 else 0 end
         + case when k.avg_csat_90d < 3 then 1 else 0 end
         + case when coalesce(u.data_mb_30d, 0) < 500 then 1 else 0 end) as risk_points
    from cust c
    left join first_seen  f on f.party_id = c.party_id
    left join inv         i on i.party_id = c.party_id
    left join latest_plan p on p.party_id = c.party_id
    left join usage       u on u.party_id = c.party_id
    left join care        k on k.party_id = c.party_id
)
select
    cast(party_id as varchar)                                       as party_id,
    cast(crm_customer_id as varchar)                                as crm_customer_id,
    cast(email as varchar)                                          as email,
    cast(first_name || ' ' || last_name as varchar)                 as full_name,
    cast(segment as varchar)                                        as segment,
    cast(city as varchar)                                           as city,
    cast(case
        when date_of_birth is null then null
        when {{ dbt.datediff('date_of_birth', as_of(), 'year') }} < 30 then '18-29'
        when {{ dbt.datediff('date_of_birth', as_of(), 'year') }} < 45 then '30-44'
        when {{ dbt.datediff('date_of_birth', as_of(), 'year') }} < 60 then '45-59'
        else '60+' end as varchar)                                  as age_band,
    cast(status as varchar)                                         as customer_status,
    cast({{ dbt.datediff('first_seen_at', as_of(), 'day') }} as integer) as tenure_days,
    cast(current_plan_code as varchar)                              as current_plan_code,
    cast(round(arpu_3m_sgd, 2) as double)                           as arpu_3m_sgd,
    cast(round(data_mb_30d, 1) as double)                           as data_mb_30d,
    cast(round(late_payment_ratio, 4) as double)                    as late_payment_ratio,
    cast(tickets_90d as integer)                                    as tickets_90d,
    cast(round(avg_csat_90d, 2) as double)                          as avg_csat_90d,
    cast(case when risk_points >= 4 then 'HIGH'
              when risk_points >= 2 then 'MEDIUM'
              else 'LOW' end as varchar)                            as churn_risk_band
from scored
