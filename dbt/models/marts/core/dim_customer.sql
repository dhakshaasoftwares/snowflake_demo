-- Conformed customer (party) dimension, SCD2. Grain: one row per party per version.
select
    h.customer_version_sk                    as customer_sk,
    {{ surrogate_key(['h.customer_id']) }}   as party_id,
    h.customer_id                            as crm_customer_id,
    h.first_name,
    h.last_name,
    h.email,
    h.phone,
    h.nric,
    h.date_of_birth,
    h.segment,
    h.city,
    h.status,
    h.valid_from,
    h.valid_to,
    h.is_current
from {{ ref('int_customer_history') }} h
