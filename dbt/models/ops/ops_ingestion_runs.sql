-- Pipeline observability: one row per ingestion run, with SLA breach flag from the data contract.
select
    run_id,
    dataset,
    pattern,
    contract_version,
    cast(started_at as timestamp)   as started_at,
    cast(finished_at as timestamp)  as finished_at,
    status,
    units_processed,
    rows_read,
    rows_loaded,
    rows_rejected,
    reject_pct,
    error
from {{ source('ops', 'ingestion_runs') }}
