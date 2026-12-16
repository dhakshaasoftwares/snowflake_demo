"""Pattern-level behaviour: quarantine, idempotency, restatement, cursors, CDC ordering, stream checkpoints."""
import json

import pandas as pd

from c360.generate import generate_all
from c360.ingest.api_ingest import ingest_api
from c360.ingest.cdc_ingest import ingest_crm_cdc
from c360.ingest.file_ingest import ingest_billing_files
from c360.ingest.stream_ingest import ingest_usage_stream


def test_file_ingest_quarantines_and_is_idempotent(paths):
    generate_all(paths, n_customers=400)
    first = ingest_billing_files(paths)
    assert first["files"] == 5 and first["rejected"] == 3
    q = pd.read_parquet(paths.quarantine / "billing_invoices")
    assert set(q["_reject_reason"]) >= {"amount_sgd:min(0)", "plan_code:allowed_values", "invoice_id:required"}

    again = ingest_billing_files(paths)                      # same files -> nothing reloaded
    assert again["files"] == 0 and again["loaded"] == 0

    f = sorted((paths.landing / "billing").glob("*.csv"))[0]  # restated file: same name, new content
    f.write_text(f.read_text().replace("MOB-LITE", "MOB-PLUS", 1))
    restated = ingest_billing_files(paths)
    assert restated["files"] == 1
    runs = [json.loads(line) for line in (paths.artifacts / "ingestion_runs.jsonl").read_text().splitlines()]
    assert runs[-1]["extra"]["restated_files"] == [f.name]


def test_api_cursor_only_reads_new_records(paths):
    generate_all(paths, n_customers=100)
    first = ingest_api(paths, "product_plans")
    assert first["loaded"] == 5                              # 4 plans + 1 price change
    assert ingest_api(paths, "product_plans")["loaded"] == 0  # cursor committed


def test_cdc_keeps_every_event_for_replay(paths):
    counts = generate_all(paths, n_customers=100)
    out = ingest_crm_cdc(paths)
    assert out["loaded"] == counts["crm_cdc_events"]
    bronze = pd.read_parquet(paths.bronze / "crm_customers_cdc")
    stale = bronze[(bronze.customer_id == "CRM000001") & (bronze.city == "STALE-CITY")]
    assert len(stale) == 1 and int(stale["_lsn"].iloc[0]) == 1   # late old event kept, ordered by LSN later
    assert ingest_crm_cdc(paths)["files"] == 0


import pytest


@pytest.mark.parametrize("engine", ["spark", "pandas"])
def test_stream_quarantines_dedupes_and_checkpoints(paths, engine):
    counts = generate_all(paths, n_customers=120)
    out = ingest_usage_stream(paths, engine=engine)
    assert out["micro_batches"] >= 2
    assert out["rejected"] == 2
    bronze = pd.read_parquet(paths.bronze / "usage_events")
    # bronze holds every unique event; cross-batch duplicates/late events are allowed (silver dedupes)
    assert bronze["event_id"].nunique() == counts["usage_events"]
    q = pd.read_parquet(paths.quarantine / "usage_events")
    assert sorted(q["event_id"]) == ["EVBAD0001", "EVBAD0002"]
    assert ingest_usage_stream(paths, engine=engine)["micro_batches"] == 0   # checkpoint: nothing re-read
