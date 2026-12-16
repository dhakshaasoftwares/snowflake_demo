"""Pattern: BATCH / INCREMENTAL API ingestion (product catalogue, care tickets).

This mirrors what an Airbyte connector does in "Incremental | Append" sync mode:
read pages -> keep records with cursor > saved state -> land -> commit the new cursor ONLY after the
write succeeded (so a crash re-reads, never skips). Upserts are resolved downstream (latest per key).
In production this is an Airbyte connection (see airflow/dags + docs/adr/0003) or a Glue job.
"""
from __future__ import annotations

import json

import pandas as pd

from c360.config import Paths
from c360.contracts import load_contract
from c360.ingest.common import JsonState, run_log, validate_and_land

SOURCES = {
    # dataset         contract id          landing folder  cursor field
    "product_plans": ("catalogue.plans", "api/plans", "updated_at"),
    "care_tickets": ("care.tickets", "api/tickets", "updated_at"),
}


def ingest_api(p: Paths, dataset: str) -> dict:
    contract_id, folder, cursor_field = SOURCES[dataset]
    contract = load_contract(contract_id)
    state = JsonState(p, f"cursor_{dataset}")
    cursor = state.read().get("cursor")  # ISO-8601 strings compare correctly in the same TZ
    with run_log(p, contract, "api_incremental") as rec:
        records = []
        for page in sorted((p.landing / folder).glob("page_*.json")):
            records += json.loads(page.read_text())["records"]
        new = [r for r in records if cursor is None or r[cursor_field] > cursor]
        rec.extra["cursor_from"] = cursor
        if new:
            df = pd.DataFrame(new)
            new_cursor = max(r[cursor_field] for r in new)
            batch_key = f"sync_{new_cursor.replace(':', '').replace('+', '_')}"
            validate_and_land(p, contract, rec, df, dataset, batch_key=batch_key, source=folder)
            state.write({"cursor": new_cursor})
            rec.extra["cursor_to"] = new_cursor
        return {"loaded": rec.rows_loaded, "rejected": rec.rows_rejected, "cursor": state.read().get("cursor")}
