"""Pattern: CDC ingestion (CRM customers, Debezium envelope).

Bronze keeps EVERY change event (append-only, with op + lsn + source ts). History (SCD2) and current
state are derived in the warehouse (dbt `int_customer_history`), so:
  * out-of-order delivery is handled by ordering on lsn, not arrival order;
  * deletes are soft (op='d' closes the current version), so lineage and audit survive;
  * the bronze log can be replayed to rebuild any downstream model.
In AWS/Snowflake: Debezium/MSK Connect or DMS -> S3 -> Snowpipe; or Openflow CDC -> Snowflake.
"""
from __future__ import annotations

import json

import pandas as pd

from c360.config import Paths
from c360.contracts import enforce_sla, load_contract, validate
from c360.ingest.common import JsonState, add_audit_columns, run_log, write_bronze, write_quarantine

DATASET = "crm_customers_cdc"
CDC_COLUMNS = ["_op", "_lsn", "_source_ts_ms"]


def _flatten(evt: dict) -> dict:
    image = evt["after"] if evt["op"] != "d" else evt["before"]
    return {**(image or {}), "_op": evt["op"], "_lsn": int(evt["lsn"]), "_source_ts_ms": int(evt["ts_ms"])}


def ingest_crm_cdc(p: Paths) -> dict:
    contract = load_contract("crm.customers")
    manifest = JsonState(p, "manifest_crm_cdc")
    seen = manifest.read()
    with run_log(p, contract, "cdc") as rec:
        for f in sorted((p.landing / "crm_cdc").glob("*.jsonl")):
            if f.name in seen:
                continue
            events = [json.loads(line) for line in f.read_text().splitlines() if line.strip()]
            flat = pd.DataFrame([_flatten(e) for e in events])
            valid, rejected = validate(flat, contract, passthrough=CDC_COLUMNS, check_primary_key=False)
            enforce_sla(contract, len(flat), len(rejected))
            valid["_lsn"] = valid["_lsn"].astype("int64")
            valid["_source_ts"] = pd.to_datetime(valid["_source_ts_ms"].astype("int64"), unit="ms", utc=True)
            write_quarantine(p, DATASET, rejected, f.stem)
            write_bronze(p, DATASET, add_audit_columns(valid, rec, f.name), f.stem)
            rec.rows_read += len(flat)
            rec.rows_loaded += len(valid)
            rec.rows_rejected += len(rejected)
            rec.units_processed += 1
            seen[f.name] = len(events)
            manifest.write(seen)
        return {"files": rec.units_processed, "loaded": rec.rows_loaded, "rejected": rec.rows_rejected}
