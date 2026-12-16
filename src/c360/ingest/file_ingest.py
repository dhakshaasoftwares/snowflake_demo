"""Pattern: FILE ingestion (billing CSV drops).

Equivalent in AWS/Snowflake: S3 landing bucket -> S3 event -> Snowpipe auto-ingest (COPY INTO with
ON_ERROR=CONTINUE + VALIDATE()) or Openflow/Glue. Here: manifest-based exactly-once per file.
"""
from __future__ import annotations

import hashlib

import pandas as pd

from c360.config import Paths
from c360.contracts import load_contract
from c360.ingest.common import JsonState, run_log, validate_and_land

DATASET = "billing_invoices"


def _sha256(path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def ingest_billing_files(p: Paths) -> dict:
    contract = load_contract("billing.invoices")
    manifest = JsonState(p, "manifest_billing_files")
    seen = manifest.read()
    with run_log(p, contract, "file") as rec:
        for f in sorted((p.landing / "billing").glob("invoices_*.csv")):
            digest = _sha256(f)
            if seen.get(f.name) == digest:
                continue  # already loaded this exact file
            if f.name in seen:
                rec.extra.setdefault("restated_files", []).append(f.name)  # same name, new content
            df = pd.read_csv(f, dtype=str, keep_default_na=False)
            validate_and_land(p, contract, rec, df, DATASET, batch_key=f.stem, source=f.name)
            seen[f.name] = digest
            manifest.write(seen)  # commit per file only after the bronze write succeeded
        return {"files": rec.units_processed, "loaded": rec.rows_loaded, "rejected": rec.rows_rejected}
