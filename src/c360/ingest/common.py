"""Paved-road building blocks every ingestion pattern reuses: bronze writer, quarantine, run log, state."""
from __future__ import annotations

import json
import time
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from c360.config import Paths
from c360.contracts import Contract, enforce_sla, validate


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class RunRecord:
    """One row per ingestion run -> data/artifacts/ingestion_runs.jsonl -> dbt model ops_ingestion_runs."""

    run_id: str
    dataset: str
    pattern: str
    contract_version: str
    started_at: str
    finished_at: str | None = None
    status: str = "RUNNING"
    units_processed: int = 0        # files / pages / micro-batches
    rows_read: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    reject_pct: float = 0.0
    error: str | None = None
    extra: dict = field(default_factory=dict)


@contextmanager
def run_log(p: Paths, contract: Contract, pattern: str):
    rec = RunRecord(run_id=uuid.uuid4().hex[:12], dataset=contract.id, pattern=pattern,
                    contract_version=contract.version, started_at=utcnow().isoformat())
    t0 = time.monotonic()
    try:
        yield rec
        rec.status = "SUCCESS"
    except Exception as exc:  # recorded, then re-raised so the orchestrator marks the task failed
        rec.status, rec.error = "FAILED", f"{type(exc).__name__}: {exc}"
        raise
    finally:
        rec.finished_at = utcnow().isoformat()
        rec.extra["duration_s"] = round(time.monotonic() - t0, 3)
        rec.reject_pct = round(100.0 * rec.rows_rejected / rec.rows_read, 4) if rec.rows_read else 0.0
        p.artifacts.mkdir(parents=True, exist_ok=True)
        with (p.artifacts / "ingestion_runs.jsonl").open("a") as f:
            f.write(json.dumps(asdict(rec), default=str) + "\n")


def add_audit_columns(df: pd.DataFrame, rec: RunRecord, source: str) -> pd.DataFrame:
    out = df.copy()
    out["_source"] = source
    out["_run_id"] = rec.run_id
    out["_contract_version"] = rec.contract_version
    out["_ingested_at"] = pd.Timestamp(utcnow())
    return out


def write_bronze(p: Paths, dataset: str, df: pd.DataFrame, batch_key: str) -> Path:
    """Write one immutable Parquet file per input unit. Re-running the same unit overwrites the same
    file (idempotent), so a retried task can never double-load."""
    out_dir = p.bronze / dataset
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{batch_key}.parquet"
    df.to_parquet(path, index=False)
    return path


def write_quarantine(p: Paths, dataset: str, rejected: pd.DataFrame, batch_key: str) -> Path | None:
    if rejected.empty:
        return None
    out_dir = p.quarantine / dataset
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{batch_key}.parquet"
    rejected.astype("string").to_parquet(path, index=False)
    return path


def validate_and_land(p: Paths, contract: Contract, rec: RunRecord, df: pd.DataFrame,
                      dataset: str, batch_key: str, source: str) -> int:
    valid, rejected = validate(df, contract)
    enforce_sla(contract, len(df), len(rejected))  # raises ContractBreach -> nothing written for this unit
    write_quarantine(p, dataset, rejected, batch_key)
    write_bronze(p, dataset, add_audit_columns(valid, rec, source), batch_key)
    rec.rows_read += len(df)
    rec.rows_loaded += len(valid)
    rec.rows_rejected += len(rejected)
    rec.units_processed += 1
    return len(valid)


class JsonState:
    """Tiny durable bookmark store (file manifest, API cursor). In AWS: DynamoDB or an Airflow Variable."""

    def __init__(self, p: Paths, name: str):
        self.path = p.state / f"{name}.json"

    def read(self) -> dict:
        return json.loads(self.path.read_text()) if self.path.exists() else {}

    def write(self, value: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(value, indent=2, default=str))
        tmp.replace(self.path)  # atomic swap: a crash never leaves a half-written bookmark
