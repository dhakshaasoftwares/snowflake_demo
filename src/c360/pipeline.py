"""Local end-to-end runner. Airflow calls the same functions (airflow/dags/c360_dxp_pipeline.py).

    python -m c360.pipeline all          # generate -> ingest (4 patterns) -> dbt build -> ML -> report
    python -m c360.pipeline ingest       # just the ingestion layer
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from c360.config import REPO_ROOT, Paths, default_paths

DBT_DIR = REPO_ROOT / "dbt"


def step_generate(p: Paths, customers: int = 2000) -> dict:
    from c360.generate import generate_all

    return generate_all(p, n_customers=customers)


def step_ingest(p: Paths) -> dict:
    from c360.ingest.api_ingest import ingest_api
    from c360.ingest.cdc_ingest import ingest_crm_cdc
    from c360.ingest.file_ingest import ingest_billing_files
    from c360.ingest.stream_ingest import ingest_usage_stream

    return {
        "crm_customers_cdc": ingest_crm_cdc(p),
        "billing_invoices": ingest_billing_files(p),
        "product_plans": ingest_api(p, "product_plans"),
        "care_tickets": ingest_api(p, "care_tickets"),
        "usage_events": ingest_usage_stream(p),
    }


def dbt(p: Paths, *args: str, target: str | None = None) -> None:
    env = {**os.environ, "C360_DATA_DIR": str(p.root), "DBT_PROFILES_DIR": str(DBT_DIR)}
    p.warehouse.parent.mkdir(parents=True, exist_ok=True)
    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt"   # dbt / dbt.exe (Windows)
    cmd = [dbt_bin, *args, "--project-dir", str(DBT_DIR)]
    if target:
        cmd += ["--target", target]
    subprocess.run(cmd, check=True, env=env, cwd=DBT_DIR)


def step_transform(p: Paths, target: str | None = None) -> None:
    dbt(p, "build", "--fail-fast", target=target)       # models + contracts + tests, in DAG order
    dbt(p, "docs", "generate", target=target)           # catalog + lineage graph (metadata layer)


def step_ml(p: Paths) -> dict:
    from c360.ml.train_churn import train

    return train(p)


def step_report(p: Paths) -> dict:
    from c360.observability import build_report

    return build_report(p)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="c360")
    ap.add_argument("step", choices=["generate", "ingest", "transform", "ml", "report", "all", "clean"])
    ap.add_argument("--customers", type=int, default=2000)
    ap.add_argument("--target", default=None, help="dbt target: local (DuckDB, default) or snowflake")
    a = ap.parse_args(argv)
    p = default_paths()
    out: dict = {}
    if a.step == "clean":
        shutil.rmtree(p.root, ignore_errors=True)
        return
    if a.step in ("generate", "all"):
        out["generate"] = step_generate(p, a.customers)
    if a.step in ("ingest", "all"):
        out["ingest"] = step_ingest(p)
    if a.step in ("transform", "all"):
        step_transform(p, a.target)
    if a.step in ("ml", "all"):
        out["ml"] = step_ml(p)
    if a.step in ("report", "all"):
        out["report"] = step_report(p)
    print(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
