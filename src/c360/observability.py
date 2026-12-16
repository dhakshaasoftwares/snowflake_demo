"""DataOps run report: one JSON summarising ingestion, dbt results and ML gates for each pipeline run.

In production these numbers go to CloudWatch/Datadog and feed alerting; dbt run_results.json and the
OpenLineage events emitted by Airflow/dbt give the same picture in a lineage tool (DataHub/Marquez).
"""
from __future__ import annotations

import json
from collections import Counter

from c360.config import REPO_ROOT, Paths


def build_report(p: Paths) -> dict:
    report: dict = {}
    runs_file = p.artifacts / "ingestion_runs.jsonl"
    if runs_file.exists():
        runs = [json.loads(line) for line in runs_file.read_text().splitlines() if line]
        latest = {}
        for r in runs:
            latest[r["dataset"]] = r
        report["ingestion"] = {
            d: {k: r[k] for k in ("pattern", "status", "rows_read", "rows_loaded", "rows_rejected", "reject_pct")}
            for d, r in latest.items()
        }
    rr = REPO_ROOT / "dbt" / "target" / "run_results.json"
    if rr.exists():
        res = json.loads(rr.read_text())["results"]
        report["dbt"] = {"by_status": dict(Counter(r["status"] for r in res)),
                         "slowest": sorted(({"node": r["unique_id"], "s": round(r["execution_time"], 2)} for r in res),
                                           key=lambda x: -x["s"])[:3]}
    card = p.artifacts / "models" / "churn" / "model_card.json"
    if card.exists():
        c = json.loads(card.read_text())
        report["ml"] = {"metrics": c["metrics"], "gates": c["gates"], "fairness": c["fairness"]}
    p.artifacts.mkdir(parents=True, exist_ok=True)
    (p.artifacts / "run_report.json").write_text(json.dumps(report, indent=2))
    return report
