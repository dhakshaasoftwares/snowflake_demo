"""Churn propensity model on the governed feature set (dbt model ml.ml_churn_features).

Runs three ways with the same code:
  * locally / in Airflow:   train(paths)       -> reads DuckDB, writes scores back to the warehouse
  * SageMaker training job: python train_churn.py (reads SM_CHANNEL_TRAIN parquet, writes SM_MODEL_DIR)
  * Snowflake:              the same sklearn pipeline can be logged to the Snowflake Model Registry
                            (snowflake-ml-python) and scored in-warehouse; see docs/adr/0006.

Responsible-AI controls are release GATES, not reports: training fails if
  1. any feature column is classified PII in a data contract (privacy by design),
  2. holdout ROC-AUC is below the agreed floor (quality),
  3. ROC-AUC differs between customer segments by more than the tolerance (fairness/consistency).
A model card (JSON) with data lineage, metrics and gate results is written next to the model.
"""
from __future__ import annotations

import json
import os
import pickle
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import yaml
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from c360.config import REPO_ROOT, Paths

CATEGORICAL = ["segment", "plan_code"]
NUMERIC = ["monthly_fee_sgd", "tenure_days", "data_mb_30d", "data_trend_ratio", "voice_min_30d",
           "active_days_30d", "avg_invoice_sgd", "late_payment_ratio", "tickets_90d",
           "network_tickets_90d", "avg_csat_90d"]
LABEL = "label_churned"
FAIRNESS_ATTRIBUTE = "segment"
MIN_AUC = 0.70
MAX_SEGMENT_AUC_GAP = 0.10


class ResponsibleAIGateFailed(RuntimeError):
    pass


def contract_pii_columns() -> set[str]:
    cols: set[str] = set()
    for f in (REPO_ROOT / "contracts").glob("*.yaml"):
        for c in yaml.safe_load(f.read_text())["schema"]:
            if c.get("pii") in ("direct", "national_id"):
                cols.add(c["name"])
    return cols


def build_pipeline() -> Pipeline:
    pre = ColumnTransformer([
        ("cat", Pipeline([("impute", SimpleImputer(strategy="most_frequent")),
                          ("onehot", OneHotEncoder(handle_unknown="ignore"))]), CATEGORICAL),
        ("num", SimpleImputer(strategy="median"), NUMERIC),
    ])
    clf = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, max_depth=4, random_state=7)
    return Pipeline([("pre", pre), ("clf", clf)])


def fit_and_evaluate(df: pd.DataFrame) -> tuple[Pipeline, dict]:
    features = CATEGORICAL + NUMERIC
    leaked = set(features) & contract_pii_columns()
    if leaked:
        raise ResponsibleAIGateFailed(f"PII columns used as features: {sorted(leaked)}")

    X, y = df[features], df[LABEL].astype(int)
    X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.25, stratify=y, random_state=7)
    model = build_pipeline().fit(X_tr, y_tr)
    p_te = model.predict_proba(X_te)[:, 1]
    metrics = {"roc_auc": round(roc_auc_score(y_te, p_te), 4),
               "pr_auc": round(average_precision_score(y_te, p_te), 4),
               "train_rows": len(X_tr), "test_rows": len(X_te), "base_rate": round(float(y.mean()), 4)}

    by_segment = {}
    for seg, idx in X_te.groupby(FAIRNESS_ATTRIBUTE).groups.items():
        ys, ps = y_te.loc[idx], p_te[X_te.index.get_indexer(idx)]
        if ys.nunique() == 2:
            by_segment[seg] = round(roc_auc_score(ys, ps), 4)
    gap = round(max(by_segment.values()) - min(by_segment.values()), 4) if len(by_segment) > 1 else 0.0

    gates = {
        "no_pii_features": True,
        f"roc_auc>={MIN_AUC}": metrics["roc_auc"] >= MIN_AUC,
        f"segment_auc_gap<={MAX_SEGMENT_AUC_GAP}": gap <= MAX_SEGMENT_AUC_GAP,
    }
    report = {"metrics": metrics, "fairness": {"attribute": FAIRNESS_ATTRIBUTE, "roc_auc_by_group": by_segment,
                                                "max_gap": gap}, "gates": gates}
    failed = [g for g, ok in gates.items() if not ok]
    if failed:
        raise ResponsibleAIGateFailed(f"gates failed: {failed} -> {report}")
    return model, report


def train(p: Paths) -> dict:
    import duckdb

    con = duckdb.connect(str(p.warehouse))
    df = con.sql("select * from ml.ml_churn_features order by party_id").df()  # deterministic split
    model, report = fit_and_evaluate(df)

    out = p.artifacts / "models" / "churn"
    out.mkdir(parents=True, exist_ok=True)
    with (out / "model.pkl").open("wb") as f:
        pickle.dump(model, f)
    card = {
        "model": "churn_propensity", "version": datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"),
        "owner": "dxp-data-science", "intended_use": "rank active customers for retention offers",
        "out_of_scope": "credit decisions, pricing, any decision without human review",
        "training_data": {"source": "ml.ml_churn_features", "feature_cutoff_date": str(df["feature_cutoff_date"].iloc[0]),
                          "rows": len(df), "features": CATEGORICAL + NUMERIC},
        **report,
    }
    (out / "model_card.json").write_text(json.dumps(card, indent=2, default=str))

    # Serve scores back to the warehouse (ML.CHURN_SCORES) for BI / activation.
    scores = pd.DataFrame({"party_id": df["party_id"],
                           "churn_score": model.predict_proba(df[CATEGORICAL + NUMERIC])[:, 1].round(4),
                           "model_version": card["version"],
                           "scored_at": pd.Timestamp.now(tz="UTC")})
    con.register("scores_df", scores)
    con.sql("create or replace table ml.churn_scores as select * from scores_df")
    con.close()
    return {"roc_auc": report["metrics"]["roc_auc"], "fairness_gap": report["fairness"]["max_gap"],
            "model_card": str(out / "model_card.json")}


if __name__ == "__main__":  # SageMaker script-mode entry point (SKLearn estimator)
    train_dir = Path(os.environ.get("SM_CHANNEL_TRAIN", "."))
    model_dir = Path(os.environ.get("SM_MODEL_DIR", "./model"))
    frame = pd.concat(pd.read_parquet(f) for f in train_dir.glob("*.parquet"))
    mdl, rep = fit_and_evaluate(frame)
    model_dir.mkdir(parents=True, exist_ok=True)
    with (model_dir / "model.pkl").open("wb") as fh:
        pickle.dump(mdl, fh)
    (model_dir / "evaluation.json").write_text(json.dumps(rep, indent=2))
    print(json.dumps(rep["metrics"]))
