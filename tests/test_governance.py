"""Governance-by-design checks on the dbt manifest (run after any dbt parse/build).

* Every column carrying a contract-PII name in a warehouse model must declare `meta.pii`
  (so Snowflake tags -> masks it). An untagged PII column fails CI, never reaches prod.
* AI feature sets must not contain direct identifiers or national IDs.
* Every published data product must have an enforced contract and declared consumers.
"""
import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from c360.config import REPO_ROOT

DBT = REPO_ROOT / "dbt"


@pytest.fixture(scope="module")
def manifest(tmp_path_factory):
    import os

    env = {**os.environ, "DBT_PROFILES_DIR": str(DBT),
           "C360_DATA_DIR": os.environ.get("C360_DATA_DIR", str(tmp_path_factory.mktemp("parse")))}
    import shutil

    dbt_bin = shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt"   # dbt / dbt.exe
    subprocess.run([dbt_bin, "parse", "--project-dir", str(DBT)], check=True, env=env, cwd=DBT,
                   capture_output=True)
    return json.loads((DBT / "target" / "manifest.json").read_text())


def contract_pii() -> dict[str, str]:
    out = {}
    for f in (REPO_ROOT / "contracts").glob("*.yaml"):
        for c in yaml.safe_load(f.read_text())["schema"]:
            if c.get("pii") in ("direct", "national_id"):
                out[c["name"]] = c["pii"]
    return out


def models(manifest):
    return [n for n in manifest["nodes"].values() if n["resource_type"] == "model"]


def test_pii_columns_are_tagged_everywhere(manifest, e2e):
    """Check PHYSICAL columns of every built model against contract PII names."""
    import duckdb

    pii = contract_pii()
    con = duckdb.connect(str(e2e["paths"].warehouse), read_only=True)
    physical = {}
    for table, column in con.sql("select table_name, column_name from information_schema.columns").fetchall():
        physical.setdefault(table, set()).add(column)
    con.close()
    missing = []
    for m in models(manifest):
        rel = m["alias"] or m["name"]
        for name in physical.get(rel, set()) & set(pii):
            col = m["columns"].get(name) or {}
            meta = col.get("meta") or col.get("config", {}).get("meta") or {}
            if not meta.get("pii"):
                missing.append(f"{m['name']}.{name}")
    assert not missing, f"PII columns without governance tags: {missing}"


def test_feature_sets_have_no_direct_identifiers(manifest):
    pii = set(contract_pii())
    feature_model = next(m for m in models(manifest) if m["name"] == "ml_churn_features")
    from c360.ml.train_churn import CATEGORICAL, NUMERIC
    assert not (set(CATEGORICAL + NUMERIC) & pii)
    select_list = feature_model["raw_code"].lower().split("select", )[-1]
    assert not [c for c in pii if f"{c}," in select_list or f".{c} " in select_list]


def test_data_products_are_contracted_and_owned(manifest):
    products = [m for m in models(manifest) if m["config"].get("access") == "public"]
    assert products, "expected at least one public data product"
    for m in products:
        assert m["config"]["contract"]["enforced"], m["name"]
        assert m["config"]["meta"].get("access_roles"), m["name"]
        assert m.get("group") == "customer_domain", m["name"]
