"""Full pipeline on DuckDB: the data product honours its contract, governance is planned, ML gates pass."""
import duckdb
import pytest
import yaml

from c360.config import REPO_ROOT


@pytest.fixture(scope="module")
def con(e2e):
    c = duckdb.connect(str(e2e["paths"].warehouse), read_only=True)
    yield c
    c.close()


def one(con, sql):
    return con.execute(sql).fetchall()[0][0]


def test_every_ingestion_succeeded(e2e):
    for ds, r in e2e["report"]["ingestion"].items():
        assert r["status"] == "SUCCESS", ds


def test_dbt_build_all_green(e2e):
    statuses = e2e["report"]["dbt"]["by_status"]
    assert set(statuses) <= {"success", "pass", "no-op"}, statuses


def test_profile_matches_published_contract(con):
    contract = yaml.safe_load((REPO_ROOT / "contracts" / "c360_customer_profile.yaml").read_text())
    cols = [r[0] for r in con.sql("describe c360.c360.c360_customer_profile").fetchall()]
    assert cols == [c["name"] for c in contract["schema"]]


def test_one_row_per_customer(con):
    assert one(con, "select count(*) from c360.c360.c360_customer_profile") == 800
    assert one(con, "select count(distinct party_id) from c360.c360.c360_customer_profile") == 800


def test_cdc_late_event_did_not_overwrite_current_state(con):
    assert one(con, "select city from silver.int_customer_history where customer_id='CRM000001' and is_current") != "STALE-CITY"


def test_identity_resolution_uses_both_rules(con):
    rules = dict(con.sql("select match_rule, count(*) from silver.int_party_xref group by 1").fetchall())
    assert rules.get("EMAIL_EXACT", 0) > 0 and rules.get("MSISDN_PHONE", 0) > 0
    assert one(con, "select count(*) from gold.fct_invoices where party_id is null") == 0


def test_stream_duplicates_resolved_in_silver(con):
    bronze = one(con, "select count(*) from silver.stg_network__usage_events")
    assert bronze == one(con, "select count(distinct event_id) from silver.stg_network__usage_events")


def test_rule_based_risk_band_separates_churners(con):
    rows = dict(con.sql("""select customer_status, avg(case when churn_risk_band='HIGH' then 1.0 else 0 end)
                           from c360.c360.c360_customer_profile group by 1""").fetchall())
    assert rows["TERMINATED"] > rows["ACTIVE"] + 0.3


def test_ml_gates_passed_and_scores_served(e2e, con):
    assert e2e["ml"]["roc_auc"] >= 0.7
    assert all(e2e["report"]["ml"]["gates"].values())
    assert one(con, "select count(*) from ml.churn_scores") == one(con, "select count(*) from ml.ml_churn_features")


def test_governance_plan_masks_pii_and_restricts_rows(con):
    plan = [r[0] for r in con.sql("select stmt from ops.governance_plan where model='c360_customer_profile'").fetchall()]
    assert any("column email set tag GOVERNANCE.TAGS.PII_TYPE = 'direct'" in s for s in plan)
    assert any("add row access policy GOVERNANCE.POLICIES.RAP_CUSTOMER_SEGMENT on (segment)" in s for s in plan)
    assert any("to role C360_ANALYST" in s for s in plan)
    assert not any("to role PUBLIC" in s.upper() for s in plan)
