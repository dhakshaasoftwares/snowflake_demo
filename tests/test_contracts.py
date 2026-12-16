import pandas as pd
import pytest

from c360.contracts import ContractBreach, enforce_sla, load_contract, spark_ddl, spark_reject_reason_expr, validate


def billing_row(**over):
    row = {"invoice_id": "INV1", "billing_account_id": "BA100001", "msisdn": "6591234567", "email": "a@b.com",
           "plan_code": "MOB-LITE", "invoice_month": "2026-07-01", "amount_sgd": "15.5",
           "due_date": "2026-07-25", "paid_date": ""}
    row.update(over)
    return row


def test_valid_rows_are_typed():
    c = load_contract("billing.invoices")
    valid, rejected = validate(pd.DataFrame([billing_row()]), c)
    assert rejected.empty
    assert float(valid.loc[0, "amount_sgd"]) == 15.5
    assert pd.isna(valid.loc[0, "paid_date"])          # empty optional -> NULL, not a reject


@pytest.mark.parametrize("override, reason", [
    ({"amount_sgd": "-1"}, "amount_sgd:min"),
    ({"plan_code": "NOPE"}, "plan_code:allowed_values"),
    ({"invoice_id": ""}, "invoice_id:required"),
    ({"billing_account_id": "X1"}, "billing_account_id:pattern"),
    ({"due_date": "not-a-date"}, "due_date:type(date)"),
])
def test_rule_violations_are_quarantined_with_reason(override, reason):
    c = load_contract("billing.invoices")
    valid, rejected = validate(pd.DataFrame([billing_row(**override)]), c)
    assert valid.empty
    assert reason in rejected.loc[0, "_reject_reason"]


def test_duplicate_primary_key_rejects_second_row_only():
    c = load_contract("billing.invoices")
    valid, rejected = validate(pd.DataFrame([billing_row(), billing_row()]), c)
    assert len(valid) == 1 and len(rejected) == 1
    assert "primary_key:duplicate" in rejected.loc[0, "_reject_reason"]


def test_change_log_allows_repeated_keys_and_keeps_passthrough_columns():
    c = load_contract("crm.customers")
    base = {"customer_id": "CRM000001", "first_name": "A", "last_name": "B", "email": "a@b.com", "phone": "",
            "nric": "", "date_of_birth": "1990-01-01", "segment": "CONSUMER", "city": "X", "status": "ACTIVE"}
    df = pd.DataFrame([{**base, "_lsn": 1}, {**base, "status": "TERMINATED", "_lsn": 2}])
    valid, rejected = validate(df, c, passthrough=["_lsn"], check_primary_key=False)
    assert rejected.empty and list(valid["_lsn"]) == [1, 2]


def test_missing_column_is_a_schema_breach():
    c = load_contract("billing.invoices")
    with pytest.raises(ContractBreach, match="missing columns"):
        validate(pd.DataFrame([{k: v for k, v in billing_row().items() if k != "amount_sgd"}]), c)


def test_reject_rate_above_sla_stops_the_line():
    c = load_contract("billing.invoices")      # max_reject_pct = 1.0
    assert enforce_sla(c, 1000, 10) == 1.0
    with pytest.raises(ContractBreach):
        enforce_sla(c, 100, 2)


def test_spark_artifacts_are_generated_from_contract():
    c = load_contract("network.usage_events")
    assert "event_ts timestamp" in spark_ddl(c)
    expr = spark_reject_reason_expr(c)
    assert "event_type NOT IN ('DATA', 'VOICE', 'SMS', 'ROAMING_DATA')" in expr
    assert "volume_mb < 0" in expr
