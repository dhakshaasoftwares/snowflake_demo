# Runbook: run the pipeline on your Snowflake trial

Time: about 20 minutes. Cost: a few trial credits (XS warehouses, 60 s auto-suspend, 25-credit monitor).

## 0. Prerequisites
* Snowflake trial (Enterprise edition, the default), with a user that can use ACCOUNTADMIN.
* Local: Python 3.11–3.13, Java 17 (for PySpark), and this repo.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,snowflake]"
```

## 1. Key-pair auth for the service user (recommended; works with MFA-enforced accounts)
```bash
mkdir -p ~/.snowflake
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/.snowflake/c360_rsa_key.p8 -nocrypt
openssl rsa -in ~/.snowflake/c360_rsa_key.p8 -pubout -out ~/.snowflake/c360_rsa_key.pub
```
In a worksheet, paste the public key body without the header and footer lines:
```sql
ALTER USER <YOUR_USER> SET RSA_PUBLIC_KEY = 'MIIBIjANBgkq...';
```

## 2. Bootstrap the platform (worksheet, as ACCOUNTADMIN)
Run `snowflake/00_platform_bootstrap.sql`, then `snowflake/01_governance.sql`.
This creates roles, warehouses, the resource monitor, `DXP_DEV` with medallion schemas, tags, masking policies and the row access policy.

## 3. Generate, ingest and load to Snowflake
```bash
cp .env.example .env    # fill in SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER / SNOWFLAKE_PRIVATE_KEY_PATH
set -a; source .env; set +a
```
```bash
python -m c360.pipeline generate
```
```bash
python -m c360.pipeline ingest
```
```bash
make snowflake-load
```

## 4. Transform on Snowflake (applies tags, masking, row access, grants)
```bash
make snowflake-build
```

## 5. Verify governance (worksheet)
```sql
USE ROLE C360_ANALYST; USE WAREHOUSE C360_BI_WH;
SELECT party_id, email, full_name, segment, churn_risk_band FROM DXP_DEV.C360.C360_CUSTOMER_PROFILE LIMIT 5;
-- email/full_name show tok_... (masked)

USE ROLE C360_SME_PARTNER_ANALYST;
SELECT segment, COUNT(*) FROM DXP_DEV.C360.C360_CUSTOMER_PROFILE GROUP BY 1;   -- SME only

USE ROLE C360_TRANSFORMER;   -- holds C360_PII_READER
SELECT email FROM DXP_DEV.C360.C360_CUSTOMER_PROFILE LIMIT 3;                  -- clear text
```

## 6. Optional
* `snowflake/02_ingestion_patterns.sql`: Dynamic Table for CDC current state (trial-runnable).
* `snowflake/03_sharing_and_ai.sql`: secure share view; Cortex Analyst with `semantic_model_c360.yaml`.
* `snowflake/04_observability_and_cost.sql`: credits per workload, costliest dbt models, PII access audit, policy coverage.
* Airflow against Snowflake: `make airflow-up` with `AIRFLOW_VAR_C360_TARGET=snowflake`.

## Troubleshooting
| Symptom | Fix |
|---------|-----|
| `JWT token is invalid` | Public key not set on the user, or wrong account identifier format (`orgname-accountname`) |
| `Insufficient privileges to operate on tag` | Re-run the GRANT APPLY section of `01_governance.sql` |
| `Object does not exist ... BRONZE.X` | Run `make snowflake-load` before `make snowflake-build` |
| Row access policy already attached | Happens if a table was altered by hand; `dbt build -s c360_customer_profile --full-refresh` |
| Resource monitor suspended warehouses | Raise `CREDIT_QUOTA` in `00_platform_bootstrap.sql` |
