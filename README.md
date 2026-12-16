# C360 on Snowflake: a reference data platform for telco Customer 360

An end-to-end, **tested** reference implementation of a DXP-style data platform. It ingests five telco source systems through four paved-road patterns, models them into a governed **Customer 360 data product**, and produces **AI-ready** churn features and scores. Security, privacy, quality, lineage and cost controls are designed in.

It is built to show *architecture as working code*: every principle in [the reference architecture](docs/architecture/reference-architecture.md) has an implementation and a test.

```mermaid
flowchart LR
  CRM[(CRM)] -- CDC --> B[BRONZE]
  BILL[(Billing)] -- files --> B
  NET[(Network CDRs)] -- Spark streaming --> B
  API[(Catalogue / Care APIs)] -- incremental API --> B
  B -. rejects .-> Q[QUARANTINE]
  B --> S[SILVER<br/>dedupe · SCD2 · identity resolution]
  S --> G[GOLD<br/>conformed dims & facts]
  G --> P[C360 profile<br/>contracted data product]
  G --> F[ML features] --> M[Churn model<br/>RAI gates] --> SC[ML.CHURN_SCORES]
  P --> SEM[Semantic layer / Cortex Analyst]
  P --> SH[Secure share]
  GOV{{contracts → tags → masking · row access · grants}} -.-> S & G & P
```

| | Local / CI | Production (your Snowflake trial + AWS) |
|--|-----------|------------------------------------------|
| Warehouse | DuckDB (same dbt project) | Snowflake |
| Orchestration | Airflow 3.1 (`dag.test()` / docker compose) | MWAA / Astronomer |
| Streaming | PySpark Structured Streaming | MSK + Spark, or Snowpipe Streaming |
| ML | scikit-learn | SageMaker script mode / Snowpark ML |

## Quick start (local, no cloud needed)

Requires Python 3.11–3.13 and Java 17. **On Windows:** use WSL, or see [docs/runbooks/windows-git-bash.md](docs/runbooks/windows-git-bash.md).

```bash
python -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]"
```
```bash
make run     # generate → ingest (4 patterns) → dbt build → ML → run report
```
```bash
make test    # contracts, ingestion patterns, end-to-end, governance and DAG tests
```
```bash
make docs    # dbt docs with lineage graph at http://localhost:8080
```

The run report is written to `data/artifacts/run_report.json`, and the warehouse to `data/warehouse/c360.duckdb`.

## Run it on your Snowflake trial

Follow [docs/runbooks/snowflake-trial.md](docs/runbooks/snowflake-trial.md):
1. Run `snowflake/00_platform_bootstrap.sql` and `01_governance.sql` in a worksheet.
2. Set up key-pair auth and fill in `.env`.
3. Run `make snowflake-load` and then `make snowflake-build`.
4. Query `DXP_DEV.C360.C360_CUSTOMER_PROFILE` as `C360_ANALYST` (PII tokenised) and as `C360_SME_PARTNER_ANALYST` (SME rows only).

## What's inside

| Path | What it is |
|------|-----------|
| `contracts/` | ODCS-style data contracts for 5 sources and the published C360 product |
| `src/c360/generate.py` | Synthetic telco sources with deliberate defects: duplicates, late events, contract violations, a stale CDC event, identity mismatches |
| `src/c360/contracts.py` | Contract engine: row validation and quarantine, SLA breach, Spark schema and rule compilation |
| `src/c360/ingest/` | Paved roads: `file_ingest` (manifest, restatement), `cdc_ingest` (Debezium envelope), `stream_ingest` (Spark, checkpointed, idempotent sink), `api_ingest` (Airbyte-style cursor) |
| `dbt/` | Medallion models, SCD2 from CDC, identity resolution, incremental facts, contract-enforced and versioned data product, unit test, semantic layer, exposures, governance hook |
| `src/c360/ml/train_churn.py` | Point-in-time churn model with responsible-AI release gates and a model card; SageMaker entry point |
| `orchestration/dags/` | Airflow 3 DAGs: daily pipeline, 15-min stream micro-batch, an Asset-triggered consumer |
| `snowflake/` | RBAC and warehouses with cost guardrails; tag-based masking and row access; Snowpipe, Dynamic Table, Iceberg patterns; secure share; Cortex; audit and FinOps queries; Cortex Analyst semantic model |
| `docs/` | Reference architecture and roadmap, domain model, 7 ADRs, design-review checklist, runbook, JD mapping |

## Verified with

Results from a run in a clean Linux container:

* `pytest`: **31 tests pass** (28 in the pipeline venv; the 3 DAG tests run in the Airflow venv).
* `dbt build` on DuckDB: **61 nodes, 0 failures**. That is 16 models, 41 data tests, 1 unit test and 1 run hook passing, plus 2 exposures (no-op).
* Airflow 3.1.8 `dag.test()` of `c360_dxp_daily`: **success**. All 11 tasks ran; the Snowflake load was correctly skipped on the local target.
* `dbt parse --target snowflake` resolves every relation to `DXP_DEV.*`.
* Ingestion results: 3 bad billing rows and 2 bad CDRs quarantined with reasons; 1,239 in-batch duplicate CDRs dropped; cross-batch duplicates resolved in silver; identity resolved 1,960 accounts on email and 40 on the MSISDN fallback.
* Churn model: ROC-AUC 0.987, segment gap 0.014; all gates pass. The synthetic data is deliberately separable, so expect 0.70–0.85 on real data.

**Not verified here:** the Snowflake SQL scripts and the `snowflake` dbt target were not run against a live account (no credentials in the build environment). The Docker Airflow image was not built (no Docker daemon). The statements the governance hook will send to Snowflake are asserted by tests via `ops.governance_plan`.
