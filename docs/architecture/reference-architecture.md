# DXP Data: reference architecture (C360)

> Status: **Proposed target architecture v1.0**. Owner: DXP Data Architecture. Review: DXP Data Design Authority.
> This repo is the *executable* version of the document: every pattern below has working code and a test.

## 1. Architecture principles

| # | Principle | What it means in practice | Where it is enforced |
|---|-----------|---------------------------|----------------------|
| P1 | **Contract first** | No dataset enters or leaves the platform without a versioned data contract (schema, keys, rules, classification, SLA, owner). | `contracts/*.yaml`, `src/c360/contracts.py`, dbt `contract: {enforced: true}` |
| P2 | **Governance by design** | Classification travels with the column from contract to warehouse; masking, row access and grants are *derived*, never hand-applied. | `dbt/macros/governance.sql`, `snowflake/01_governance.sql`, `tests/test_governance.py` |
| P3 | **Immutable raw, reproducible everything else** | Bronze is append-only; every downstream table can be rebuilt from bronze plus code. | ingestion writers, CDC log, dbt |
| P4 | **Idempotent by default** | Every task can be retried safely: file manifests, API cursors committed after write, stream checkpoints, `delete+insert`. | `tests/test_ingestion.py` |
| P5 | **Paved roads over bespoke pipelines** | Four ingestion patterns, one modelling convention, one orchestration template. New sources are configuration, not new code. | `src/c360/ingest/*`, DAG template |
| P6 | **Open formats at rest** | Parquet now; Iceberg for shared lake tables, so Spark, SageMaker and Athena read the same data with no copies. | ADR-0002 |
| P7 | **Data products, not tables** | Published outputs have an owner, a contract, SLOs, declared consumers and a deprecation policy. | `c360_customer_profile`, `groups.yml`, exposures |
| P8 | **AI-ready by construction** | Point-in-time features, PII-free feature sets, a semantic layer for grounding, and release gates for models. | `ml_churn_features`, `train_churn.py`, semantic models |
| P9 | **Cost is a design input** | Workload-isolated warehouses, auto-suspend, resource monitors, incremental models, query tags for chargeback. | `snowflake/00_*`, `snowflake/04_*` |
| P10 | **Observable** | Every run emits rows in/out/rejected; dbt results and lineage are first-class artefacts. | `ops_ingestion_runs`, `run_report.json`, dbt docs |

## 2. Logical architecture

```mermaid
flowchart LR
  subgraph SRC[Source systems]
    CRM[(CRM<br/>customers)]
    BILL[(Billing<br/>invoices)]
    NET[(Network mediation<br/>CDRs)]
    CAT[(Product catalogue API)]
    CARE[(Care / ticketing API)]
  end

  subgraph ING[Ingestion paved roads]
    CDC[CDC<br/>Debezium / DMS / Openflow]
    FILE[File<br/>S3 + Snowpipe]
    STR[Streaming<br/>MSK + Spark / Snowpipe Streaming]
    API[Batch / incremental API<br/>Airbyte / Glue]
  end

  subgraph LAKE[Snowflake + S3 Iceberg]
    BR[BRONZE<br/>contract-validated, append-only]
    Q[QUARANTINE<br/>rejected rows + reason]
    SI[SILVER<br/>typed, deduped, SCD2,<br/>identity-resolved party]
    GO[GOLD<br/>conformed dims & facts]
    C3[C360<br/>data products]
    ML[ML<br/>features & scores]
    SEM[Semantic layer<br/>dbt SL / Cortex Analyst]
  end

  subgraph CONS[Consumers]
    BI[BI & self-service]
    DS[SageMaker / Snowpark ML]
    AG[AI agents / NL query]
    PART[Partners<br/>secure share]
    ACT[Activation<br/>CRM campaigns]
  end

  CRM --> CDC --> BR
  BILL --> FILE --> BR
  NET --> STR --> BR
  CAT --> API --> BR
  CARE --> API
  CDC -.-> Q
  FILE -.-> Q
  STR -.-> Q
  BR --> SI --> GO --> C3
  GO --> ML
  C3 --> SEM --> BI
  SEM --> AG
  ML --> DS --> ML
  C3 --> PART
  C3 --> ACT

  GOV{{Governance plane<br/>contracts, tags, masking,<br/>row access, RBAC, audit}}
  OPS{{Ops plane<br/>Airflow, run log, dbt tests,<br/>lineage, cost monitors}}
  GOV -.-> LAKE
  OPS -.-> ING
  OPS -.-> LAKE
```

### Layer responsibilities

| Layer | Contents | Rules | Physical (this repo) |
|------|----------|-------|----------------------|
| Landing | Source files exactly as received | Immutable, retained per policy | `data/landing` → `s3://dxp-landing/` |
| Bronze | Contract-validated, typed, audit columns (`_run_id`, `_contract_version`, `_ingested_at`, `_source`) | Append-only; no business logic | `DXP_<ENV>.BRONZE` |
| Quarantine | Rejected rows plus `_reject_reason` | Stewards triage; never silently dropped | `data/quarantine` |
| Silver | Dedupe, normalisation, SCD2 history, identity resolution | One row per business event / version | `SILVER` |
| Gold | Conformed dimensions & facts (Kimball) | Party, plan, date conformed | `GOLD` |
| C360 / ML | Contracted data products, feature sets, scores | Versioned, owned, SLO-backed | `C360`, `ML` |
| Ops | Run logs, governance plan, test results | Feeds alerting & audit | `OPS`, `OPS_RAW` |

## 3. Ingestion pattern catalogue

| Pattern | Use when | Delivery guarantee | Late / duplicate handling | Reference impl | Production option(s) |
|---------|----------|--------------------|---------------------------|----------------|----------------------|
| **File** | Partner/batch extracts, billing cycles | Exactly-once per file (manifest + sha256), restatement detected | Restated file reloaded, latest delivery wins in silver | `file_ingest.py` | S3 + Snowpipe auto-ingest; Openflow |
| **CDC** | OLTP systems of record | At-least-once, ordered per key by LSN | Old events become history (SCD2 by LSN, not arrival) | `cdc_ingest.py` + `int_customer_history` | Debezium/MSK Connect, AWS DMS, Openflow CDC; Dynamic Table for current state |
| **Streaming** | CDRs, clickstream, IoT | Effectively-once into bronze (checkpoint + idempotent batch sink) | Late events kept (revenue-bearing); dedupe on `event_id` in silver | `stream_ingest.py` | MSK + Spark/Glue streaming; Snowpipe Streaming; Kafka connector |
| **Batch / incremental API** | SaaS and REST sources | At-least-once; cursor committed after write | Upserts resolved by latest per key | `api_ingest.py` | Airbyte (Incremental / Append+Dedup), Glue, Openflow |

**Selection rule.** Prefer CDC over full extracts for any table over 1M rows or with deletes. Prefer streaming only when a consumer has a latency SLO under 15 minutes; otherwise use micro-batch files, which are cheaper and simpler. Every pattern must emit a run record and honour its contract's `max_reject_pct`.

## 4. Non-functional architecture

| Concern | Design decision |
|---------|-----------------|
| **Security** | Functional roles (loader / transformer / engineer / analyst / data scientist / partner / PII reader). No PUBLIC grants. Key-pair auth for services. Secrets only in env/Secrets Manager. |
| **Privacy (PDPA)** | Tag-based masking: direct identifiers tokenised (deterministic, joinable), national IDs redacted, DOB generalised. Row access by segment entitlement. Access-history audit query. PII-free ML features enforced by a test and a training gate. |
| **Quality** | Contract checks at ingestion (row level), dbt tests at every layer (schema, relationships, SCD2 overlap, % failing SLOs), unit tests for logic, an enforced contract on products. |
| **Resilience / recoverability** | Bronze is replayable; Time Travel (PROD 7–30 days) and Fail-safe; idempotent tasks with exponential-backoff retries; `max_active_runs=1` to protect checkpoints. Target RPO 15 min (stream) / 24 h (batch), RTO 4 h. |
| **Observability** | Run log per ingestion, `run_report.json` per pipeline run, dbt `run_results`, Airflow task metrics, OpenLineage-compatible lineage (dbt manifest), ACCOUNT_USAGE dashboards. |
| **Performance & scale** | Incremental facts with a late-data window; clustering on `event_date` for usage facts over 1B rows; warehouse per workload; result cache for BI. |
| **Cost** | XS warehouses with 60 s auto-suspend, resource monitor (notify 75%, suspend 100%), statement timeouts, `query_tag` for chargeback, incremental over full refresh. |
| **Interoperability** | Parquet/Iceberg at rest; semantic layer for tool-agnostic metrics; secure shares instead of extracts. |

## 5. Current → transition → target

| | **Current (typical, assumed)** | **Transition T1 (0–6 months)** | **Transition T2 (6–12 months)** | **Target (12–24 months)** |
|--|-------------------------------|--------------------------------|---------------------------------|---------------------------|
| Ingestion | Vendor-built pipelines, mixed tools, per-source code | Datapipe/Airflow/Airbyte as paved roads; contracts for the top 10 sources | CDC for systems of record; Snowpipe for files | Openflow/Airbyte + Snowpipe Streaming; all sources on contracts |
| Storage | Warehouse tables, copies per consumer | Medallion schemas, bronze replayable | Iceberg for shared lake tables | One copy of data; Iceberg + Snowflake-managed catalog |
| Modelling | Report-shaped tables | Conformed party/plan dims; C360 profile v1 | Data products per domain (customer, billing, network) | Federated domain products on shared standards |
| Governance | Manual grants, ad hoc masking | Classification tags + tag-based masking | Row access, audit dashboards, steward workflow | Policy-as-code, automated classification, certified products |
| AI | Isolated notebooks on extracts | Point-in-time feature sets in ML schema | Model gates and model cards in CI; scores served to warehouse | Semantic layer + Cortex/agents grounded on governed products |
| Ops | Vendor run-books | Run log, dbt tests, alerting | SLOs per product, cost per product | FinOps chargeback, automated anomaly detection |

**Decommissioning.** Each transition retires the legacy feeds it replaces, after a parallel run of at least one full billing cycle with reconciled row counts and revenue totals.

## 6. AWS ↔ local mapping (this repo)

| Capability | Production (AWS + Snowflake) | Local / CI stand-in |
|-----------|------------------------------|---------------------|
| Landing storage | S3 (SSE-KMS, versioning, lifecycle) | `data/landing` |
| Orchestration | MWAA / Astronomer (Airflow 3) | Airflow 3.1 `dag.test()` / docker compose |
| Streaming | MSK + Spark on EMR/Glue, or Snowpipe Streaming | PySpark Structured Streaming `availableNow` |
| Warehouse | Snowflake (Enterprise) | DuckDB (same dbt project) |
| ML | SageMaker training job (script mode) / Snowpark ML | scikit-learn in-process |
| Secrets | AWS Secrets Manager | env vars |
| Lineage / catalog | dbt docs + OpenLineage → DataHub / Snowflake Horizon | dbt docs |
