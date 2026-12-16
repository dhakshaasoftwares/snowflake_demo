# C360 domain data model

## 1. Conceptual model (business view)

```mermaid
erDiagram
  PARTY ||--o{ BILLING_ACCOUNT : "is billed via"
  PARTY ||--o{ INTERACTION : "contacts us via"
  BILLING_ACCOUNT ||--o{ SUBSCRIPTION : holds
  SUBSCRIPTION }o--|| PRODUCT_PLAN : "is on"
  SUBSCRIPTION ||--o{ USAGE_EVENT : generates
  BILLING_ACCOUNT ||--o{ INVOICE : receives
  INVOICE }o--|| PRODUCT_PLAN : "charges for"
```

* **Party**: a person or organisation we have a relationship with (consumer or SME). It is the C360 anchor. One party can have many accounts and subscriptions across systems.
* **Billing account / Subscription (MSISDN)**: the commercial and service relationship.
* **Product plan**: what is sold. It versions over time (price changes).
* **Usage event**: network activity (data, voice, SMS, roaming).
* **Invoice**: the financial relationship.
* **Interaction**: care tickets and other touchpoints.

This aligns with the TM Forum SID *Party / Customer / Product / Service / Usage* ABEs, so it can map to an enterprise model without re-keying.

## 2. Logical model (warehouse)

| Entity | Grain | Key | History | Model |
|--------|-------|-----|---------|-------|
| Party (customer) | party × version | `customer_sk` (surrogate); `party_id` (durable) | SCD2 from CDC (ordered by LSN) | `gold.dim_customer` |
| Party cross-reference | party × billing account × MSISDN | `billing_account_id` | current | `silver.int_party_xref` |
| Product plan | plan × version | `plan_sk` | SCD2 on catalogue changes | `gold.dim_plan` |
| Daily usage | date × MSISDN × event type | composite | incremental, 3-day late window | `gold.fct_usage_daily` |
| Invoice | invoice | `invoice_id` | restatements: latest delivery | `gold.fct_invoices` |
| Care ticket | ticket | `ticket_id` | latest state | `gold.fct_care_tickets` |
| **C360 profile** (product) | party (current) | `party_id` | snapshot as of date | `c360.c360_customer_profile` |
| Churn features (product) | party at cutoff | `party_id` | point-in-time | `ml.ml_churn_features` |

### Key design choices

* **Durable party key.** `party_id = md5(crm_customer_id)` is stable across rebuilds and environments, and carries no meaning (no PII in keys). If the master shifts from CRM to an MDM hub, only `int_party_xref` changes.
* **Identity resolution is explicit and explainable.** Each link records `match_rule` and `match_confidence`. Rule 1 is an exact normalised email match; rule 2 is MSISDN to normalised phone (this rescues the 3% of accounts registered with a different email). A probabilistic matcher can be added as rule 3 without changing consumers.
* **SCD2 ordered by commit sequence (LSN), not arrival.** The demo includes a deliberately late, stale CDC event. The test `test_cdc_late_event_did_not_overwrite_current_state` shows it becomes history, not current state.
* **Point-in-time features.** Features use only data available at `feature_cutoff_date`. Late payments are evaluated *as of* the cutoff, and CSAT counts only if the ticket was resolved by then. The label is churn *after* the cutoff. This removes target leakage.

## 3. Physical design notes (Snowflake)

* Schemas per layer; environments per database (`DXP_DEV/TEST/PROD`), so contracts name stable objects.
* `fct_usage_daily`: incremental `delete+insert` on (`event_date`, `msisdn`, `event_type`). At production volume, add `cluster_by = ['event_date']` and consider Iceberg storage for Spark/SageMaker access.
* Contracted product tables are rebuilt atomically (`CREATE OR REPLACE`). The governance post-hook re-applies tags, the row access policy and grants in the same run.
* Bronze tables are created from file schemas (`INFER_SCHEMA` + `ENABLE_SCHEMA_EVOLUTION`). Breaking changes are still blocked upstream by the contract check.

## 4. Data product: `c360_customer_profile`

| Aspect | Definition |
|--------|-----------|
| Owner | DXP Data (customer domain). Steward: customer data steward |
| Contract | `contracts/c360_customer_profile.yaml`, enforced by dbt (column names and types) |
| Versioning | dbt model versions; v2 runs in parallel as `_v2` for 90 days before v1 is deprecated |
| SLOs | Freshness 26 h; unique / not-null `party_id`; `churn_risk_band` in {LOW, MEDIUM, HIGH}; less than 1% missing plan |
| Access | `C360_ANALYST`, `C360_DATA_SCIENTIST`, `C360_SME_PARTNER_ANALYST` (SME rows only). PII is tokenised for all of them unless `C360_PII_READER` is added |
| Consumers | Declared as dbt exposures (retention dashboard, churn model), giving impact analysis before change |
| Semantic | Metrics in `dbt/models/semantic` and `snowflake/semantic_model_c360.yaml` |
