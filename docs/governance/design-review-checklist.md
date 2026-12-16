# DXP Data Design Authority: design review checklist

Use for any *material* design: a new source, a new data product, a breaking change, a new tool, or anything touching PII or partner data. Outcome: **Approved / Approved with conditions / Exception (with expiry + owner) / Rejected**, recorded as an ADR or a decision log entry.

## 1. Fit & scope
- [ ] Business outcome and consumer named; data product boundary (grain, owner, consumers) is explicit
- [ ] Reuses a paved-road pattern (file / CDC / streaming / API). Any deviation is justified and logged as architecture debt
- [ ] Entities conform to the domain model (party, account, subscription, product, usage, invoice, interaction)

## 2. Contract & quality
- [ ] Source contract exists: schema, PK, rules, classification, SLA, owner and steward
- [ ] Reject handling: quarantine plus `max_reject_pct`; schema breach fails the batch
- [ ] dbt tests on keys, relationships, accepted values, SCD2 integrity, %-failing SLOs
- [ ] Published outputs have an enforced contract, a version and a deprecation plan

## 3. Security & privacy
- [ ] Every PII column classified and tagged (CI gate green); masking verified as a non-PII role
- [ ] Least privilege: functional roles, no PUBLIC, service roles use key-pair auth; no secrets in code
- [ ] Row-level entitlements where data is partner- or segment-restricted
- [ ] Cross-border / partner sharing reviewed by Legal/Risk; shares use secure, aggregated, k-anonymous views

## 4. Resilience & operability
- [ ] Idempotent and replayable (manifest / cursor / checkpoint / delete+insert); retries with backoff
- [ ] RPO/RTO stated; bronze replay and Time Travel retention match them
- [ ] Run metrics emitted (rows in/out/rejected); alerts on failure, SLA breach, freshness
- [ ] Runbook and Day-2 owner named (engineering lead)

## 5. Performance & cost
- [ ] Volume and growth estimate; incremental strategy and late-data window chosen
- [ ] Warehouse sizing per workload; auto-suspend; resource monitor; `query_tag` for chargeback
- [ ] TCO compared with at least one alternative for any new tool

## 6. AI use
- [ ] Features point-in-time correct; label leakage reviewed
- [ ] No direct identifiers in features; fairness attribute and tolerance defined
- [ ] Model card (intended and out-of-scope uses); release gates in CI
- [ ] For LLM/agent use: grounded on the semantic layer; policies apply to generated SQL; Cortex access role-gated

## 7. Lineage & metadata
- [ ] Sources, models and exposures documented in dbt; lineage visible end to end
- [ ] Glossary terms and metrics defined once in the semantic layer
