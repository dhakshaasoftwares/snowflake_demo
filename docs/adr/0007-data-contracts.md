# ADR-0007: Data contracts

**Context.** Upstream changes (renamed columns, new codes, negative amounts) break pipelines silently and are found by consumers. Vendor-built sources often have undocumented semantics.

**Decision.** Every source and every published product has a contract (`contracts/*.yaml`, ODCS v3-style): owner, steward, schema and types, primary key, rules (required, pattern, allowed values, min/max), classification/PII, SLA (freshness, `max_reject_pct`), and ingestion pattern.

* **At ingestion:** row-level validation; failing rows go to quarantine with reasons. If the reject rate exceeds the SLA, the batch fails (`ContractBreach`) and nothing is loaded. A missing column is a schema breach, so the whole batch fails.
* **On products:** dbt `contract: {enforced: true}` blocks column or type drift. Breaking changes need a new model version and a 90-day parallel run.
* **Change process:** contracts are changed by PR, approved by the producer owner and the DXP design authority; consumers are found via dbt exposures.

**Evidence.** `tests/test_contracts.py` (rules, SLA breach, schema breach) and `test_profile_matches_published_contract`.
