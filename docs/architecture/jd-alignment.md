# Mapping: Senior Principal Data Architect (DXP Data) → this repository

What each accountability looks like as a concrete, reviewable artefact.

| JD accountability / responsibility | Evidence in this repo |
|-----------------------------------|------------------------|
| **Architecture strategy**: target and reference architecture, principles, transition states, roadmap | `docs/architecture/reference-architecture.md` (10 principles, logical architecture, current → T1 → T2 → target, decommissioning rule) |
| **Data models and products**: domain models, semantic structures, data contracts, C360 | `docs/architecture/data-model.md` (conceptual, logical, physical; SID-aligned party model); `c360_customer_profile` (versioned, contract-enforced, owned, exposures); semantic layer (dbt SL + Cortex Analyst YAML) |
| **Design authority and governance**: approve designs, exceptions, architecture debt; security, privacy, quality, lineage designed in | `docs/governance/design-review-checklist.md`; ADRs; tag-based masking + row access + grants derived from metadata; CI gates |
| **Standards and paved roads**: ingestion, storage, modelling, serving, metadata, AI | `src/c360/ingest/*` (file, CDC, streaming, API) with shared contract, quarantine, run log and state; medallion conventions; DAG template; serving via shares and the semantic layer |
| **Reference patterns**: batch, CDC, streaming, file; orchestration; warehouse/lakehouse; sharing; metadata/lineage | Pattern catalogue §3; Airflow 3 DAGs with Assets (data-aware scheduling); Iceberg ADR; `03_sharing_and_ai.sql`; dbt docs lineage |
| **Assurance and operability**: correctness, security, resilience, scale, observability, cost | 31 automated tests; idempotency/replay tests; `ops_ingestion_runs`; `run_report.json`; resource monitors; cost/audit SQL |
| **Technology evolution**: AWS, Snowflake, ingestion, open formats, semantic/knowledge layers, AI; evidence, TCO, risks | ADR-0002 (Iceberg), ADR-0003 (Airbyte vs Openflow vs Glue/DMS), ADR-0006 (SageMaker vs Snowpark ML) |
| **AI/ML and agentic use**: AI-ready data, semantic grounding, responsible-AI controls | Point-in-time PII-free features; model gates (privacy, quality, fairness) and model card; Cortex Analyst semantic model; Cortex role-gating |
| **Hands-on SQL & Python** to profile, prototype and review | All of it runs: `make run` and `make test` |
| **Airflow, Airbyte, NiFi/Openflow, Glue** | Airflow 3.1 DAGs verified with `dag.test()`; Airbyte switch in DAG; Openflow/Glue in ADR-0003 |
| **Telecommunications / Customer 360** | CDRs, MSISDN, billing cycles, plans, care; identity resolution across CRM and billing; churn |

## Talking points (how an architect would present it)
1. **Contracts make vendor-augmented delivery safe.** Any team or tool is acceptable if it lands to the same contract, run log and quarantine semantics. That is how you move ownership from vendors to internal teams without losing quality.
2. **Governance is a by-product of the build, not a gate after it.** Tag once in metadata; masking, row access and grants follow; CI proves coverage.
3. **One project, two engines.** DuckDB CI gives every PR a full end-to-end run in about 30 s at zero cost; Snowflake is the system of record.
4. **AI readiness is a data property:** point-in-time features, no PII, a semantic layer for grounding, and gates that stop a model shipping.
5. **Trade-offs are explicit.** Each ADR states the options, the reversal path and the evidence.
