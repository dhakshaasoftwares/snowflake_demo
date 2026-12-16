# ADR-0003: Ingestion tooling

**Context.** The platform's ingestion includes Datapipe (an Airbyte + Airflow ingestion solution). The source mix covers SaaS/REST APIs, OLTP databases needing CDC, file drops and Kafka streams. Snowflake Openflow (managed NiFi) is now an option.

| Option | Strengths | Weaknesses | Fit |
|--------|-----------|------------|-----|
| Airbyte (self-hosted / Cloud) | 300+ connectors, incremental + dedupe modes, Airflow provider | Ops burden self-hosted; CDC less mature than Debezium | APIs, SaaS |
| Snowpipe / Snowpipe Streaming | Serverless, cheap per-file, seconds latency (streaming) | Snowflake-only target | Files, Kafka |
| Openflow (NiFi) | Managed in Snowflake, CDC + unstructured, visual flows | Newer; skills; cost model to validate | Candidate to consolidate |
| AWS Glue / DMS | Native AWS, DMS strong for CDC | Code-heavy (Glue); DMS ops | Exceptions, DB CDC |
| Debezium on MSK Connect | Best-in-class CDC semantics | Kafka ops | Systems of record |

**Decision.** Keep Airbyte for API/SaaS (Airflow triggers syncs; Variable `c360_use_airbyte`). Use Snowpipe for files and Snowpipe Streaming / Kafka connector for streams. Use DMS or Debezium for CDC. **Run an Openflow evaluation** on two sources (one CDC, one API) against criteria: connector coverage, CDC ordering guarantees, cost per GB, ops effort, governance integration.

**Consequences.** Every tool must meet the same contract: land into BRONZE with audit columns, emit a run record, honour `max_reject_pct`. That makes tools swappable. The reference code in `src/c360/ingest` defines the behaviour any tool must reproduce.
