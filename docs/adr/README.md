# Architecture Decision Records

| ADR | Decision | Status |
|-----|----------|--------|
| [0001](0001-medallion-on-snowflake-with-dbt.md) | Medallion layers on Snowflake, transformations in dbt, portable to DuckDB for CI | Accepted |
| [0002](0002-open-table-format-iceberg.md) | Apache Iceberg (Snowflake-managed) for shared lake tables | Accepted for T2 |
| [0003](0003-ingestion-tooling.md) | Ingestion tooling: Airbyte + Snowpipe now, evaluate Openflow; Glue by exception | Accepted |
| [0004](0004-streaming-late-data.md) | Streaming CDRs: keep late data, dedupe in silver | Accepted |
| [0005](0005-tag-based-masking.md) | Tag-based masking and row access, applied from dbt metadata | Accepted |
| [0006](0006-ml-platform.md) | ML: SageMaker for training today, Snowpark ML / Model Registry for in-warehouse scoring | Proposed |
| [0007](0007-data-contracts.md) | Data contracts (ODCS-style YAML) enforced at ingestion and on published products | Accepted |

Template: Context, Options, Decision, Consequences, Evidence. Each ADR names how to reverse it.
