# ADR-0002: Apache Iceberg for shared lake tables

**Context.** Spark (EMR/Glue), SageMaker and Athena need the same high-volume data (CDRs) that Snowflake serves. Copying it costs storage, creates drift, and doubles the governance surface.

**Options.** (a) Snowflake native tables plus unload to S3; (b) Snowflake-managed Iceberg tables on S3; (c) externally managed Iceberg (Glue catalog) read by Snowflake; (d) Delta Lake.

**Decision.** (b) for tables with non-Snowflake consumers (usage events and features). Native tables stay for everything else. Expose them through the Snowflake Horizon Iceberg REST catalog / Open Catalog for external engines.

**Consequences.** + One copy; open format; engine choice stays open. + Snowflake keeps governance (masking applies to Iceberg tables queried in Snowflake). − External engines bypass Snowflake policies, so external access goes through the catalog with Lake Formation / role-scoped credentials and only to non-PII or tokenised tables. − Some features (e.g. certain clustering) differ from native tables.

**Evidence / TCO.** Storage moves from Snowflake to S3 rates for the largest tables. Compute is unchanged for Snowflake queries. It removes nightly unload jobs. Prototype: `snowflake/02_ingestion_patterns.sql` (Iceberg section); the local bronze is already Parquet.

**Reversal.** Iceberg to native is a CTAS.
