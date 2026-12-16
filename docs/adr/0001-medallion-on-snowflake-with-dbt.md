# ADR-0001: Medallion on Snowflake, transformations in dbt

**Context.** Pipelines are built by internal and vendor teams in three countries, and the logic is spread across tools. We need one modelling convention, reviewable as code, testable before release.

**Options.** (a) Stored procedures and tasks in Snowflake; (b) Spark jobs writing to Snowflake; (c) dbt on Snowflake (SQL plus Jinja, tests, contracts, docs and lineage).

**Decision.** (c). Use dbt with layers BRONZE → SILVER → GOLD → C360/ML. Write SQL with cross-database macros so the *same project* runs on DuckDB in CI, at zero cost and in seconds.

**Consequences.** + Lineage, docs, tests and contracts come from one artefact. + PR review is possible for every change. + Vendor teams follow the same paved road. − Two adapters must stay compatible; mitigated by using only `dbt.*` cross-database macros and CI on DuckDB with a manual Snowflake job. − Complex procedural logic (ML) stays in Python (ADR-0006).

**Evidence.** `dbt build` runs 61 nodes and passes on DuckDB. `dbt parse --target snowflake` resolves all relations to `DXP_DEV.*`.

**Reversal.** Models are plain SQL; they can be lifted into Dynamic Tables if dbt is retired.
