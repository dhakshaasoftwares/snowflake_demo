# ADR-0005: Tag-based masking and row access, driven by dbt metadata

**Context.** PII appears in many models (staging, history, dimensions, products). Per-table masking policies drift and are forgotten when new columns appear. Cybersecurity/ISO and Legal need provable coverage.

**Decision.** Classification lives in the contract. It is copied to dbt column `meta` and applied as Snowflake tags by a post-hook (`macros/governance.sql`). Masking policies attach to the **tag** (`PII_TYPE`), so tagging is what masks a column. The row access policy (segment entitlements) and least-privilege grants come from model `meta`. The post-hook re-applies them on every rebuild.

**Controls.**
* Direct identifiers → deterministic token (`tok_…`): joinable for analytics, not reversible. National IDs → redacted. DOB → year.
* `C360_PII_READER` is an add-on role granted by approval. The dbt service role has it (it needs raw values for identity resolution); consumers do not.
* CI gate: `test_pii_columns_are_tagged_everywhere` fails if any built table has a contract-PII column without a tag.
* Audit: access-history query and policy-coverage query in `snowflake/04_observability_and_cost.sql`.

**Consequences.** + Coverage by construction; a new PII column is protected the moment it is tagged. − Needs Enterprise edition. − Tokenisation salt must move to a secret-backed function in production.

**Evidence.** On DuckDB the hook writes the exact Snowflake statements to `ops.governance_plan` (67 statements across 9 models). Tests assert the tag, row-access and grant statements. Writing this plan caught a real defect: an unquoted YAML `on:` key parsed as boolean.
