-- =====================================================================================
-- Governance-by-design: classification tags + TAG-BASED masking + row access.
-- Policies attach to TAGS, not tables, so dbt tagging a column (macros/governance.sql) is what
-- protects it - a new PII column is masked the moment it is tagged, with zero per-table work.
-- Requires Enterprise edition (trial accounts are Enterprise by default).
-- =====================================================================================
USE ROLE C360_GOVERNANCE_ADMIN;
USE WAREHOUSE C360_BI_WH;

CREATE TAG IF NOT EXISTS GOVERNANCE.TAGS.DATA_CLASSIFICATION
  ALLOWED_VALUES 'public', 'internal', 'confidential', 'restricted'
  COMMENT = 'Information classification (mirrors data contracts)';
CREATE TAG IF NOT EXISTS GOVERNANCE.TAGS.PII_TYPE
  ALLOWED_VALUES 'direct', 'quasi', 'national_id'
  COMMENT = 'Personal data category (PDPA)';

-- Strings: direct identifiers -> deterministic token (joinable, not reversible); national IDs -> redacted.
-- Production: replace the literal salt with an external tokenisation function or a secret-backed UDF.
CREATE MASKING POLICY IF NOT EXISTS GOVERNANCE.POLICIES.MASK_PII_STRING AS (val STRING) RETURNS STRING ->
  CASE
    WHEN IS_ROLE_IN_SESSION('C360_PII_READER') THEN val
    WHEN SYSTEM$GET_TAG_ON_CURRENT_COLUMN('GOVERNANCE.TAGS.PII_TYPE') = 'national_id' THEN '*** RESTRICTED ***'
    WHEN SYSTEM$GET_TAG_ON_CURRENT_COLUMN('GOVERNANCE.TAGS.PII_TYPE') = 'direct'
      THEN 'tok_' || LEFT(SHA2(val || '::c360-demo-salt', 256), 24)
    ELSE val
  END
  COMMENT = 'Tag-driven masking for PII strings';

-- Dates (date of birth): generalise to year for everyone without PII access.
CREATE MASKING POLICY IF NOT EXISTS GOVERNANCE.POLICIES.MASK_PII_DATE AS (val DATE) RETURNS DATE ->
  CASE WHEN IS_ROLE_IN_SESSION('C360_PII_READER') THEN val ELSE DATE_TRUNC('YEAR', val) END;

ALTER TAG GOVERNANCE.TAGS.PII_TYPE SET
  MASKING POLICY GOVERNANCE.POLICIES.MASK_PII_STRING,
  MASKING POLICY GOVERNANCE.POLICIES.MASK_PII_DATE;

-- Row access: entitlement mapping table (owned by governance, maintained by stewards).
CREATE TABLE IF NOT EXISTS GOVERNANCE.POLICIES.SEGMENT_ENTITLEMENTS (role_name STRING, segment STRING);
MERGE INTO GOVERNANCE.POLICIES.SEGMENT_ENTITLEMENTS t
USING (SELECT * FROM VALUES ('C360_ANALYST','CONSUMER'), ('C360_ANALYST','SME'),
                            ('C360_DATA_SCIENTIST','CONSUMER'), ('C360_DATA_SCIENTIST','SME'),
                            ('C360_SME_PARTNER_ANALYST','SME') AS v(role_name, segment)) s
ON t.role_name = s.role_name AND t.segment = s.segment
WHEN NOT MATCHED THEN INSERT (role_name, segment) VALUES (s.role_name, s.segment);

CREATE ROW ACCESS POLICY IF NOT EXISTS GOVERNANCE.POLICIES.RAP_CUSTOMER_SEGMENT AS (seg STRING) RETURNS BOOLEAN ->
  IS_ROLE_IN_SESSION('C360_TRANSFORMER')
  OR IS_ROLE_IN_SESSION('C360_ENGINEER')
  OR EXISTS (SELECT 1 FROM GOVERNANCE.POLICIES.SEGMENT_ENTITLEMENTS e
             WHERE IS_ROLE_IN_SESSION(e.role_name) AND e.segment = seg);

-- Let the dbt service apply tags and the row access policy (dbt post-hook re-applies them on every
-- rebuild, because CREATE OR REPLACE TABLE drops table-level policies).
-- (USAGE on database GOVERNANCE for C360_TRANSFORMER is granted in 00_platform_bootstrap.sql)
GRANT USAGE ON SCHEMA GOVERNANCE.TAGS TO ROLE C360_TRANSFORMER;
GRANT USAGE ON SCHEMA GOVERNANCE.POLICIES TO ROLE C360_TRANSFORMER;
GRANT APPLY ON TAG GOVERNANCE.TAGS.DATA_CLASSIFICATION TO ROLE C360_TRANSFORMER;
GRANT APPLY ON TAG GOVERNANCE.TAGS.PII_TYPE TO ROLE C360_TRANSFORMER;
GRANT APPLY ON ROW ACCESS POLICY GOVERNANCE.POLICIES.RAP_CUSTOMER_SEGMENT TO ROLE C360_TRANSFORMER;
GRANT SELECT ON TABLE GOVERNANCE.POLICIES.SEGMENT_ENTITLEMENTS TO ROLE C360_TRANSFORMER;

-- ---------- Verify (after dbt build --target snowflake) ------------------------------
-- USE ROLE C360_ANALYST;  SELECT email, full_name, segment FROM DXP_DEV.C360.C360_CUSTOMER_PROFILE LIMIT 5;  -- tokens
-- USE ROLE C360_SME_PARTNER_ANALYST; SELECT segment, COUNT(*) FROM DXP_DEV.C360.C360_CUSTOMER_PROFILE GROUP BY 1; -- SME only
-- SELECT * FROM TABLE(DXP_DEV.INFORMATION_SCHEMA.TAG_REFERENCES_ALL_COLUMNS('DXP_DEV.C360.C360_CUSTOMER_PROFILE', 'table'));
