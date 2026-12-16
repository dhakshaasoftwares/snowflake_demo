-- =====================================================================================
-- Serving patterns: secure data sharing + AI on governed data.
-- =====================================================================================
USE ROLE C360_TRANSFORMER;
USE WAREHOUSE C360_TRANSFORM_WH;
USE DATABASE DXP_DEV;

-- ---------- Secure sharing: aggregated, non-PII, k-anonymous view ---------------------
CREATE OR REPLACE SECURE VIEW C360.V_SHARE_SEGMENT_KPIS COMMENT = 'Partner share: no PII, min cell size 10' AS
SELECT segment, current_plan_code, churn_risk_band, age_band,
       COUNT(*) AS customers, ROUND(AVG(arpu_3m_sgd), 2) AS avg_arpu_sgd, ROUND(AVG(data_mb_30d), 0) AS avg_data_mb_30d
FROM C360.C360_CUSTOMER_PROFILE
WHERE customer_status = 'ACTIVE'
GROUP BY 1, 2, 3, 4
HAVING COUNT(*) >= 10;                                  -- suppress small cells (re-identification risk)

-- USE ROLE ACCOUNTADMIN;
-- CREATE SHARE DXP_PARTNER_KPIS;
-- GRANT USAGE ON DATABASE DXP_DEV TO SHARE DXP_PARTNER_KPIS;
-- GRANT USAGE ON SCHEMA DXP_DEV.C360 TO SHARE DXP_PARTNER_KPIS;
-- GRANT SELECT ON VIEW DXP_DEV.C360.V_SHARE_SEGMENT_KPIS TO SHARE DXP_PARTNER_KPIS;
-- ALTER SHARE DXP_PARTNER_KPIS ADD ACCOUNTS = <partner_org>.<partner_account>;

-- ---------- AI on governed data (Cortex) -------------------------------------------------
-- 1) Cortex Analyst (text-to-SQL) grounded on the semantic model: upload
--    snowflake/semantic_model_c360.yaml to a stage and point Cortex Analyst / Snowflake Intelligence at it.
-- CREATE STAGE IF NOT EXISTS C360.SEMANTIC_MODELS;
-- PUT file://snowflake/semantic_model_c360.yaml @C360.SEMANTIC_MODELS AUTO_COMPRESS = FALSE;
--    Masking + row access policies still apply to the generated SQL: the AI sees what the user may see.

-- 2) LLM enrichment of care tickets, inside the governance boundary (no data leaves Snowflake):
-- SELECT ticket_id, category,
--        SNOWFLAKE.CORTEX.CLASSIFY_TEXT(category || ' via ' || channel, ['billing dispute','network quality','device','other']):label::string AS intent
-- FROM GOLD.FCT_CARE_TICKETS LIMIT 20;

-- 3) Responsible-AI control: Cortex functions are gated by a role, not open to PUBLIC.
-- USE ROLE ACCOUNTADMIN;
-- REVOKE DATABASE ROLE SNOWFLAKE.CORTEX_USER FROM ROLE PUBLIC;
-- GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE C360_DATA_SCIENTIST;
