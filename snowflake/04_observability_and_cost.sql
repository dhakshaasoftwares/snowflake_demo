-- =====================================================================================
-- DataOps, audit and FinOps queries (ACCOUNT_USAGE has up to ~45 min latency).
-- =====================================================================================
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE C360_BI_WH;

-- Credits by warehouse, last 30 days (cost per workload: load vs transform vs BI)
SELECT warehouse_name, ROUND(SUM(credits_used), 2) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP()) AND warehouse_name LIKE 'C360%'
GROUP BY 1 ORDER BY 2 DESC;

-- Most expensive dbt models (query_tag set in profiles.yml)
SELECT REGEXP_SUBSTR(query_text, 'create or replace .* table ([A-Za-z0-9_.]+)', 1, 1, 'ie', 1) AS model,
       COUNT(*) runs, ROUND(SUM(total_elapsed_time) / 1000, 1) AS seconds,
       ROUND(SUM(bytes_scanned) / POWER(1024, 3), 2) AS gb_scanned
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE query_tag = 'dbt_c360' AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY seconds DESC LIMIT 20;

-- Who read PII columns (audit trail for PDPA / ISO 27001)
SELECT ah.query_start_time, ah.user_name, obj.value:"objectName"::string AS object_name, col.value:"columnName"::string AS column_name
FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
     LATERAL FLATTEN(ah.base_objects_accessed) obj,
     LATERAL FLATTEN(obj.value:"columns") col
JOIN SNOWFLAKE.ACCOUNT_USAGE.TAG_REFERENCES tr
  ON tr.object_name = SPLIT_PART(obj.value:"objectName"::string, '.', 3)
 AND tr.column_name = col.value:"columnName"::string
 AND tr.tag_name = 'PII_TYPE'
WHERE ah.query_start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY 1 DESC LIMIT 100;

-- Coverage: every PII-tagged column has a masking policy in effect (should return 0 rows)
SELECT tr.object_database, tr.object_schema, tr.object_name, tr.column_name
FROM SNOWFLAKE.ACCOUNT_USAGE.TAG_REFERENCES tr
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.POLICY_REFERENCES pr
  ON pr.ref_entity_name = tr.object_name AND pr.ref_column_name = tr.column_name
WHERE tr.tag_name = 'PII_TYPE' AND tr.domain = 'COLUMN' AND tr.object_deleted IS NULL
  AND pr.policy_name IS NULL;
-- NB: tag-based policies show up in POLICY_REFERENCES with TAG_NAME populated.

-- Pipeline health from the run log (DataOps SLO: reject rate & failures)
SELECT dataset, pattern, COUNT(*) runs, SUM(IFF(status <> 'SUCCESS', 1, 0)) failed_runs,
       MAX(reject_pct) worst_reject_pct
FROM DXP_DEV.OPS.OPS_INGESTION_RUNS GROUP BY 1, 2 ORDER BY 1;
