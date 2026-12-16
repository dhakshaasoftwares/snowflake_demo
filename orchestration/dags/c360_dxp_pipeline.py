"""DXP Data - C360 daily pipeline (Airflow 3 / Task SDK).

  ingest (5 sources, 4 patterns, in parallel) -> [load to Snowflake] -> dbt silver -> dbt gold + data product
  -> ML train / score with responsible-AI gates -> run report -> emits Asset for downstream consumers

Paved-road conventions every DAG in the platform follows:
  * tasks are thin wrappers over library code in src/c360 (testable without Airflow);
  * every task is idempotent (manifests, cursors, checkpoints, delete+insert) so retries are safe;
  * contract breaches fail fast (ContractBreach) and the run never publishes partial data;
  * the published data product is an Asset, so consumers schedule on data, not on clocks.

Target selection: Airflow Variable `c360_target` = local (DuckDB) | snowflake.
API sources: set Variable `c360_use_airbyte` = true to run the Airbyte connections instead
(apache-airflow-providers-airbyte, AirbyteTriggerSyncOperator); the library path is the default.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, Asset, TaskGroup, Variable, task

C360_PROFILE = Asset("snowflake://dxp/C360/C360_CUSTOMER_PROFILE")
CHURN_SCORES = Asset("snowflake://dxp/ML/CHURN_SCORES")

default_args = {
    "owner": "dxp-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}


def _paths():
    from c360.config import default_paths

    return default_paths()


def _target() -> str:
    return Variable.get("c360_target", default="local")


with DAG(
    dag_id="c360_dxp_daily",
    description="C360 data product: ingest -> model -> govern -> score -> publish",
    schedule="0 22 * * *",            # 06:00 SGT
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["dxp", "c360", "data-product", "tier-1"],
    doc_md=__doc__,
) as dag:

    with TaskGroup("ingest", tooltip="Contract-validated landing to bronze") as ingest:

        @task(task_id="crm_customers_cdc")
        def crm_cdc():
            from c360.ingest.cdc_ingest import ingest_crm_cdc
            return ingest_crm_cdc(_paths())

        @task(task_id="billing_invoices_file")
        def billing_files():
            from c360.ingest.file_ingest import ingest_billing_files
            return ingest_billing_files(_paths())

        @task(task_id="usage_events_stream_catchup")
        def usage_stream():
            # The 15-min streaming DAG normally keeps this current; this availableNow run guarantees
            # the daily build sees every event that landed before the cut-off.
            from c360.ingest.stream_ingest import ingest_usage_stream
            return ingest_usage_stream(_paths())

        @task(task_id="product_plans_api")
        def plans_api():
            from c360.ingest.api_ingest import ingest_api
            return ingest_api(_paths(), "product_plans")

        @task(task_id="care_tickets_api")
        def tickets_api():
            from c360.ingest.api_ingest import ingest_api
            return ingest_api(_paths(), "care_tickets")

        crm_cdc(); billing_files(); usage_stream(); plans_api(); tickets_api()

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def target_is_snowflake() -> bool:
        return _target().startswith("snowflake")

    @task
    def load_bronze_to_snowflake():
        from c360.snowflake_loader import load_bronze
        return load_bronze(_paths())

    @task(trigger_rule="none_failed")
    def dbt_build_silver():
        from c360.pipeline import dbt
        dbt(_paths(), "build", "--select", "staging", "intermediate", "--fail-fast",
            target=_target())

    @task(outlets=[C360_PROFILE])
    def dbt_build_gold_and_products():
        from c360.pipeline import dbt
        p = _paths()
        dbt(p, "build", "--select", "marts", "ops", "semantic", "--fail-fast", target=_target())
        dbt(p, "docs", "generate", target=_target())

    @task(outlets=[CHURN_SCORES])
    def train_and_score_churn():
        if _target().startswith("snowflake"):
            # On Snowflake the same pipeline runs as a SageMaker training job / Snowpark ML; see ADR-0006.
            return {"skipped": "scored by SageMaker/Snowpark in the snowflake target"}
        from c360.pipeline import step_ml
        return step_ml(_paths())

    @task(trigger_rule="all_done")
    def publish_run_report():
        from c360.observability import build_report
        return build_report(_paths())

    gate = target_is_snowflake()
    load = load_bronze_to_snowflake()
    silver = dbt_build_silver()
    gold = dbt_build_gold_and_products()
    ml = train_and_score_churn()

    ingest >> gate >> load >> silver
    ingest >> silver
    silver >> gold >> ml >> publish_run_report()


with DAG(
    dag_id="c360_usage_stream_15m",
    description="Micro-batch the network usage stream into bronze every 15 minutes",
    schedule=timedelta(minutes=15),
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,                # Structured Streaming checkpoints must not run concurrently
    default_args={**default_args, "retries": 3, "execution_timeout": timedelta(minutes=12)},
    tags=["dxp", "streaming", "network"],
) as stream_dag:

    @task
    def usage_micro_batch():
        from c360.ingest.stream_ingest import ingest_usage_stream
        return ingest_usage_stream(_paths())

    usage_micro_batch()


with DAG(
    dag_id="c360_retention_activation",
    description="Example consumer: runs when the C360 profile and churn scores are refreshed",
    schedule=(C360_PROFILE & CHURN_SCORES),
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["dxp", "consumer"],
) as consumer_dag:

    @task
    def export_high_risk_segment():
        import duckdb

        from c360.config import default_paths
        p = default_paths()
        con = duckdb.connect(str(p.warehouse), read_only=True)
        n = con.execute("""select count(*) from c360.c360.c360_customer_profile
                           where churn_risk_band = 'HIGH' and customer_status = 'ACTIVE'""").fetchall()[0][0]
        return {"high_risk_active_customers": n}

    export_high_risk_segment()
