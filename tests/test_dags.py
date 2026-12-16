"""DAG integrity: imports cleanly, expected shape, safe defaults. Skipped when Airflow isn't installed."""
import pytest

from c360.config import REPO_ROOT

airflow = pytest.importorskip("airflow")


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models.dagbag import DagBag

    return DagBag(dag_folder=str(REPO_ROOT / "orchestration" / "dags"), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_daily_dag_shape(dagbag):
    dag = dagbag.dags["c360_dxp_daily"]
    ids = {t.task_id for t in dag.tasks}
    assert {"ingest.crm_customers_cdc", "ingest.billing_invoices_file", "ingest.usage_events_stream_catchup",
            "ingest.product_plans_api", "ingest.care_tickets_api", "dbt_build_silver",
            "dbt_build_gold_and_products", "train_and_score_churn"} <= ids
    gold = dag.get_task("dbt_build_gold_and_products")
    assert "dbt_build_silver" in gold.upstream_task_ids
    assert dag.max_active_runs == 1 and not dag.catchup


def test_every_task_retries_and_has_timeout(dagbag):
    for dag in dagbag.dags.values():
        for t in dag.tasks:
            assert t.retries >= 1, (dag.dag_id, t.task_id)
            assert t.execution_timeout is not None, (dag.dag_id, t.task_id)
