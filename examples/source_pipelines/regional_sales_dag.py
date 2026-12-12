"""Source DAG fixture for static analysis."""

from datetime import datetime, timezone

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="regional_sales",
    description="Aggregate completed sales by region.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["sales"],
) as dag:
    start = EmptyOperator(task_id="start")
    with TaskGroup(group_id="preflight") as preflight:
        announce = BashOperator(task_id="announce", bash_command="echo starting")
        ready = BashOperator(task_id="ready", bash_command="true")
        announce >> ready

    audit = BashOperator(task_id="audit", bash_command="pwd")
    aggregate = SparkSubmitOperator(
        task_id="aggregate",
        application="regional_sales_transform.py",
    )
    start >> [preflight, audit]
    [preflight, audit] >> aggregate
