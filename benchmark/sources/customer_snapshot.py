from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.empty import EmptyOperator

with DAG(dag_id="benchmark_customer_snapshot", schedule=None):
    start = EmptyOperator(task_id="start")
    customers_ready = EmptyOperator(task_id="customers_ready")
    accounts_ready = EmptyOperator(task_id="accounts_ready")
    transform = SparkSubmitOperator(task_id="transform", application="customer_task.py")
    start >> [customers_ready, accounts_ready]
    [customers_ready, accounts_ready] >> transform
