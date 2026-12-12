from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(dag_id="benchmark_daily_orders", schedule=None):
    transform = SparkSubmitOperator(task_id="transform", application="orders_task.py")
