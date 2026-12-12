from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(dag_id="benchmark_public_age_increment", schedule=None):
    transform = SparkSubmitOperator(task_id="transform", application="age_task.py")
