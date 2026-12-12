"""Reference source DAG using synthetic customer and account rows."""

from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False)
def customer_snapshot():
    @task
    def select_active_customers() -> list[dict]:
        from pyspark.sql import SparkSession, functions as F

        spark = SparkSession.builder.master("local[1]").appName("customer-snapshot").getOrCreate()
        try:
            customers = spark.createDataFrame([(1, "east"), (2, "west")], ["id", "region"])
            accounts = spark.createDataFrame([(1, True), (2, False)], ["id", "active"])
            snapshot = customers.join(accounts, "id").filter(F.col("active")).orderBy("id")
            return [row.asDict() for row in snapshot.collect()]
        finally:
            spark.stop()

    select_active_customers()


customer_snapshot()
