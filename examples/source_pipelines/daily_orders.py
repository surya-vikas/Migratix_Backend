"""Reference source DAG using synthetic order rows."""

from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False)
def daily_orders():
    @task
    def summarize_orders() -> list[dict]:
        from pyspark.sql import SparkSession, functions as F

        spark = SparkSession.builder.master("local[1]").appName("daily-orders").getOrCreate()
        try:
            orders = spark.createDataFrame(
                [("east", "completed", 25), ("east", "cancelled", 10), ("west", "completed", 30)],
                ["region", "status", "amount"],
            )
            summary = (
                orders.filter(F.col("status") == "completed")
                .groupBy("region")
                .agg(F.sum("amount").alias("total"))
                .orderBy("region")
            )
            return [row.asDict() for row in summary.collect()]
        finally:
            spark.stop()

    summarize_orders()


daily_orders()
