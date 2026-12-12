from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("benchmark-daily-orders").getOrCreate()
orders = spark.read.option("header", True).csv("inputs/orders.csv")
totals = (
    orders.filter(F.col("status") == "completed")
    .withColumn("amount", F.col("amount").cast("double"))
    .groupBy("region")
    .agg(F.sum("amount").alias("total"))
    .select("region", "total")
)
totals.write.mode("overwrite").parquet("output/daily_orders")
