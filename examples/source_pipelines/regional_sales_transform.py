"""Reference PySpark script for static analysis."""

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("regional-sales").getOrCreate()
orders = spark.read.option("header", True).csv("data/datasets/orders.csv")
regions = spark.read.format("json").load("data/datasets/regions.json")

result = (
    orders.select("region_id", "amount", "status")
    .where(F.col("status") == "completed")
    .withColumn("amount", F.col("amount").cast("double"))
    .fillna({"amount": 0.0})
    .join(regions, "region_id", "inner")
    .drop("status")
    .groupBy("region")
    .agg(F.sum("amount").alias("total_sales"))
    .orderBy("region")
)
result.write.mode("overwrite").parquet("data/generated/regional_sales")
