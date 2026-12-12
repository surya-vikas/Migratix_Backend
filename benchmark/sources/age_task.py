"""Adapt the Apache Spark age projection example to a Parquet output."""

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("benchmark-public-age-increment").getOrCreate()
people = spark.read.json("inputs/people.json")
projected = people.select("name", (F.col("age") + 1).alias("age_next"))
projected.write.mode("overwrite").parquet("output/ages")
