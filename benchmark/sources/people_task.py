"""Adapt the Apache Spark basic SQL example to a Parquet output."""

from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("benchmark-public-people").getOrCreate()
people = spark.read.json("inputs/people.json")
adults = people.filter(F.col("age") > 21).select("name", "age")
adults.write.mode("overwrite").parquet("output/adults")
