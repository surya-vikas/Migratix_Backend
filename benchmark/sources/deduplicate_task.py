from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("benchmark-unsupported").getOrCreate()
rows = spark.read.json("inputs/duplicates.json")
unique = rows.dropDuplicates(["id"]).select("id", "value")
unique.write.mode("overwrite").parquet("output/unique")
