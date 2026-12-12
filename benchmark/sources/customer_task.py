from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("benchmark-customers").getOrCreate()
customers = spark.read.json("inputs/customers.json")
accounts = spark.read.json("inputs/accounts.json")
snapshot = customers.join(accounts, "id", "inner").where(F.col("active")).select("id", "region")
snapshot.write.mode("overwrite").parquet("output/customers")
