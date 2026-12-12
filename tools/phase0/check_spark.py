import argparse
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--delta", action="store_true", help="also round-trip a Delta table")
    args = parser.parse_args()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    with TemporaryDirectory(prefix="etl-phase0-") as directory:
        root = Path(directory)
        builder = (
            SparkSession.builder.master("local[1]")
            .appName("phase-0-environment")
            .config("spark.driver.memory", "512m")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", (root / "warehouse").as_uri())
        )
        if args.delta:
            ivy_settings = root / "ivysettings.xml"
            ivy_settings.write_text(
                '<ivysettings><settings defaultResolver="central"/><resolvers>'
                '<ibiblio name="central" m2compatible="true" '
                'root="https://repo.maven.apache.org/maven2/"/>'
                '</resolvers></ivysettings>',
                encoding="utf-8",
            )
            builder = configure_spark_with_delta_pip(
                builder.config("spark.jars.ivySettings", str(ivy_settings))
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            )

        spark = builder.getOrCreate()
        try:
            spark.sparkContext.setLogLevel("WARN")
            assert spark.sparkContext.parallelize([2], 1).map(lambda value: value * 2).collect() == [4]

            csv_input = root / "input.csv"
            csv_input.write_text("id,amount\n1,10\n1,20\n2,0\n", encoding="utf-8")
            json_input = root / "groups.json"
            json_input.write_text('{"id":1,"group":"a"}\n{"id":2,"group":"b"}\n', encoding="utf-8")

            amounts = spark.read.option("header", True).csv(str(csv_input)).select(
                F.col("id").cast("long"), F.col("amount").cast("int")
            )
            groups = spark.read.json(str(json_input))
            output = (
                amounts.filter(F.col("amount") > 0)
                .join(groups, "id")
                .groupBy("group")
                .agg(F.sum("amount").alias("total"))
            )
            assert output.collect() == [("a", 30)]

            csv_output = str(root / "csv")
            parquet_output = str(root / "parquet")
            output.write.option("header", True).csv(csv_output)
            output.write.parquet(parquet_output)
            from_csv = spark.read.option("header", True).schema(output.schema).csv(csv_output)
            from_parquet = spark.read.parquet(parquet_output)
            assert from_csv.exceptAll(from_parquet).count() == 0
            assert from_parquet.exceptAll(from_csv).count() == 0
            if args.delta:
                delta_output = str(root / "delta")
                output.write.format("delta").save(delta_output)
                assert spark.read.format("delta").load(delta_output).collect() == [("a", 30)]
                print("Delta Lake round-trip passed")
            print(f"Spark {spark.version} CSV/JSON/Parquet and dataset comparison passed")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
