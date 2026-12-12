"""Measure parsing, package generation, and full-row verification on fixed workloads."""

import argparse
import gc
import hashlib
import json
import os
import platform
import sqlite3
import subprocess
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import UUID

from pyspark.sql import SparkSession, functions as F

from backend.app.core.config import PROJECT_ROOT, Settings
from backend.app.schemas.verification import Rules, VerificationRequest, VerificationStatus
from backend.app.services.workspace import Workspace
from backend.app.verification.comparison import compare_outputs

SIZES = (500, 50_000, 500_000)
SPARK_OPTIONS = {
    "spark.driver.memory": "512m",
    "spark.ui.enabled": "false",
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.caseSensitive": "true",
    "spark.driver.bindAddress": "127.0.0.1",
    "spark.driver.host": "127.0.0.1",
}


def digest(value):
    return hashlib.sha256(value).hexdigest()


def result_id(result):
    data = result.model_dump(mode="json")
    return digest(json.dumps(data, sort_keys=True, allow_nan=False).encode())


def sample(operation, count, *, warm=True):
    if warm:
        operation()
    records = []
    for _ in range(count):
        started = perf_counter()
        operation()
        records.append(round(perf_counter() - started, 6))
    return {"samples_seconds": records, "median_seconds": median(records)}


def pipelines(root, iterations):
    workspace = Workspace(Settings(data_dir=root))
    examples = workspace.settings.examples_dir
    dag = "regional_sales_dag.py"
    script = "regional_sales_transform.py"
    dag_file, sidecar = (examples / dag).read_bytes(), (examples / script).read_bytes()
    scripts = [(script, sidecar)]
    serial = 0

    def upload_parse():
        nonlocal serial
        serial += 1
        record = workspace.pipelines.upload((dag, dag_file + f"\n# trial {serial}\n".encode()), scripts)
        parsed = workspace.pipelines.parse(record.id)
        if not parsed.analysis.valid:
            raise ValueError("The benchmark DAG did not parse.")

    upload = workspace.pipelines.upload((dag, dag_file), scripts)
    workspace.pipelines.parse(upload.id)

    def normalize():
        workspace.pipelines.workflow_ir(upload.id)

    def migrate():
        job = workspace.migrations.start(UUID(upload.id))
        if not job.summary or job.summary.migrated_tasks != job.summary.total_tasks:
            raise ValueError("The benchmark package could not be generated.")

    stats = {
        "upload_and_parse_distinct_bundles": sample(upload_parse, iterations),
        "repeated_workflow_ir": sample(normalize, iterations),
        "generate_package_same_pipeline": sample(migrate, iterations),
    }

    def verify():
        report = workspace.verification.run(VerificationRequest())
        if report.status != VerificationStatus.EQUIVALENT:
            raise ValueError(f"The benchmark verification failed: {report.message or report.status}")

    stats["local_worker_cold_start_and_verification"] = sample(verify, 2, warm=False)
    return stats


def write_frames(spark, root, size):
    keys = max(size // 8, 1)
    frame = spark.range(size, numPartitions=4)
    group = F.col("id") % keys
    amount = F.when(group % 11 != 0, (group % 1000).cast("double") / 4)
    category = F.repeat(F.concat(F.lit("g"), (group % 37).cast("string")), 4)

    def projection(value):
        return frame.select(group.alias("key"), value.alias("amount"), category.alias("category"))

    clean = projection(amount)
    changed = projection(F.when(F.col("id") % 97 == 0, F.lit(-100.0)).otherwise(amount))
    left, equal, right = root / "left", root / "equal", root / "changed"
    clean.write.parquet(str(left))
    clean.write.parquet(str(equal))
    changed.write.parquet(str(right))
    return left, equal, right


def comparisons(root, repeats):
    spark = SparkSession.builder.master("local[2]").appName("etl-phase10-performance").config(map=SPARK_OPTIONS).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.range(100).count()
        rows = []
        for size in SIZES:
            directory = root / str(size)
            directory.mkdir()
            left_path, equal_path, changed_path = write_frames(spark, directory, size)
            left = spark.read.parquet(str(left_path))
            changed = spark.read.parquet(str(changed_path))
            for label, target, target_path, expected in (
                ("equal", spark.read.parquet(str(equal_path)), equal_path, VerificationStatus.EQUIVALENT),
                ("changed", changed, changed_path, VerificationStatus.NOT_EQUIVALENT),
            ):
                fingerprints = set()

                def compare():
                    report = compare_outputs(left, target, output="controlled", rules=Rules())
                    if report.status != expected or report.source_rows != size or report.target_rows != size:
                        raise ValueError(f"Unexpected result for {label}/{size}.")
                    fingerprints.add(result_id(report))
                    return report

                gc.collect()
                timings = sample(compare, repeats)
                evidence = compare()
                if len(fingerprints) != 1:
                    raise ValueError(f"Verification output varied for {label}/{size}.")
                rows.append({
                    "rows_per_side": size, "variant": label, "strategy": evidence.strategy,
                    "left_parquet_bytes": sum(path.stat().st_size for path in left_path.glob("*.parquet")),
                    "right_parquet_bytes": sum(path.stat().st_size for path in target_path.glob("*.parquet")),
                    "report_sha256": fingerprints.pop(), "source_only_rows": evidence.source_only_rows,
                    "target_only_rows": evidence.target_only_rows, **timings,
                })
                print(f"{size:,} {label}: {timings['median_seconds']:.4f}s", flush=True)
        return spark.version, rows
    finally:
        spark.stop()


def environment():
    cpuinfo = Path("/proc/cpuinfo").read_text()
    meminfo = Path("/proc/meminfo").read_text()
    return {
        "cpu": next(line.partition(":")[2].strip() for line in cpuinfo.splitlines() if line.startswith("model name")),
        "logical_cpus": os.cpu_count(),
        "memory": next(line.partition(":")[2].strip() for line in meminfo.splitlines() if line.startswith("MemTotal:")),
        "system": platform.platform(),
        "python": platform.python_version(),
        "java": subprocess.run(["java", "-version"], check=True, capture_output=True, text=True).stderr.splitlines()[0],
        "sqlite": sqlite3.sqlite_version,
        "packages": {name: version(name) for name in ("fastapi", "pydantic", "pyspark", "pytest")},
        "spark_master": "local[2]",
        "spark_options": SPARK_OPTIONS,
        "source_sha256": {
            path.relative_to(PROJECT_ROOT).as_posix(): digest(path.read_bytes())
            for path in sorted((PROJECT_ROOT / "backend" / "app").rglob("*.py"))
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--repeats", type=int, default=3, choices=range(1, 11))
    args = parser.parse_args()
    if args.out.exists():
        raise FileExistsError(args.out)
    with TemporaryDirectory(prefix="etl-phase10-", dir="/tmp") as temporary:
        root = Path(temporary)
        data = {"started_at": datetime.now(timezone.utc).isoformat(), "environment": environment()}
        data["pipelines"] = pipelines(root / "workspace", iterations=11)
        print("Pipeline and local worker measurements complete.", flush=True)
        spark_version, data["comparisons"] = comparisons(root, args.repeats)
        data["environment"]["pyspark"] = spark_version
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("x", encoding="utf-8") as file:
        file.write(json.dumps(data, indent=2) + "\n")


if __name__ == "__main__":
    main()
