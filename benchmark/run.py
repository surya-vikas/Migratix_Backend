"""Execute fixed ETL benchmarks locally and save raw evidence."""

import argparse
import io
import json
import os
import platform
import sqlite3
import subprocess
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import NAMESPACE_URL, uuid5
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from pyspark.sql import SparkSession

from backend.app.models.topology import topological_layers
from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.migration import DatabricksJob
from backend.app.schemas.verification import Fault, Rules, VerificationStatus
from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.databricks_generator import generate_databricks
from backend.app.services.ir_conversion import to_workflow_ir
from backend.app.services.static_source import Source
from backend.app.services.target_expressions import SECRET_PATTERN
from backend.app.verification.comparison import MaterializedOutput, compare_output_sets
from backend.app.verification.fixtures import fixture_ir
from backend.app.verification.worker import run_registered_script
from benchmark.baseline import BaselineUnsupported, direct_translate
from benchmark.registry import (
    BENCHMARK, FIXTURES, REGIONAL, REGIONAL_NOMINAL, ROOT, check_fixtures, materialize_inputs, normalized, registered_bytes,
)

SPARK_CONFIG = {
    "spark.driver.memory": "512m",
    "spark.ui.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.caseSensitive": "true",
    "spark.sql.shuffle.partitions": "4",
    "spark.driver.bindAddress": "127.0.0.1",
    "spark.driver.host": "127.0.0.1",
}
METHODS = ("direct", "ir")


def save_json(path, value):
    with path.open("x", encoding="utf-8", newline="\n") as file:
        json.dump(value, file, indent=2, sort_keys=True, default=str)
        file.write("\n")


def fingerprints():
    folders = ("backend/app", "benchmark", "frontend/src")
    paths = [path for folder in folders for path in (ROOT / folder).rglob("*")
             if path.is_file() and path.suffix in {".py", ".tsx", ".ts", ".css"}
             and not path.is_relative_to(BENCHMARK / "results")]
    paths.extend(ROOT / name for name in ("requirements.txt", "benchmark/requirements.txt", "frontend/package-lock.json"))
    return {path.relative_to(ROOT).as_posix(): sha256(normalized(path)).hexdigest() for path in sorted(paths)}


def environment():
    return {
        "python": platform.python_version(), "system": platform.system(), "kernel": platform.release(),
        "distribution": platform.freedesktop_os_release().get("PRETTY_NAME"),
        "architecture": platform.machine(), "logical_cpus": os.cpu_count(), "sqlite": sqlite3.sqlite_version,
        "java": subprocess.run(["java", "-version"], capture_output=True, text=True, check=True).stderr.strip(),
        "packages": {name: version(name) for name in (
            "apache-airflow", "pyspark", "delta-spark", "pydantic", "fastapi", "uvicorn", "pytest", "matplotlib",
        )},
        "spark_master": "local[1]", "spark_config": SPARK_CONFIG, "comparison_rules": Rules(strategy="exact").model_dump(),
        "jobs_api": "2.2",
    }


def identity(fixture, method, fault=None):
    return uuid5(NAMESPACE_URL, f"etl-phase-8/{fixture.id}/{method}/{fault or 'original'}")


def check_artifacts(package, destination):
    config = package.configuration.model_dump_json(indent=2, exclude_none=True) + "\n"
    contents = {"job.json": config, **package.scripts}
    if hasattr(package, "summary"):
        contents["summary.json"] = package.summary.model_dump_json(indent=2) + "\n"
    destination.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(destination, "x") as archive:
        for name, content in contents.items():
            archive.writestr(ZipInfo(name), content, compress_type=ZIP_DEFLATED)
    with ZipFile(destination) as archive:
        if archive.testzip() is not None or set(archive.namelist()) != set(contents):
            raise ValueError("Archive mismatch.")
        DatabricksJob.model_validate_json(archive.read("job.json"))
        for name, content in contents.items():
            if SECRET_PATTERN.search(content) or archive.read(name) != content.encode("utf-8"):
                raise ValueError("Archive failed the content or credential pattern check.")
            if name.endswith(".py"):
                compile(content, name, "exec")
    return sha256(destination.read_bytes()).hexdigest()


def migrate(fixture, method, output):
    started = perf_counter()
    dag = registered_bytes(fixture.dag)
    scripts = {fixture.script.name: registered_bytes(fixture.script)} if fixture.script else {}
    record = {
        "pipeline": fixture.id, "method": method, "operation_total": fixture.operations, "operation_emitted": 0,
        "available": False, "dependency_preserved": None, "runnable_contract": False,
    }
    try:
        if method == "direct":
            package = direct_translate(dag.decode(), {name: script.decode() for name, script in scripts.items()}, identity(fixture, method))
            record.update(available=True, operation_emitted=fixture.operations)
            keys = {task.task_key: task.task_key for task in package.configuration.tasks}
        else:
            analysis = AirflowParser(Source.read(fixture.dag.name, dag), {
                name: Source.read(name, script) for name, script in scripts.items()
            }).parse()
            ir = to_workflow_ir(analysis)
            ir = WorkflowIR.model_validate_json(ir.model_dump_json())
            package = generate_databricks(ir, identity(fixture, method))
            summary = package.summary
            keys = summary.task_keys
            record.update(
                available=summary.migrated_tasks == summary.total_tasks,
                operation_emitted=sum(item.emitted for item in summary.operations),
                warnings=[item.model_dump() for item in summary.warnings],
                operation_mappings=[item.model_dump(mode="json") for item in summary.operations],
            )
        if record["operation_emitted"] > fixture.operations:
            raise ValueError(f"Review the operation inventory for {fixture.id}.")
        actual = {(parent.task_key, task.task_key) for task in package.configuration.tasks for parent in task.depends_on}
        expected = {(keys[left], keys[right]) for left, right in fixture.edges}
        record["dependency_preserved"] = actual == expected
        record["available"] &= record["dependency_preserved"]
        record["runnable_contract"] = bool(fixture.output and record["available"])
        record["artifact"] = f"packages/{method}/{fixture.id}.zip"
        record["artifact_sha256"] = check_artifacts(package, output / record["artifact"])
    except BaselineUnsupported as exc:
        record["reason"] = str(exc)
        package = None
    record["migration_seconds"] = round(perf_counter() - started, 6)
    return record, package


def source_output(spark, fixture, dataset, directory):
    started = perf_counter()
    directory.mkdir()
    inputs, hashes = materialize_inputs(fixture, directory, dataset)
    script = directory / fixture.script.name
    script.write_bytes(registered_bytes(fixture.script))
    destination = directory / fixture.output
    destination.parent.mkdir(parents=True, exist_ok=True)
    schemas = run_registered_script(script, [], directory, {**inputs, fixture.output: destination})
    schema, = schemas
    frame = spark.read.parquet(str(destination))
    duration = perf_counter() - started
    values = [tuple(row) for row in frame.collect()]
    golden = REGIONAL_NOMINAL if fixture == REGIONAL and dataset == "nominal" else fixture.expected
    if Counter(values) != Counter(golden):
        raise ValueError(f"The registered source disagrees with the golden rows for {fixture.id}/{dataset}.")
    return MaterializedOutput(frame, schema, []), values, inputs, hashes, duration


def target_output(spark, package, fixture, directory, inputs, method):
    directory.mkdir()
    results = []
    target = directory / fixture.output
    target.parent.mkdir(parents=True, exist_ok=True)
    tasks = {task.task_key: task for task in package.configuration.tasks}
    edges = [(edge.task_key, key) for key, task in tasks.items() for edge in task.depends_on]
    layers, cycles = topological_layers(tasks, edges)
    if cycles:
        raise ValueError("A generated job is cyclic.")
    bindings = {**inputs, fixture.output: target}
    with redirect_stdout(io.StringIO()):
        for key in (key for layer in layers for key in layer):
            filename = f"tasks/{key}.py"
            script = directory / filename
            script.parent.mkdir(exist_ok=True)
            script.write_text(package.scripts[filename], encoding="utf-8")
            parameters = tasks[key].spark_python_task.parameters
            args = [part for flag, path in zip(parameters[::2], parameters[1::2], strict=True)
                    for part in (flag, json.dumps(str(bindings[json.loads(path)])))]
            results.extend(run_registered_script(script, args, directory, bindings if method == "direct" else None))
    schema, = results
    return MaterializedOutput(spark.read.parquet(str(target)), schema, [])


def compare(spark, fixture, source, dataset, method, package, directory, fault=None):
    left, source_values, inputs, hashes, source_seconds = source
    record = {
        "pipeline": fixture.id, "dataset": dataset, "method": method, "fault": fault,
        "source_seconds": round(source_seconds, 6), "input_sha256": hashes,
    }
    try:
        started = perf_counter()
        right = target_output(spark, package, fixture, directory, inputs, method)
        record["target_seconds"] = round(perf_counter() - started, 6)
        oracle_started = perf_counter()
        target_values = [tuple(row) for row in right.frame.collect()]
        record["oracle_equivalent"] = (
            Counter(source_values) == Counter(target_values)
            and left.schema == right.schema and left.frame.schema == right.frame.schema
        )
        record["oracle_seconds"] = round(perf_counter() - oracle_started, 6)
        record["oracle_source_rows"] = sorted(source_values, key=repr)
        record["oracle_target_rows"] = sorted(target_values, key=repr)
        if method == "ir":
            started = perf_counter()
            output, = compare_output_sets({"output": left}, {"output": right}, Rules(strategy="exact"))
            record["verification_seconds"] = round(perf_counter() - started, 6)
            record["status"] = output.status.value
            record["comparison"] = output.model_dump(mode="json")
        else:
            record["status"] = "not_assessed"
    except Exception as exc:
        record["status"] = VerificationStatus.EXECUTION_FAILED.value
        record["error"] = type(exc).__name__
    return record


def trial(index, output):
    started = perf_counter()
    spark = SparkSession.builder.master("local[1]").appName(f"phase8-benchmark-{index}").config(map=SPARK_CONFIG).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    raw = {
        "trial": index, "spark_version": spark.version, "spark_start_seconds": round(perf_counter() - started, 6),
        "migrations": [], "comparisons": [], "unevaluated_contracts": [],
    }
    try:
        with TemporaryDirectory(prefix="etl-benchmark-") as scratch:
            workspace = Path(scratch)
            for fixture in FIXTURES:
                packages = {}
                for method in METHODS if index % 2 else reversed(METHODS):
                    row, package = migrate(fixture, method, output)
                    raw["migrations"].append(row)
                    if row["runnable_contract"]:
                        packages[method] = package
                    elif row["available"]:
                        raw["unevaluated_contracts"].append({
                            "pipeline": fixture.id, "method": method, "reason": "TaskFlow return has no exported XCom contract.",
                        })
                if not packages:
                    continue
                directory = workspace / fixture.id
                directory.mkdir()
                source = source_output(spark, fixture, "edge", directory / "edge-source")
                for method, package in packages.items():
                    raw["comparisons"].append(compare(spark, fixture, source, "edge", method, package, directory / method))
                if fixture == REGIONAL:
                    nominal = source_output(spark, fixture, "nominal", directory / "nominal-source")
                    clean = packages["ir"]
                    raw["comparisons"].append(compare(spark, fixture, nominal, "nominal", "ir", clean, directory / "nominal-clean"))
                    for dataset, fault in [*(("edge", item) for item in Fault), ("nominal", Fault.MISSING_TRANSFORMATION)]:
                        candidate = generate_databricks(fixture_ir(fault), identity(fixture, "ir", fault))
                        key = f"{dataset}-{fault.value}"
                        artifact = f"packages/faults/{key}.zip"
                        digest = check_artifacts(candidate, output / artifact)
                        measurement = compare(
                            spark, fixture, source if dataset == "edge" else nominal, dataset, "ir", candidate,
                            directory / key, fault,
                        )
                        raw["comparisons"].append({**measurement, "artifact": artifact, "artifact_sha256": digest})
    finally:
        spark.stop()
    return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=2, choices=range(1, 6))
    args = parser.parse_args()
    fixture_hashes = check_fixtures()
    args.out.mkdir(parents=True, exist_ok=False)
    save_json(args.out / "environment.json", {
        **environment(), "fixture_sha256": fixture_hashes, "source_sha256": fingerprints(),
        "repeats": args.repeats, "started_at": datetime.now(timezone.utc).isoformat(),
    })
    for index in range(1, args.repeats + 1):
        output = args.out / f"trial-{index}"
        output.mkdir()
        raw = trial(index, output)
        save_json(output / "raw.json", raw)
        failures = sum(item.get("error") is not None for item in raw["comparisons"])
        print(f"Trial {index}: {len(raw['migrations'])} translations, {len(raw['comparisons'])} executions, {failures} execution errors", flush=True)
        if failures:
            raise SystemExit("Inspect the raw results for the execution errors.")


if __name__ == "__main__":
    main()
