"""Isolated entry point for the pinned PySpark benchmark."""

import json
import runpy
import sys
from contextlib import ExitStack, chdir
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch
from uuid import UUID

from pyspark.sql import SparkSession, types as T
from pyspark.sql.readwriter import DataFrameReader, DataFrameWriter

from backend.app.models.topology import topological_layers
from backend.app.schemas.verification import (
    ExperimentMetrics, Fault, OperationTrace, Rules, VerificationCase,
    VerificationReport, VerificationRequest, VerificationStatus,
)
from backend.app.services.databricks_generator import MigrationPackage
from backend.app.verification.comparison import MaterializedOutput, compare_output_sets
from backend.app.verification.fixtures import (
    SCRIPT, FixtureUnavailable, build_fixture, case_id, expected_outcome, registered_source, write_inputs,
)

OUTPUT_NAME = "regional_sales"
SOURCE_OUTPUT = "data/generated/regional_sales"


def case_plan(request: VerificationRequest) -> list[tuple[str, Fault | None]]:
    if request.mode == "case":
        return [(request.dataset, request.fault)]
    # The last case deliberately masks an injected fault through limited input coverage.
    return [("edge", None), ("nominal", None), *(("edge", fault) for fault in Fault), ("nominal", Fault.MISSING_TRANSFORMATION)]


def metrics(cases: list[VerificationCase]) -> ExperimentMetrics:
    equivalent, different = VerificationStatus.EQUIVALENT, VerificationStatus.NOT_EQUIVALENT
    tp = sum(case.fault is not None and case.status == different for case in cases)
    tn = sum(case.fault is None and case.status == equivalent for case in cases)
    fp = sum(case.fault is None and case.status == different for case in cases)
    fn = sum(case.fault is not None and case.status == equivalent for case in cases)
    decided = tp + tn + fp + fn
    return ExperimentMetrics(
        cases=len(cases), decided=decided,
        fixture_expectations_met=sum(case.status == case.expected_on_fixture for case in cases),
        true_positives=tp, true_negatives=tn, false_positives=fp, false_negatives=fn,
        accuracy=(tp + tn) / decided if decided else None,
        recall=tp / (tp + fn) if tp + fn else None,
        precision=tp / (tp + fp) if tp + fp else None,
    )


def run_registered_script(
    file: Path, args: list[str], cwd: Path, source_paths: dict[str, Path] | None = None,
) -> list[T.StructType]:
    logical = []
    parquet = DataFrameWriter.parquet

    def bind(path):
        if source_paths is None:
            return path
        if not isinstance(path, str) or path not in source_paths:
            raise FixtureUnavailable("A source path is outside the declared fixture.")
        return str(source_paths[path])

    def capture(writer, path, *arguments, **keywords):
        logical.append(writer._df.schema)
        return parquet(writer, bind(path), *arguments, **keywords)

    def bind_reader(method):
        def reader_call(reader, path, *arguments, **keywords):
            return method(reader, bind(path), *arguments, **keywords)
        return reader_call

    with ExitStack() as stack:
        stack.enter_context(chdir(cwd))
        stack.enter_context(patch.object(sys, "argv", [str(file), *args]))
        stack.enter_context(patch.object(DataFrameWriter, "parquet", capture))
        if source_paths is not None:
            for method in ("csv", "json", "load"):
                stack.enter_context(patch.object(DataFrameReader, method, bind_reader(getattr(DataFrameReader, method))))
        runpy.run_path(str(file), run_name="__main__")
    return logical


def run_target(
    package: MigrationPackage, directory: Path, inputs: dict[str, Path],
) -> tuple[Path, T.StructType | None]:
    if package.summary.migrated_tasks != package.summary.total_tasks:
        raise FixtureUnavailable("The candidate contains blocking migration tasks.")
    directory.mkdir()
    output = directory / OUTPUT_NAME
    tasks = {task.task_key: task for task in package.configuration.tasks}
    edges = [(edge.task_key, task.task_key) for task in tasks.values() for edge in task.depends_on]
    stages, _ = topological_layers(tasks, edges)
    logical = []
    for key in (key for stage in stages for key in stage):
        task = tasks[key]
        name = f"tasks/{key}.py"
        file = directory / name
        file.parent.mkdir(exist_ok=True)
        file.write_text(package.scripts[name], encoding="utf-8")
        args = []
        parameters = task.spark_python_task.parameters
        for flag, value in zip(parameters[::2], parameters[1::2], strict=True):
            path = json.loads(value)
            if flag.startswith("--input-") and isinstance(path, str) and path in inputs:
                runtime_value = inputs[path]
            elif flag.startswith("--output-") and path == SOURCE_OUTPUT:
                runtime_value = output
            else:
                raise FixtureUnavailable("A generated parameter is outside the registered fixture paths.")
            args.extend([flag, json.dumps(str(runtime_value))])
        logical.extend(run_registered_script(file, args, directory))
    if len(logical) > 1:
        raise FixtureUnavailable("The fixture produced more outputs than the declared contract.")
    return output, logical[0] if logical else None


def verify(
    report_id: UUID, created_at: datetime, request: VerificationRequest, candidate_id: UUID | None = None,
) -> VerificationReport:
    rules = Rules(strategy=request.strategy)
    report = VerificationReport(
        id=report_id, created_at=created_at, request=request, rules=rules, status=VerificationStatus.INCONCLUSIVE,
    )
    spark = (
        SparkSession.builder.master("local[1]").appName("etl-verification")
        .config("spark.driver.memory", "512m").config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.caseSensitive", "true")
        .config("spark.sql.shuffle.partitions", "4").getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    report.spark_version = spark.version
    job_id = candidate_id or request.migration_job_id or report_id
    packages: dict[Fault | None, tuple[MigrationPackage, list[OperationTrace]]] = {}

    def package_for(fault: Fault | None):
        if fault not in packages:
            packages[fault] = build_fixture(job_id, fault)
        return packages[fault]

    try:
        with TemporaryDirectory(prefix="etl-verify-") as temp:
            root = Path(temp)
            sources = {}
            for dataset, fault in case_plan(request):
                started = perf_counter()
                key = case_id(dataset, fault)
                hashes = {}
                phase = "source execution"
                try:
                    if dataset not in sources:
                        source = root / f"source-{dataset}"
                        inputs = source / "data" / "datasets"
                        inputs.mkdir(parents=True)
                        paths, hashes = write_inputs(inputs, dataset)
                        file = source / SCRIPT
                        file.write_text(registered_source(SCRIPT), encoding="utf-8")
                        schemas = run_registered_script(file, [], source, {**paths, SOURCE_OUTPUT: source / SOURCE_OUTPUT})
                        if len(schemas) != 1 or not (source / SOURCE_OUTPUT).is_dir():
                            raise FixtureUnavailable("The source fixture did not materialize its declared output.")
                        _, trace = package_for(None)
                        source_frame = spark.read.parquet(str(source / SOURCE_OUTPUT))
                        sources[dataset] = (source_frame, schemas[0], paths, hashes, trace)
                    left, source_schema, paths, hashes, source_trace = sources[dataset]
                    phase = "target execution"
                    package, target_trace = package_for(fault)
                    output, target_schema = run_target(package, root / f"target-{key}", paths)
                    phase = "comparison"
                    candidates = {}
                    if target_schema is not None and output.is_dir():
                        candidates[OUTPUT_NAME] = MaterializedOutput(
                            spark.read.parquet(str(output)), target_schema, target_trace,
                        )
                    outputs = compare_output_sets(
                        {OUTPUT_NAME: MaterializedOutput(left, source_schema, source_trace)}, candidates, rules,
                    )
                    if not candidates:
                        outputs[0].target_operations = target_trace
                    outcome, message = outputs[0].status, None
                except FixtureUnavailable as exc:
                    outcome, message, outputs = VerificationStatus.INCONCLUSIVE, str(exc), []
                except Exception as exc:
                    outcome = VerificationStatus.INCONCLUSIVE if phase == "comparison" else VerificationStatus.EXECUTION_FAILED
                    message, outputs = f"Local {phase} failed ({type(exc).__name__}).", []
                report.cases.append(VerificationCase(
                    id=key, dataset=dataset, fault=fault, expected_on_fixture=expected_outcome(dataset, fault),
                    status=outcome, duration_seconds=round(perf_counter() - started, 3),
                    input_fingerprints=hashes, outputs=outputs, message=message,
                ))
    finally:
        spark.stop()

    statuses = {case.status for case in report.cases}
    report.status = next(
        status for status in (
            VerificationStatus.EXECUTION_FAILED, VerificationStatus.INCONCLUSIVE,
            VerificationStatus.NOT_EQUIVALENT, VerificationStatus.EQUIVALENT,
        ) if status in statuses
    )
    if request.mode == "suite":
        report.experiment = metrics(report.cases)
    return report


if __name__ == "__main__":
    request = VerificationRequest.model_validate_json(sys.argv[2])
    candidate_id = UUID(sys.argv[5]) if len(sys.argv) > 5 and sys.argv[5] else None
    report = verify(
        UUID(sys.argv[1]), datetime.fromisoformat(sys.argv[3]).astimezone(timezone.utc), request, candidate_id,
    )
    Path(sys.argv[4]).write_text(report.model_dump_json(indent=2) + "\n", encoding="utf-8")
