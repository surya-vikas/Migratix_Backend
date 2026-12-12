import ast
from textwrap import dedent
from uuid import UUID

import pytest
from pydantic import ValidationError

from backend.app.schemas.migration import DatabricksJob, MappingStatus
from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.databricks_generator import generate_databricks, task_keys
from backend.app.services.ir_conversion import to_workflow_ir
from backend.app.services.static_source import Source

RUN_ID = UUID("12345678-9012-3456-7890-123456789012")
SOURCE = b"""
from datetime import datetime, timezone, timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.empty import EmptyOperator
with DAG("orders", schedule="@daily", start_date=datetime(2025, 1, 1, tzinfo=timezone.utc)):
    before = EmptyOperator(task_id="stage.start")
    main = SparkSubmitOperator(task_id="main", application="job.py", retries=2, execution_timeout=timedelta(minutes=2))
    before >> main
"""
PREFIX = """
from pyspark.sql import functions as F
from pyspark.sql.functions import sum as total
csv_path = "data/orders.csv"
read_orders = spark.read.option("header", True)
left = read_orders.csv(csv_path)
right = spark.read.format("json").load(path="data/regions.json")
"""


def from_statement(statement, prefix=PREFIX):
    sidecar = Source.read("job.py", (dedent(prefix) + "\n" + dedent(statement)).encode())
    analysis = AirflowParser(Source.read("source.py", SOURCE), {"job.py": sidecar}).parse()
    return to_workflow_ir(analysis)


@pytest.mark.parametrize(("statement", "generated"), [
    ("left.select('region')", "value_1.select('region')"),
    ("left.selectExpr('amount * 2 AS doubled')", "value_1.selectExpr('amount * 2 AS doubled')"),
    ("left.filter((F.col('amount') > 0) & F.col('region').isNotNull())", "value_1.filter((F.col('amount') > 0) & F.col('region').isNotNull())"),
    ("left.where('amount > 0')", "value_1.where('amount > 0')"),
    ("left.withColumn('amount', F.col('amount').cast('decimal(12, 2)'))", "value_1.withColumn('amount', F.col('amount').cast('decimal(12, 2)'))"),
    ("left.drop('region')", "value_1.drop('region')"),
    ("left.join(right, left.region == right.region, 'left_outer')", "value_1.join(value_2, value_1.region == value_2.region, 'left_outer')"),
    ("left.join(other=right, on=['region'], how='left')", "value_1.join(other=value_2, on=['region'], how='left')"),
    ("left.groupBy('region').agg(total('amount').alias('total'))", "value_3.agg(F.sum('amount').alias('total'))"),
    ("left.groupBy('region').count()", "value_3.count()"),
    ("left.orderBy(F.col('amount').desc_nulls_last())", "value_1.orderBy(F.col('amount').desc_nulls_last())"),
    ("left.na.fill({'amount': 0})", "value_1.na.fill({'amount': 0})"),
    ("left.select(F.coalesce(F.col('amount'), F.lit(0)))", "value_1.select(F.coalesce(F.col('amount'), F.lit(0)))"),
    ("left.alias('source')", "value_1.alias('source')"),
    ("spark.createDataFrame([(1, 'a')], ['id', 'name'])", "spark.createDataFrame([(1, 'a')], ['id', 'name'])"),
    ("left.write.mode('overwrite').parquet('out.parquet')", "value_1.write.mode('overwrite').parquet(json.loads(args.output_1))"),
    ("left.write.format('delta').mode('append').save(path='out.delta')", "value_1.write.format('delta').mode('append').save(path=json.loads(args.output_1))"),
    ("left.collect()", "value_1.collect()"),
])
def test_supported_mappings_compile_with_preserved_expressions(statement, generated):
    package = generate_databricks(from_statement(statement), RUN_ID)
    code = package.scripts["tasks/main.py"]
    assert generated in code, (code, package.summary.warnings)
    compile(code, "main.py", "exec")
    assert package.summary.migrated_tasks == 2
    assert all(item.emitted for item in package.summary.operations)


def test_io_parameters_and_ordered_builder_configuration():
    ir = from_statement(
        "left.write.format('delta').option('mergeSchema', 'true').mode('append').save('out.delta')",
        """left = spark.read.option("header", True).option("path", "a.csv").format("csv").load()""",
    )
    package = generate_databricks(ir, RUN_ID)
    job = package.configuration.tasks[-1]
    assert job.spark_python_task.parameters == [
        "--input-1", '"a.csv"', "--output-1", '"out.delta"',
    ]
    code = package.scripts["tasks/main.py"]
    assert "spark.read.option('header', True).option('path', json.loads(args.input_1)).format('csv').load()" in code
    assert ".format('delta').option('mergeSchema', 'true').mode('append').save(json.loads(args.output_1))" in code
    assert "a.csv" not in code and "out.delta" not in code


def test_read_preserves_multiple_paths_as_a_sequence():
    ir = from_statement("left.count()", """left = spark.read.csv(["a.csv", "b.csv"])""")
    package = generate_databricks(ir, RUN_ID)
    assert package.configuration.tasks[-1].spark_python_task.parameters == ["--input-1", '["a.csv", "b.csv"]']


def test_jobs_api_shape_dependencies_paused_schedule_and_settings():
    ir = from_statement("left.write.parquet('out')")
    package = generate_databricks(ir, RUN_ID)
    assert package == generate_databricks(ir, RUN_ID)
    payload = package.configuration.model_dump(mode="json", exclude_none=True)
    assert DatabricksJob.model_validate(payload) == package.configuration
    assert payload["environments"] == [{"environment_key": "etl_python", "spec": {"environment_version": "4", "dependencies": []}}]
    assert payload["schedule"] == {"quartz_cron_expression": "0 0 0 * * ?", "timezone_id": "UTC", "pause_status": "PAUSED"}
    main = payload["tasks"][1]
    assert main["depends_on"] == [{"task_key": package.summary.task_keys["stage.start"]}]
    assert main["max_retries"] == 2 and main["timeout_seconds"] == 120
    assert main["spark_python_task"]["python_file"] == f"/Workspace/Shared/etl-migrations/{RUN_ID}/tasks/main.py"
    assert package.summary.dependencies_preserved
    main["depends_on"][0]["task_key"] = "missing"
    with pytest.raises(ValidationError, match="unknown node"):
        DatabricksJob.model_validate(payload)


@pytest.mark.parametrize(("statement", "status"), [
    ("left.join(load_other(), 'id')", MappingStatus.REVIEW),
    ("left.select(F.col('a').cast(dynamic_type))", MappingStatus.REVIEW),
    ("left.filter(danger())", MappingStatus.REVIEW),
    ("left.filter(\"reflect('java.lang.Runtime', 'getRuntime') IS NOT NULL\")", MappingStatus.REVIEW),
    ("left.repartition(4)", MappingStatus.UNSUPPORTED),
])
def test_unresolved_or_unsupported_tasks_are_blocked_and_reported(statement, status):
    package = generate_databricks(from_statement(statement), RUN_ID)
    assert package.summary.task_statuses["main"] == status
    assert package.summary.dependencies_preserved
    assert "raise RuntimeError" in package.scripts["tasks/main.py"]
    assert "danger" not in package.scripts["tasks/main.py"]
    assert not any(item.emitted for item in package.summary.operations if item.task_id == "main")
    assert package.summary.estimated_completeness == 50
    assert any(item.code == "manual_task_placeholder" for item in package.summary.warnings)


def test_incorrect_ir_mapping_is_rejected():
    ir = from_statement("left.filter(F.col('amount') > 0)")
    op = ir.tasks[-1].operations[-1]
    ir.tasks[-1].operations[-1] = op.model_copy(update={"variant": "drop"})
    package = generate_databricks(ir, RUN_ID)
    assert package.summary.operations[-1].status == MappingStatus.UNSUPPORTED
    assert ".drop(" not in package.scripts["tasks/main.py"]


def test_credential_paths_and_options_do_not_leak():
    sample = "s3://bucket/path?access_token=example-value"
    package = generate_databricks(from_statement(f"left.write.parquet({sample!r})"), RUN_ID)
    assert package.summary.task_statuses["main"] == MappingStatus.REVIEW
    exports = package.configuration.model_dump_json() + package.summary.model_dump_json() + "".join(package.scripts.values())
    assert "example-value" not in exports
    package = generate_databricks(from_statement(
        "", """spark.read.option("fs.s3a.secret.key", "keep-private").csv("orders.csv")""",
    ), RUN_ID)
    assert "keep-private" not in "".join(package.scripts.values()) + package.summary.model_dump_json()
    assert package.summary.manual_review_tasks == 1
    package = generate_databricks(from_statement(
        "spark.createDataFrame([('arbitrary-value',)], ['password'])",
    ), RUN_ID)
    assert package.summary.manual_review_tasks == 1
    assert "arbitrary-value" not in "".join(package.scripts.values()) + package.summary.model_dump_json()


def test_task_keys_are_distinct_on_case_insensitive_filesystems():
    keys = task_keys(["a.b", "a_b", "A_B", "AUX", "x" * 150])
    assert len({key.casefold() for key in keys.values()}) == 5
    assert all(len(key) <= 100 for key in keys.values())
    assert keys["AUX"] != "AUX"
