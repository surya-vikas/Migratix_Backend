from textwrap import dedent

import pytest
from pydantic import ValidationError

from backend.app.schemas.ir import DataType, WorkflowIR
from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.ir_conversion import to_workflow_ir
from backend.app.services.static_source import Source


SOURCE = b"""
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
with DAG("sales", schedule="@daily"):
    first = EmptyOperator(task_id="first", retries=3, priority_weight=2, queue="normal")
    transform = SparkSubmitOperator(task_id="transform", application="job.py")
    first >> transform
"""
SCRIPT = """
from pyspark.sql import functions as F
left = spark.read.schema("region STRING, amount DECIMAL(12,2)").csv("in.csv", header=True)
right = spark.read.json("in.json")
"""


def build_ir(statement):
    source = Source.read("dag.py", SOURCE)
    script = Source.read("job.py", (dedent(SCRIPT) + dedent(statement)).encode())
    return to_workflow_ir(AirflowParser(source, {script.name: script}).parse())


@pytest.mark.parametrize(("statement", "operation_kind", "arity"), [
    ("left.select('region')", "select", 1),
    ("left.selectExpr('amount + 1 AS adjusted')", "select", 1),
    ("left.filter(F.col('amount') > 0)", "filter", 1),
    ("left.where('amount > 0')", "filter", 1),
    ("left.withColumn('doubled', F.col('amount') * 2)", "set_column", 1),
    ("left.drop('region')", "drop_columns", 1),
    ("left.select(F.col('amount').cast('double'))", "cast", 0),
    ("left.join(right, ['region'], 'left')", "join", 2),
    ("left.groupBy('region')", "group", 1),
    ("left.groupBy('region').agg(F.sum('amount'))", "aggregate", 1),
    ("left.orderBy('amount', ascending=False)", "sort", 1),
    ("left.na.fill({'amount': 0})", "handle_nulls", 1),
    ("left.select(F.coalesce(F.col('amount'), F.lit(0)))", "handle_nulls", 0),
    ("left.alias('l')", "alias", 1),
    ("spark.createDataFrame([(1,)], ['id'])", "create_dataset", 0),
    ("left.write.parquet('out.parquet')", "write_parquet", 1),
    ("left.write.format('delta').mode('overwrite').save('out.delta')", "write_delta", 1),
])
def test_supported_operations_have_typed_ports(statement, operation_kind, arity):
    ir = build_ir(statement)
    operations = ir.tasks[-1].operations
    operation = next(item for item in operations if item.kind == operation_kind)
    assert operation.source.file == "job.py"
    assert operation.source.line and operation.source.end_line
    assert operation.output.ref
    assert len([port for port in operation.inputs if port.kind == "dataset"]) == arity
    assert not ir.issues
    assert WorkflowIR.model_validate_json(ir.model_dump_json()) == ir


def test_reads_declared_types_joins_and_write_lineage():
    ir = build_ir("""
        result = left.join(right, on='region')
        result.write.format('delta').save('out.delta')
    """)
    csv, json, join, write = ir.tasks[-1].operations
    assert [csv.kind, json.kind] == ["read_csv", "read_json"]
    assert [join.inputs[0].ref, join.inputs[1].ref] == [csv.output.ref, json.output.ref]
    assert write.inputs[0].ref == join.output.ref
    datasets = {item.id: item for item in ir.datasets}
    assert datasets[csv.inputs[0].ref].paths == ["in.csv"]
    assert datasets[csv.inputs[0].ref].options["header"] == "True"
    assert datasets[csv.output.ref].fields[1].data_type == DataType(
        kind="decimal", precision=12, scale=2, source_name="DECIMAL(12,2)"
    )
    assert datasets[json.inputs[0].ref].paths == ["in.json"]
    assert datasets[write.output.ref].paths == ["out.delta"]
    assert datasets[write.output.ref].format == "delta"


def test_expression_whitespace_order_and_cast_type_are_preserved():
    original = 'left.withColumn("café",  F.col("amount").cast("decimal(14, 3)") / (2 + 3))'
    ir = build_ir(original)
    cast, with_column = ir.tasks[-1].operations[-2:]
    assert with_column.expression == original
    assert with_column.arguments.positional == [
        '"café"', 'F.col("amount").cast("decimal(14, 3)") / (2 + 3)'
    ]
    assert cast.expression == 'F.col("amount").cast("decimal(14, 3)")'
    assert with_column.inputs[1].ref == cast.output.ref
    assert cast.output.data_type == DataType(kind="decimal", precision=14, scale=3, source_name="decimal(14, 3)")
    assert with_column.source.end_column - with_column.source.column == len(original.encode())


def test_dataset_alias_assignments_and_self_join_roles():
    ir = build_ir("""
        kept = left
        left = right
        x = kept.join(left, 'region')
        y = kept.join(kept, 'region')
        x.write.parquet('x')
        y.write.parquet('y')
    """)
    csv, json, first, second, write_x, write_y = ir.tasks[-1].operations
    assert [port.ref for port in first.inputs] == [csv.output.ref, json.output.ref]
    assert [port.ref for port in second.inputs] == [csv.output.ref, csv.output.ref]
    assert write_x.inputs[0].ref == first.output.ref
    assert write_y.inputs[0].ref == second.output.ref


def test_unknown_operations_and_lineage_remain_visible():
    ir = build_ir("""
        left.repartition(4)
        left.join(dynamic_frame(), 'region')
        left.select(F.col('amount').cast(dynamic_type))
        left.write.format("other").save("out")
    """)
    assert {issue.code for issue in ir.issues} >= {
        "unsupported_operation", "unresolved_dataset_input", "unresolved_cast_type", "unsupported_io_format"
    }
    unresolved = next(item for item in ir.tasks[-1].operations if item.kind == "join").inputs[1]
    assert unresolved.kind == "unresolved_dataset" and unresolved.ref is None
    assert unresolved.text == "dynamic_frame()"
    assert any(issue.expression == "left.repartition(4)" for issue in ir.issues)


def test_ids_dependencies_and_source_references_are_stable():
    first = build_ir("left.write.parquet('out')")
    second = build_ir("left.write.parquet('out')")
    assert first == second
    assert [edge.model_dump() for edge in first.dependencies] == [{"upstream": "first", "downstream": "transform"}]
    assert {task.id for task in first.tasks} == {"first", "transform"}
    assert all(task.source.file == "dag.py" and task.source.line for task in first.tasks)
    assert first.tasks[0].execution.retry_limit == 3
    assert first.tasks[0].execution.priority == 2
    assert first.tasks[0].execution.queue == "normal"


def test_taskflow_execution_options_are_separate_from_callable_arguments():
    source = Source.read("taskflow.py", dedent("""
        from datetime import timedelta
        from airflow.sdk import dag, task
        @dag
        def flow():
            @task(retries=2, execution_timeout=timedelta(minutes=5))
            def process(value):
                return value
            process("input")
        flow()
    """).encode())
    ir = to_workflow_ir(AirflowParser(source).parse())
    execution = ir.tasks[0].execution
    assert execution.source_arguments.positional == ["'input'"]
    assert execution.source_options.keywords["retries"] == "2"
    assert execution.retry_limit == 2
    assert execution.timeout_expression == "timedelta(minutes=5)"


@pytest.mark.parametrize(("dependencies", "message"), [
    ([{"upstream": "first", "downstream": "missing"}], "unknown node"),
    ([{"upstream": "first", "downstream": "transform"}, {"upstream": "transform", "downstream": "first"}], "dependency cycle: first → transform → first"),
    ([{"upstream": "first", "downstream": "transform"}] * 2, "must be unique"),
])
def test_invalid_dependencies(dependencies, message):
    payload = build_ir("left.select('amount')").model_dump()
    payload["dependencies"] = dependencies
    with pytest.raises(ValidationError, match=message):
        WorkflowIR.model_validate(payload)


def test_ir_rejects_invalid_data_flow_schema_and_version():
    ir = build_ir("left.join(right, 'region')")
    payload = ir.model_dump()
    payload["tasks"][-1]["operations"].reverse()
    with pytest.raises(ValidationError, match="before its producer"):
        WorkflowIR.model_validate(payload)
    payload = ir.model_dump()
    payload["datasets"][0]["format"] = "json"
    with pytest.raises(ValidationError, match="requires a csv input"):
        WorkflowIR.model_validate(payload)
    payload = ir.model_dump()
    payload["tasks"][-1]["operations"][-1]["kind"] = "other"
    with pytest.raises(ValidationError, match="read_csv"):
        WorkflowIR.model_validate(payload)
    with pytest.raises(ValidationError, match="ir_version"):
        WorkflowIR.model_validate({**ir.model_dump(), "ir_version": "2.0"})
    with pytest.raises(ValidationError, match="scale ≤ precision"):
        DataType(kind="decimal", precision=5, scale=8)
