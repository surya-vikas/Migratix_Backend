from textwrap import dedent

import pytest

from backend.app.services.airflow_parser import AirflowParser
from backend.app.services.static_source import Source, SourceError


def parse(body: str):
    imports = """
        from airflow import DAG
        from airflow.operators.empty import EmptyOperator as Empty
        from airflow.operators.bash import BashOperator
        from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
        from airflow.utils.task_group import TaskGroup
        from custom import CustomOperator
    """
    source = Source.read("source.py", (dedent(imports) + dedent(body)).encode())
    return AirflowParser(source).parse()


@pytest.mark.parametrize(
    ("relation", "expected", "stages"),
    [
        ("a >> b >> c", [("a", "b"), ("b", "c")], [["a"], ["b"], ["c"]]),
        ("c << b << a", [("a", "b"), ("b", "c")], [["a"], ["b"], ["c"]]),
        ("a >> [b, c]", [("a", "b"), ("a", "c")], [["a"], ["b", "c"]]),
        ("[a, b] >> c", [("a", "c"), ("b", "c")], [["a", "b"], ["c"]]),
    ],
)
def test_dependency_forms(relation, expected, stages):
    result = parse(f"""
        with DAG("orders", schedule="@daily", catchup=False):
            a = Empty(task_id="a")
            b = Empty(task_id="b")
            c = Empty(task_id="c")
            {relation}
    """)
    assert result.valid and result.complete
    assert result.dag.id == "orders"
    assert result.dag.schedule == "@daily"
    assert [(edge.upstream, edge.downstream) for edge in result.graph.edges] == expected
    assert result.graph.stages == stages
    assert result.graph.execution_order == [item for stage in stages for item in stage]


def test_group_boundaries_follow_nested_dependencies():
    result = parse("""
        with DAG("workflow"):
            entry = Empty(task_id="enter")
            with TaskGroup("outer") as outer:
                with TaskGroup("inner") as inner:
                    a = Empty(task_id="a")
                    b = Empty(task_id="b")
                    a >> b
                c = Empty(task_id="c")
                inner >> c
            exit = Empty(task_id="exit")
            entry >> outer >> exit
    """)
    assert result.valid and result.complete
    assert result.graph.execution_order == ["enter", "outer.inner.a", "outer.inner.b", "outer.c", "exit"]
    assert len(result.graph.edges) == 4
    assert "n1 --> n2" in result.graph.mermaid


def test_predeclared_dag_context_and_explicit_binding():
    result = parse("""
        work = DAG("orders", schedule_interval="@hourly")
        a = Empty(task_id="a", dag=work)
        with work:
            b = Empty(task_id="b")
            a >> b
    """)
    assert result.valid and result.complete
    assert result.graph.execution_order == ["a", "b"]
    assert result.dag.schedule == "@hourly"


@pytest.mark.parametrize(
    ("body", "code"),
    [
        ("setting = 'not a dag'", "missing_dag"),
        ("with DAG(get_id()): pass", "invalid_dag_id"),
        ("one = DAG('one')\ntwo = DAG('two')", "multiple_dags"),
        ("with DAG('d'):\n    a = Empty(task_id='a')\n    a >> b", "unresolved_dependency"),
        ("with DAG('d'):\n    a = Empty(task_id='a')\n    b = Empty(task_id='a')", "duplicate_task_id"),
    ],
)
def test_invalid_dags(body, code):
    result = parse(body)
    assert not result.valid
    assert any(item.code == code and item.severity == "error" for item in result.warnings)


def test_cycle_is_reported_without_a_fabricated_order():
    result = parse("""
        with DAG("cycle"):
            a = Empty(task_id="a")
            b = Empty(task_id="b")
            c = Empty(task_id="c")
            a >> b >> c >> a
    """)
    assert not result.valid
    assert result.graph.cycle == ["a", "b", "c", "a"]
    assert result.graph.execution_order == result.graph.stages == []
    assert {warning.code for warning in result.warnings} == {"dependency_cycle"}


def test_unsupported_commands_operators_missing_scripts_and_dynamic_branch():
    result = parse("""
        with DAG("mixed", schedule=make_schedule()):
            ok = BashOperator(task_id="ok", bash_command="echo ready")
            bash = BashOperator(task_id="shell", bash_command="echo $HOME")
            custom = CustomOperator(task_id="custom")
            spark = SparkSubmitOperator(task_id="spark", application="jobs/missing.py")
            ok >> [bash, custom, spark]
            if runtime_flag():
                unknown = Empty(task_id="dynamic")
    """)
    assert result.valid and not result.complete
    assert result.dag.schedule is None
    assert result.dag.schedule_expression == "make_schedule()"
    assert {task.id: task.supported for task in result.tasks} == {
        "ok": True, "shell": False, "custom": False, "spark": True,
    }
    assert {warning.code for warning in result.warnings} == {
        "dynamic_schedule", "unsupported_bash_command", "unsupported_operator",
        "missing_transformation_script", "dynamic_workflow",
    }


def test_taskflow_arguments_add_known_xcom_dependencies():
    text = dedent("""
        from airflow.sdk import dag, task
        @dag
        def flow():
            @task
            def extract():
                return 1
            @task
            def load(value):
                return value
            records = extract()
            load(records)
        flow()
    """)
    result = AirflowParser(Source.read("taskflow.py", text.encode())).parse()
    assert result.valid and result.complete
    assert result.graph.execution_order == ["extract", "load"]
    assert result.graph.edges[0].model_dump() == {"upstream": "extract", "downstream": "load"}


@pytest.mark.parametrize("content", [b"", b"\xff\xfe", b"with DAG(:", b"a = " + b"(" * 300 + b"0"])
def test_malformed_files(content):
    with pytest.raises(SourceError):
        Source.read("source.py", content)
