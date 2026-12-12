from textwrap import dedent
from uuid import uuid4

import pytest

from backend.app.services.static_source import MAX_FILE_BYTES


def test_uploaded_dag_and_spark_sidecar_are_persisted_and_parsed(client, settings):
    examples = settings.examples_dir
    dag = "regional_sales_dag.py"
    script = "regional_sales_transform.py"
    response = client.post("/api/v1/pipelines", files=[
        ("dag", (dag, (examples / dag).read_bytes())),
        ("scripts", (script, (examples / script).read_bytes())),
    ])
    assert response.status_code == 201, response.text
    uploaded = response.json()
    resource = f"/api/v1/pipelines/{uploaded['id']}"
    assert client.get(f"{resource}/graph").status_code == 409
    assert (settings.data_dir / "uploads" / uploaded["id"] / "dag.py").is_file()
    assert client.get(resource).json()["analysis"] is None

    response = client.post(f"{resource}/parse")
    assert response.status_code == 200, response.text
    detail = response.json()
    analysis = detail["analysis"]
    assert analysis["valid"] and analysis["complete"], analysis["warnings"]
    assert analysis["dag"]["id"] == "regional_sales"
    graph = analysis["graph"]
    assert graph["stages"] == [["start"], ["preflight.announce", "audit"], ["preflight.ready"], ["aggregate"]]
    aggregate = next(task for task in analysis["tasks"] if task["id"] == "aggregate")
    assert [(source["format"], source["paths"]) for source in aggregate["inputs"]] == [
        ("csv", ["data/datasets/orders.csv"]), ("json", ["data/datasets/regions.json"]),
    ]
    assert aggregate["inputs"][0]["options"]["header"] == "True"
    assert aggregate["outputs"] == [{
        "format": "parquet", "paths": ["data/generated/regional_sales"],
        "path_expression": "'data/generated/regional_sales'", "options": {"mode": "'overwrite'"},
    }]
    operations = aggregate["transformations"][0]["operations"]
    assert {op["name"] for op in operations} >= {
        "read.csv", "read.load", "select", "where", "cast", "withColumn", "fillna",
        "join", "drop", "groupBy", "aggregate.agg", "orderBy", "write.parquet",
    }
    assert next(op for op in operations if op["name"] == "join")["parameters"]["positional"] == [
        "regions", "'region_id'", "'inner'"
    ]
    assert client.get(f"{resource}/graph").json() == graph
    assert client.get(f"{resource}/warnings").json() == []
    assert client.get(resource).json() == client.post(f"{resource}/parse").json() == detail
    assert client.get("/api/v1/pipelines").json()[0]["parsed_at"]


def test_every_catalog_example_parses(client):
    for example in client.get("/api/v1/examples").json():
        response = client.post(f"/api/v1/examples/{example['id']}/analyze")
        assert response.status_code == 201, response.text
        analysis = response.json()["analysis"]
        assert analysis["valid"] and analysis["tasks"], analysis["warnings"]
        assert all(task["transformations"] for task in analysis["tasks"] if task["operator"] in {"@task", "SparkSubmitOperator"})


def test_pipeline_upload_and_parse_never_execute_python(client, tmp_path):
    marker = tmp_path / "must-not-exist"
    source = dedent(f"""
        from pathlib import Path
        from airflow import DAG
        from airflow.operators.python import PythonOperator
        from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
        Path({str(marker)!r}).write_text("top-level code ran")
        def transform():
            Path({str(marker)!r}).write_text("callable ran")
        with DAG("inert"):
            task = PythonOperator(task_id="task", python_callable=transform)
            script = SparkSubmitOperator(task_id="script", application="sidecar.py")
            task >> script
    """)
    sidecar = f"from pathlib import Path\nPath({str(marker)!r}).write_text('sidecar ran')\n"
    response = client.post("/api/v1/pipelines", files=[
        ("dag", ("source.py", source)), ("scripts", ("sidecar.py", sidecar)),
    ])
    assert response.status_code == 201 and not marker.exists(), response.text
    resource = f"/api/v1/pipelines/{response.json()['id']}"
    parsed = client.post(f"{resource}/parse")
    assert parsed.status_code == 200 and not marker.exists(), parsed.text
    assert parsed.json()["analysis"]["tasks"][0]["id"] == "task"
    assert parsed.json()["analysis"]["tasks"][1]["transformations"][0]["file"] == "sidecar.py"
    assert {item["code"] for item in client.get(f"{resource}/warnings").json()} >= {
        "unsupported_call", "unresolved_transformation_call",
    }


@pytest.mark.parametrize(("filename", "content", "status"), [
    ("source.txt", b"from airflow import DAG", 422),
    ("../source.py", b"from airflow import DAG", 422),
    ("broken.py", b"with DAG(:", 422),
    ("encoding.py", b"\xff", 422),
    ("large.py", b" " * (MAX_FILE_BYTES + 1), 413),
])
def test_invalid_uploads_do_not_create_records(client, filename, content, status):
    response = client.post("/api/v1/pipelines", files={"dag": (filename, content)})
    assert response.status_code == status, response.text
    assert "error" in response.json()
    assert client.get("/api/v1/pipelines").json() == []


def test_missing_pipeline_and_wrong_content_type(client):
    assert client.get(f"/api/v1/pipelines/{uuid4()}").status_code == 404
    assert client.post("/api/v1/pipelines", json={}).status_code == 415
