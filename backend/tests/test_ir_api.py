import json
import sqlite3

from backend.app.schemas.ir import WorkflowIR


def test_every_bundled_pipeline_produces_a_valid_ir(client):
    examples = client.get("/api/v1/examples").json()
    assert len(examples) == 3
    for example in examples:
        detail = client.post(f"/api/v1/examples/{example['id']}/analyze").json()
        response = client.get(f"/api/v1/pipelines/{detail['id']}/ir")
        assert response.status_code == 200, response.text
        ir = WorkflowIR.model_validate_json(response.content)
        assert ir.pipeline.id == detail["analysis"]["dag"]["id"]
        assert [edge.model_dump() for edge in ir.dependencies] == detail["analysis"]["graph"]["edges"]
        assert any(task.operations for task in ir.tasks)


def test_pending_and_cyclic_source_have_meaningful_api_errors(client):
    dag = (
        "from airflow import DAG\nfrom airflow.operators.empty import EmptyOperator\n"
        "with DAG('cycle'):\n    a = EmptyOperator(task_id='a')\n    a >> a\n"
    )
    response = client.post("/api/v1/pipelines", files={"dag": ("source.py", dag)})
    assert response.status_code == 201
    path = f"/api/v1/pipelines/{response.json()['id']}"
    assert client.get(f"{path}/ir").status_code == 409
    assert client.post(f"{path}/parse").json()["analysis"]["valid"] is False
    error = client.get(f"{path}/ir")
    assert error.status_code == 422 and error.json()["error"]["code"] == "invalid_ir"
    assert "a → a" in error.json()["error"]["message"]


def test_saved_phase_two_analysis_is_supported_without_mutating_it(client, settings):
    detail = client.post("/api/v1/examples/regional-sales/analyze").json()
    old = detail["analysis"]
    old.pop("lineage_version")
    old["dag"].pop("source")
    for task in old["tasks"]:
        task.pop("source")
        for script in task["transformations"]:
            script["operations"] = [
                {key: operation[key] for key in ("name", "expression", "parameters", "file", "line")}
                for operation in script["operations"]
            ]
    with sqlite3.connect(settings.database_path) as database:
        database.execute(
            "UPDATE source_pipelines SET analysis_json = ? WHERE id = ?", (json.dumps(old), detail["id"])
        )
    path = f"/api/v1/pipelines/{detail['id']}"
    response = client.get(f"{path}/ir")
    assert response.status_code == 200, response.text
    ir = WorkflowIR.model_validate_json(response.content)
    assert any(operation.kind == "write_parquet" for task in ir.tasks for operation in task.operations)
    assert client.get(path).json()["analysis"]["lineage_version"] is None
