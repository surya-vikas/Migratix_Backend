import ast
import json
from io import BytesIO
from uuid import uuid4
from zipfile import ZipFile


def test_all_bundled_workflows_generate_jobs_and_downloadable_scripts(client, settings):
    for example in client.get("/api/v1/examples").json():
        pipeline = client.post(f"/api/v1/examples/{example['id']}/analyze").json()
        response = client.post("/api/v1/migration-jobs", json={"pipeline_id": pipeline["id"]})
        assert response.status_code == 201, response.text
        job = response.json()
        assert job["status"] == "succeeded", job
        path = f"/api/v1/migration-jobs/{job['id']}"
        assert client.get(path).json() == job
        summary = job["summary"]
        assert summary["dependencies_preserved"] and summary["estimated_completeness"] == 100, summary
        assert client.get(path + "/warnings").json() == summary["warnings"]
        configuration = client.get(path + "/configuration").json()
        response = client.get(path + "/artifacts")
        assert response.status_code == 200 and response.headers["content-type"] == "application/zip"
        with ZipFile(BytesIO(response.content)) as archive:
            assert set(archive.namelist()) == set(summary["generated_files"]) - {"bundle.zip"}
            assert json.loads(archive.read("job.json")) == configuration
            for task in configuration["tasks"]:
                script = "tasks/" + task["task_key"] + ".py"
                ast.parse(archive.read(script).decode())
                assert (settings.data_dir / "generated" / "migrations" / job["id"] / script).is_file()
    assert client.get("/api/v1/migration-jobs").json()["total"] == 3


def test_repeated_generation_keeps_previous_artifacts(client, settings):
    pipeline = client.post("/api/v1/examples/regional-sales/analyze").json()
    first = client.post("/api/v1/migration-jobs", json={"pipeline_id": pipeline["id"]}).json()
    one = settings.data_dir / "generated" / "migrations" / first["id"] / "bundle.zip"
    original = one.read_bytes()
    second = client.post("/api/v1/migration-jobs", json={"pipeline_id": pipeline["id"]}).json()
    assert second["id"] != first["id"] and one.read_bytes() == original


def test_migration_requires_parsed_pipeline(client):
    upload = client.post("/api/v1/pipelines", files={"dag": ("source.py", "x = 1")}).json()
    response = client.post("/api/v1/migration-jobs", json={"pipeline_id": upload["id"]})
    assert response.status_code == 409 and response.json()["error"]["code"] == "analysis_pending"
    assert client.get(f"/api/v1/migration-jobs/{uuid4()}/artifacts").status_code == 404
