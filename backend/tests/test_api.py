import sqlite3

import pytest


def test_health_and_startup_create_storage(client, settings):
    assert client.get("/health").json() == {"status": "ok", "database": "ready"}
    assert settings.database_path.is_file()
    for name in ("uploads", "generated", "datasets", "reports"):
        assert (settings.data_dir / name).is_dir()


def test_status_and_catalog(client, settings):
    response = client.get("/api/v1/status")
    assert response.status_code == 200
    status = response.json()
    assert status["phase"] == 11
    assert status["migration_job_count"] == 0
    assert status["migration_available"] is True
    assert status["verification_available"] is True

    response = client.get("/api/v1/examples")
    assert response.status_code == 200
    examples = response.json()
    assert status["example_count"] == len(examples) > 0
    assert len({example["id"] for example in examples}) == len(examples)
    assert all((settings.examples_dir / example["file_name"]).is_file() for example in examples)


def test_job_api_reads_persisted_rows_without_sample_seeding(client, settings):
    assert client.get("/api/v1/migration-jobs").json() == {
        "items": [], "total": 0, "limit": 20, "offset": 0
    }
    with sqlite3.connect(settings.database_path) as connection:
        connection.execute(
            "INSERT INTO migration_jobs VALUES (?, ?, ?, ?)",
            ("job-1", "Orders", "queued", "2026-12-01T09:00:00+00:00"),
        )
    response = client.get("/api/v1/migration-jobs?status=queued&limit=1")
    assert response.status_code == 200
    assert response.json()["items"] == [{
        "id": "job-1",
        "pipeline_name": "Orders",
        "status": "queued",
        "created_at": "2026-12-01T09:00:00Z",
        "source": "Apache Airflow + PySpark",
        "target": "Databricks Workflows + PySpark",
        "requires_review": False,
        "verification_id": None,
        "verification_status": None,
    }]
    assert client.get("/api/v1/migration-jobs?status=failed").json()["total"] == 0


@pytest.mark.parametrize("query", ["limit=0", "offset=-1", "status=unknown", "extra=1"])
def test_validation_error_envelope(client, query):
    response = client.get(f"/api/v1/migration-jobs?{query}")
    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["details"]
    assert "input" not in error["details"][0]


def test_error_responses_and_cors(client, settings):
    assert client.get("/missing").json()["error"]["code"] == "not_found"
    assert client.post("/health").status_code == 405
    with sqlite3.connect(settings.database_path) as connection:
        connection.execute("DROP TABLE migration_jobs")
    response = client.get("/health", headers={"Origin": settings.cors_origins[0]})
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "unavailable"
    assert response.headers["Access-Control-Allow-Origin"] == settings.cors_origins[0]
    response = client.get("/health", headers={"Origin": "https://unlisted.example"})
    assert "access-control-allow-origin" not in response.headers
