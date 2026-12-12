from datetime import datetime, timedelta, timezone
from uuid import uuid4

from backend.app.schemas.verification import Rules, VerificationReport, VerificationRequest, VerificationStatus
from backend.app.verification.fixtures import DAG, SCRIPT


def upload_regional_sales(client, settings, *, suffix=b""):
    response = client.post("/api/v1/pipelines", files=[
        ("dag", (DAG, (settings.examples_dir / DAG).read_bytes() + suffix)),
        ("scripts", (SCRIPT, (settings.examples_dir / SCRIPT).read_bytes())),
    ])
    assert response.status_code == 201, response.text
    return response.json()["id"]


def migrate(client, source_id):
    response = client.post("/api/v1/migration-jobs", json={"pipeline_id": source_id})
    assert response.status_code == 201, response.text
    return response.json()


def test_upload_to_downloaded_report_with_real_local_spark(client, settings):
    assert client.get("/api/v1/overview").json()["verification_success_rate"] is None
    source_id = upload_regional_sales(client, settings)
    path = f"/api/v1/pipelines/{source_id}"
    parsed = client.post(f"{path}/parse").json()["analysis"]
    assert parsed["valid"] and parsed["graph"]["edges"]
    ir = client.get(f"{path}/ir").json()
    assert ir["pipeline"]["id"] == "regional_sales"
    migration = migrate(client, source_id)
    assert migration["status"] == "succeeded"
    job_path = f"/api/v1/migration-jobs/{migration['id']}"
    assert client.get(f"{job_path}/artifacts").content.startswith(b"PK")
    generated = client.get(f"{job_path}/report").json()
    assert generated["verification"] is None and generated["confidence"]["score"] <= 59
    assert generated["execution"]["status"] == "not_run"

    verification = client.post("/api/v1/verifications", json={"migration_job_id": migration["id"]}).json()
    assert verification["status"] == "equivalent_for_tested_input", verification
    output, = verification["cases"][0]["outputs"]
    assert output["source_rows"] == output["target_rows"] > 0
    assert output["source_schema"] == output["target_schema"] and not output["differences"]

    report = client.get(f"{job_path}/report").json()
    download = client.get(f"{job_path}/report/download")
    assert download.headers["content-disposition"].startswith("attachment;")
    assert download.json() == report
    assert report["pipeline"]["id"] == source_id and report["pipeline"]["filename"] == DAG
    assert report["verification"]["verified_migration_job_id"] == migration["id"]
    assert report["execution"]["status"] == "completed" and report["execution"]["recorded_cases"] == 1
    assert len(report["migration"]["summary"]["operations"]) > 0
    assert any(item["archive_member"] == "tasks/aggregate.py" for item in report["artifacts"])
    assert report["confidence"]["score"] > 59 and report["limitations"]

    overview = client.get("/api/v1/overview").json()
    assert overview["total_pipelines"] == overview["total_migration_jobs"] == overview["successful_migrations"] == 1
    assert overview["failed_migrations"] == 0 and overview["verification_success_rate"] == 100
    job, = client.get("/api/v1/migration-jobs").json()["items"]
    assert job["verification_id"] == verification["id"] and job["verification_status"] == verification["status"]
    assert job["source"] == report["source_platform"] and job["target"] == report["target_platform"]


def test_edited_upload_cannot_borrow_registered_execution_evidence(client, settings, monkeypatch):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("The worker must never run an unregistered uploaded source")

    monkeypatch.setattr("backend.app.services.verification.subprocess.Popen", fail_if_called)
    source_id = upload_regional_sales(client, settings, suffix=b"\n# An unregistered source revision\n")
    assert client.post(f"/api/v1/pipelines/{source_id}/parse").json()["analysis"]["valid"]
    job = migrate(client, source_id)
    status = client.post("/api/v1/verifications", json={"migration_job_id": job["id"]}).json()
    assert status["status"] == "inconclusive" and not status["cases"]
    report = client.get(f"/api/v1/migration-jobs/{job['id']}/report").json()
    assert report["verification"]["id"] == status["id"]
    assert report["errors"] and report["confidence"]["score"] <= 59


def test_dashboard_counts_latest_linked_evidence_and_blocking_mappings(client, settings):
    source = client.post("/api/v1/pipelines", files={"dag": (
        "custom.py", "from airflow import DAG\nfrom package import CustomOperator\nwith DAG('blocked'):\n    task = CustomOperator(task_id='manual')\n",
    )}).json()["id"]
    client.post(f"/api/v1/pipelines/{source}/parse")
    blocked = migrate(client, source)
    assert blocked["summary"]["unsupported_tasks"] == 1
    root = settings.data_dir / "reports" / "verifications"
    now = datetime.now(timezone.utc)
    for offset, migration_job_id, status in [
        (0, blocked["id"], VerificationStatus.EQUIVALENT),
        (1, blocked["id"], VerificationStatus.INCONCLUSIVE),
        (2, None, VerificationStatus.EQUIVALENT),
        (3, uuid4(), VerificationStatus.EQUIVALENT),
    ]:
        report = VerificationReport(
            id=uuid4(), created_at=now + timedelta(seconds=offset), rules=Rules(), status=status,
            request=VerificationRequest(migration_job_id=migration_job_id),
        )
        directory = root / str(report.id)
        directory.mkdir()
        (directory / "report.json").write_text(report.model_dump_json(), encoding="utf-8")
    overview = client.get("/api/v1/overview").json()
    assert overview["total_migration_jobs"] == 1 and overview["successful_migrations"] == 0
    assert overview["verification_success_rate"] == 0 and sum(overview["verification_counts"].values()) == 1
    assert overview["recent_jobs"][0]["requires_review"]
    assert overview["recent_jobs"][0]["verification_status"] == "inconclusive"
    report = client.get(f"/api/v1/migration-jobs/{blocked['id']}/report").json()
    assert report["recommendations"] and report["source_diagnostics"]
