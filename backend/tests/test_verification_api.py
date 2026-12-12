import sys
from uuid import UUID, uuid4

from backend.app.schemas.verification import Fault, VerificationStatus as Status
from backend.app.services.verification import VerificationService
from backend.app.verification.fixtures import build_fixture, expected_outcome


def test_fixtures_and_all_faults_statically_generate():
    for fault in [None, *Fault]:
        package, traces = build_fixture(uuid4(), fault)
        assert package.summary.migrated_tasks == package.summary.total_tasks
        assert traces and all(trace.file.endswith(".py") for trace in traces)
    assert expected_outcome("edge", Fault.MISSING_TRANSFORMATION) == Status.NOT_EQUIVALENT
    assert expected_outcome("nominal", Fault.MISSING_TRANSFORMATION) == Status.EQUIVALENT


def test_unregistered_migration_is_inconclusive_and_is_persisted(client, settings, monkeypatch):
    def reject_worker(*_, **__):
        raise AssertionError("an unregistered migration cannot reach Spark")

    monkeypatch.setattr("backend.app.services.verification.subprocess.Popen", reject_worker)
    detail = client.post("/api/v1/examples/daily-orders/analyze").json()
    job = client.post("/api/v1/migration-jobs", json={"pipeline_id": detail["id"]}).json()
    response = client.post("/api/v1/verifications", json={"migration_job_id": job["id"]})
    assert response.status_code == 201
    report = response.json()
    assert report["status"] == Status.INCONCLUSIVE and not report["cases"]
    path = f"/api/v1/verifications/{report['id']}"
    assert client.get(path).json() == report
    assert client.get(f"{path}/report").json() == report
    assert client.get("/api/v1/verifications").json()[0]["id"] == report["id"]
    assert (settings.data_dir / "reports" / "verifications" / report["id"] / "report.json").is_file()


def test_saved_regional_package_verifies_identity_before_execution(client, settings):
    detail = client.post("/api/v1/examples/regional-sales/analyze").json()
    job = client.post("/api/v1/migration-jobs", json={"pipeline_id": detail["id"]}).json()
    service: VerificationService = client.app.state.workspace.verification
    service.check_saved_candidate(UUID(job["id"]))
    target = settings.data_dir / "generated" / "migrations" / job["id"] / "tasks" / "aggregate.py"
    target.write_text("# altered after generation\n", encoding="utf-8")
    report = client.post("/api/v1/verifications", json={"migration_job_id": job["id"]}).json()
    assert report["status"] == Status.INCONCLUSIVE
    assert "did not match" in report["message"]


def test_worker_failure_returns_execution_failed(client, monkeypatch):
    import subprocess
    original = subprocess.Popen

    def fail(*_, **kwargs):
        return original([sys.executable, "-c", "raise SystemExit(3)"], **kwargs)

    monkeypatch.setattr("backend.app.services.verification.subprocess.Popen", fail)
    report = client.post("/api/v1/verifications", json={"mode": "case"}).json()
    assert report["status"] == Status.EXECUTION_FAILED
    assert "could not complete" in report["message"]


def test_invalid_suite_request_and_missing_report(client):
    assert client.post("/api/v1/verifications", json={"mode": "suite", "fault": "filter_operator"}).status_code == 422
    assert client.get(f"/api/v1/verifications/{uuid4()}").status_code == 404
