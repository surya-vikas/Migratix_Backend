from datetime import datetime, timedelta, timezone
from pathlib import Path
from subprocess import TimeoutExpired
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from backend.app.core.http_boundary import JSON_LIMIT
from backend.app.core.storage import StoragePathError
from backend.app.main import create_app
from backend.app.repositories.orchestrations import OrchestrationConflict
from backend.app.schemas.orchestration import OrchestrationRun, RunStatus, StartOrchestration
from backend.app.schemas.verification import Rules, VerificationReport, VerificationStatus
from benchmark import registry
from benchmark.summarize import summarize


def test_loopback_host_and_browser_origin_enforced(client, settings):
    response = client.get("/api/v1/status", headers={"Host": "foreign.invalid"})
    assert response.status_code == 400
    with TestClient(create_app(settings), base_url="http://localhost", client=("192.0.2.10", 50000)) as remote:
        assert remote.get("/health").json()["error"]["code"] == "local_access_required"
    path = "/api/v1/examples/regional-sales/analyze"
    assert client.post(path, headers={"Origin": "https://foreign.invalid"}).status_code == 403
    assert client.post(path, headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert client.get("/api/v1/pipelines").json() == []
    approved = client.post(path, headers={"Origin": "http://127.0.0.1:5173"})
    assert approved.status_code == 201
    assert approved.headers["cache-control"] == "no-store"
    assert approved.headers["x-content-type-options"] == "nosniff"


def test_body_limits_and_malformed_upload_leave_no_state(client):
    response = client.post(
        "/api/v1/orchestrations", headers={"Content-Type": "application/json"},
        content=(chunk for chunk in (b" " * JSON_LIMIT, b" ")),
    )
    assert response.status_code == 413
    assert client.post("/api/v1/orchestrations", headers={"Content-Encoding": "gzip"}, content=b"{}").status_code == 415
    assert client.post("/api/v1/pipelines", headers={"Content-Type": "multipart/form-data"}, content=b"").status_code == 400
    assert client.get("/api/v1/orchestrations").json() == []
    assert client.get("/api/v1/pipelines").json() == []


def test_credential_like_upload_rejected_before_persistence(client, settings):
    token = b"dapi" + b"a" * 24
    response = client.post("/api/v1/pipelines", files={"dag": ("source.py", b"secret = '" + token + b"'\n")})
    assert response.status_code == 422 and token not in response.content
    assert list((settings.data_dir / "uploads").iterdir()) == []


def test_linked_source_is_rejected_on_parse(client, settings, tmp_path):
    outside = tmp_path / "unrelated.py"
    outside.write_text("from airflow import DAG\nwith DAG('external'):\n    pass\n", encoding="utf-8")
    uploaded = client.post("/api/v1/pipelines", files={"dag": ("valid.py", "x = 1")}).json()
    source = settings.data_dir / "uploads" / uploaded["id"] / "dag.py"
    source.unlink()
    source.symlink_to(outside)
    response = client.post(f"/api/v1/pipelines/{uploaded['id']}/parse")
    assert response.status_code == 422
    assert "external" not in response.text


def test_linked_artifacts_and_invalid_saved_configuration_are_rejected(client, settings, tmp_path):
    source = client.post("/api/v1/examples/regional-sales/analyze").json()
    job = client.post("/api/v1/migration-jobs", json={"pipeline_id": source["id"]}).json()
    folder = settings.data_dir / "generated" / "migrations" / job["id"]
    root = f"/api/v1/migration-jobs/{job['id']}"
    outside = tmp_path / "unrelated.bin"
    outside.write_bytes(b"private unrelated data")
    archive = folder / "bundle.zip"
    archive.unlink()
    archive.symlink_to(outside)
    assert client.get(f"{root}/artifacts").status_code == 409
    (folder / "job.json").write_text("{ broken", encoding="utf-8")
    assert client.get(f"{root}/configuration").status_code == 409


def test_corrupt_and_linked_reports_do_not_break_other_history(client, settings, tmp_path):
    root = settings.data_dir / "reports" / "verifications"
    broken, linked = uuid4(), uuid4()
    (root / str(broken)).mkdir()
    (root / str(broken) / "report.json").write_text("broken", encoding="utf-8")
    outside = tmp_path / "unrelated"
    outside.mkdir()
    (outside / "report.json").write_text("private unrelated file", encoding="utf-8")
    (root / str(linked)).symlink_to(outside, target_is_directory=True)
    assert client.get("/api/v1/verifications").json() == []
    assert client.get("/api/v1/overview").status_code == 200
    for report_id in (broken, linked):
        response = client.get(f"/api/v1/verifications/{report_id}/report")
        assert response.status_code == 409 and "private unrelated" not in response.text


def test_worker_deadline_cleans_scratch_and_uses_private_runtime(client, monkeypatch, tmp_path):
    seen = {}

    class TimedOut:
        pid = 42

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def wait(self, timeout):
            raise TimeoutExpired("worker", timeout)

    def open_worker(argv, **kwargs):
        seen.update(kwargs)
        seen["argv"] = argv
        env = kwargs["env"]
        assert "DATABRICKS_TOKEN" not in env and "PYTHONPATH" not in env
        assert Path(env["HOME"]).parent == Path(kwargs["cwd"])
        (Path(env["TMPDIR"]) / "worker-temp").write_text("test", encoding="utf-8")
        return TimedOut()

    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("DATABRICKS_TOKEN", "example-only")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    monkeypatch.setattr("backend.app.services.verification.subprocess.Popen", open_worker)
    killed = []
    monkeypatch.setattr("backend.app.services.verification.os.killpg", lambda pid, _signal: killed.append(pid))
    response = client.post("/api/v1/verifications", json={})
    assert response.json()["status"] == "execution_failed"
    assert killed == [42] and seen["start_new_session"] is True
    assert seen["argv"][1:3] == ["-I", "-c"]
    assert not Path(seen["cwd"]).exists()


def test_failed_report_publication_cleans_reserved_directory(client, settings, monkeypatch):
    verification = client.app.state.workspace.verification
    report_id = uuid4()
    replace = Path.replace

    def fail_publish(path, target):
        if path.name == "report.pending":
            raise OSError("simulated write failure")
        return replace(path, target)

    monkeypatch.setattr(verification, "_verify", lambda request, candidate: VerificationReport(
        id=report_id, created_at=datetime.now(timezone.utc), request=request,
        status=VerificationStatus.INCONCLUSIVE, rules=Rules(),
    ))
    monkeypatch.setattr(Path, "replace", fail_publish)
    assert client.post("/api/v1/verifications", json={}).status_code == 409
    assert not (settings.data_dir / "reports" / "verifications" / str(report_id)).exists()
    assert not verification.slot.locked()


def test_expired_generation_cannot_publish(client):
    jobs = client.app.state.workspace.jobs
    job = uuid4()
    jobs.start_generation(job, uuid4(), "interrupted", datetime.now(timezone.utc) - timedelta(hours=1))
    response = client.get(f"/api/v1/migration-jobs/{job}").json()
    assert response["status"] == "failed" and "interrupted" in response["error"]
    assert not jobs.finish_generation(job, error="late")
    assert client.get(f"/api/v1/migration-jobs/{job}").json() == response


def test_expired_run_cannot_write_or_activate(client):
    repository = client.app.state.workspace.orchestration.repository
    past = datetime.now(timezone.utc) - timedelta(hours=1)
    stale = OrchestrationRun(
        id=uuid4(), created_at=past, updated_at=past, request=StartOrchestration(),
        retry_limit=1, pipeline_key="regional_sales", status=RunStatus.RUNNING,
    )
    repository.create(stale)
    repository.expire_interrupted()
    with pytest.raises(OrchestrationConflict):
        repository.save(stale)
    with pytest.raises(OrchestrationConflict):
        repository.finish_verified(stale, UUID(int=1), UUID(int=2))
    assert repository.get(stale.id).status == RunStatus.FAILED
    assert repository.active("regional_sales") is None


def test_benchmark_checks_bytes_before_execution(monkeypatch):
    script = registry.REGIONAL.script
    actual = registry.normalized
    monkeypatch.setattr(registry, "normalized", lambda path: (
        b"# a changed fixture\n" if path == script else actual(path)
    ))
    with pytest.raises(ValueError, match="registered digest"):
        registry.registered_bytes(script)


def test_benchmark_evidence_reader_rejects_linked_trial(tmp_path):
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    (unrelated / "raw.json").write_text("unrelated", encoding="utf-8")
    (evidence / "trial-1").symlink_to(unrelated, target_is_directory=True)
    with pytest.raises(StoragePathError):
        summarize(evidence)
