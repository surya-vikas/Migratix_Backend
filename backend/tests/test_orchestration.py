from datetime import datetime, timezone
from uuid import uuid4
from zipfile import ZipFile

import pytest

from backend.app.schemas.verification import Difference, Fault, OutputComparison, Rules, VerificationCase, VerificationReport, VerificationStatus


@pytest.fixture
def controlled_verifier(client, monkeypatch):
    service = client.app.state.workspace.verification
    calls = []

    def verify(request, candidate):
        calls.append((request, candidate))
        if request.dataset == "nominal" and request.fault == Fault.FILTER_OPERATOR:
            status = VerificationStatus.EQUIVALENT
        elif request.dataset == "nominal":
            status = VerificationStatus.INCONCLUSIVE
        elif request.fault is not None:
            status = VerificationStatus.NOT_EQUIVALENT
        else:
            status = VerificationStatus.EQUIVALENT
        return VerificationReport(
            id=uuid4(), created_at=datetime.now(timezone.utc), request=request,
            verified_migration_job_id=candidate, rules=Rules(), status=status,
            cases=[VerificationCase(
                id="controlled", dataset=request.dataset, fault=request.fault,
                status=status, expected_on_fixture=status, duration_seconds=0.1,
                outputs=[OutputComparison(
                    output="regional_sales", status=status,
                    differences=[Difference(category="row_values", message="The aggregate differs.")]
                    if status == VerificationStatus.NOT_EQUIVALENT else [],
                )],
            )],
        )

    monkeypatch.setattr(service, "_verify", verify)
    return calls


def create_run(client, **request):
    response = client.post("/api/v1/orchestrations", json=request)
    assert response.status_code == 202, response.text
    assert response.json()["status"] == "queued"
    resource = f"/api/v1/orchestrations/{response.json()['id']}"
    completed = client.get(resource)
    assert completed.status_code == 200
    return resource, completed.json()


def test_successful_automatic_migration_keeps_evidence(client, controlled_verifier):
    path, run = create_run(client)
    assert run["status"] == "succeeded", run
    assert [stage["name"] for stage in run["stages"]] == [
        "analyze", "generate_ir", "validate_ir", "generate_target", "execute", "verify", "recommend", "report",
    ]
    assert all(stage["status"] == "complete" for stage in run["stages"])
    assert len(controlled_verifier) == 1
    attempt = run["attempts"][0]
    assert attempt["status"] == "equivalent" and attempt["verification_id"]
    factors = attempt["confidence"]["factors"]
    assert sum(item["weight"] for item in factors) == 100
    assert attempt["confidence"]["score"] == round(sum(item["weight"] * item["observed_fraction"] for item in factors), 2)
    assert run["activation"]["decision"] == "initial"
    assert client.get("/api/v1/orchestrations/active/regional_sales").json()["migration_id"] == attempt["migration_id"]
    assert client.get(path + "/report").json() == run


def test_registered_fault_generates_correction_and_keeps_both_artifacts(client, settings, controlled_verifier):
    _, run = create_run(client, exercise_fault="aggregation", retry_limit=2)
    old, corrected = run["attempts"]
    assert run["status"] == "succeeded"
    assert old["candidate"] == "fault_rehearsal" and old["status"] == "not_equivalent"
    assert old["confidence"]["score"] == 49
    assert old["suggestions"][0]["code"] == "restore_aggregation"
    assert old["suggestions"][0]["applied_in_attempt"] == 2
    assert corrected["candidate"] == "corrected" and corrected["status"] == "equivalent"
    assert old["migration_id"] != corrected["migration_id"]
    for attempt in run["attempts"]:
        location = settings.data_dir / "generated" / "migrations" / attempt["migration_id"]
        assert (location / "bundle.zip").is_file()
        assert client.get(f"/api/v1/verifications/{attempt['verification_id']}").status_code == 200
    assert len(controlled_verifier) == 2


def test_zero_retry_limit_leaves_failed_candidate_and_suggestion(client, controlled_verifier):
    _, run = create_run(client, exercise_fault="aggregation", retry_limit=0)
    assert run["status"] == "needs_review" and not run["activation"]
    assert len(run["attempts"]) == len(controlled_verifier) == 1
    assert run["attempts"][0]["suggestions"][0]["eligible_for_retry"]
    assert run["attempts"][0]["suggestions"][0]["applied_in_attempt"] is None
    assert "retry limit was zero" in run["message"]


def test_failed_correction_cannot_activate_or_repeat(client, controlled_verifier, monkeypatch):
    service = client.app.state.workspace.verification
    verify = service._verify

    def mismatching_candidate(request, candidate):
        report = verify(request, candidate)
        if request.fault is None:
            report.status = report.cases[0].status = VerificationStatus.NOT_EQUIVALENT
            report.cases[0].outputs[0].differences = [
                Difference(category="row_values", message="The correction still differs."),
            ]
        return report

    monkeypatch.setattr(service, "_verify", mismatching_candidate)
    _, run = create_run(client, exercise_fault="aggregation", retry_limit=3)
    assert run["status"] == "needs_review" and run["activation"] is None
    assert len(controlled_verifier) == 2
    assert [attempt["status"] for attempt in run["attempts"]] == ["not_equivalent", "not_equivalent"]
    assert run["attempts"][-1]["suggestions"][0]["code"] == "row_values"


def test_inconclusive_verification_cannot_retry_or_activate(client, controlled_verifier):
    _, run = create_run(client, dataset="nominal", retry_limit=3)
    assert run["status"] == "inconclusive" and run["activation"] is None
    assert len(run["attempts"]) == len(controlled_verifier) == 1
    assert run["attempts"][0]["confidence"]["score"] <= 59


def test_masked_rehearsal_fault_cannot_activate(client, controlled_verifier):
    _, run = create_run(client, dataset="nominal", exercise_fault="filter_operator", retry_limit=3)
    attempt, = run["attempts"]
    assert run["status"] == attempt["status"] == "inconclusive"
    assert run["activation"] is None and len(controlled_verifier) == 1
    assert attempt["verification_status"] == "equivalent_for_tested_input"
    assert attempt["confidence"]["score"] == 59
    assert attempt["suggestions"][0]["code"] == "masked_fault"


def test_uploaded_unsupported_source_is_static_only(client, controlled_verifier, tmp_path):
    marker = tmp_path / "must-not-exist"
    script = f"""
from airflow import DAG
from something import CustomOperator
open({str(marker)!r}, "w").write("executed")
with DAG("external"):
    task = CustomOperator(task_id="unknown")
"""
    upload = client.post("/api/v1/pipelines", files={"dag": ("example.py", script)}).json()
    _, run = create_run(client, pipeline_id=upload["id"])
    assert run["status"] == "needs_review" and run["attempts"][0]["status"] == "blocked"
    assert not controlled_verifier and not marker.exists()
    assert run["attempts"][0]["migration_id"] and run["attempts"][0]["suggestions"]


def test_replacement_requires_approval_and_compares_incumbent(client, controlled_verifier, settings):
    _, first = create_run(client)
    second_path, second = create_run(client)
    third_path, third = create_run(client)
    incumbent = first["activation"]["candidate_id"]
    assert second["status"] == third["status"] == "awaiting_approval"
    assert second["activation"]["previous_id"] == third["activation"]["previous_id"] == incumbent
    assert client.get("/api/v1/orchestrations/active/regional_sales").json()["migration_id"] == incumbent
    confirmation = {"expected_active_migration_id": incumbent}
    accepted = client.post(second_path + "/approve", json=confirmation)
    assert accepted.status_code == 200 and accepted.json()["activation"]["decision"] == "approved"
    assert client.post(second_path + "/approve", json=confirmation).json() == accepted.json()
    stale = client.post(third_path + "/approve", json=confirmation)
    assert stale.status_code == 409
    assert client.get(third_path).json()["activation"]["previous_id"] == second["activation"]["candidate_id"]
    assert (settings.data_dir / "generated" / "migrations" / incumbent / "bundle.zip").is_file()
    assert len(controlled_verifier) == 3


@pytest.mark.parametrize("changed", ["script", "bundle"])
def test_tampered_verified_artifact_cannot_be_approved(client, controlled_verifier, settings, changed):
    _, first = create_run(client)
    path, second = create_run(client)
    target = settings.data_dir / "generated" / "migrations" / second["activation"]["candidate_id"]
    if changed == "script":
        (target / "tasks" / "aggregate.py").write_text("# changed after verification\n", encoding="utf-8")
    else:
        with ZipFile(target / "bundle.zip", "a") as bundle:
            bundle.writestr("tasks/unexpected.py", "# changed after verification\n")
    response = client.post(path + "/approve", json={"expected_active_migration_id": first["activation"]["candidate_id"]})
    assert response.status_code == 409
    assert "artifacts changed" in response.json()["error"]["message"]


def test_invalid_workflow_and_retry_limit(client, controlled_verifier):
    assert client.post("/api/v1/orchestrations", json={"retry_limit": 4}).status_code == 422
    upload = client.post("/api/v1/pipelines", files={"dag": ("example.py", "x = 1")}).json()
    _, run = create_run(client, pipeline_id=upload["id"])
    assert run["status"] == "needs_review" and run["stages"][0]["status"] == "blocked"
    assert not controlled_verifier
