from uuid import UUID

from fastapi import APIRouter, status
from fastapi.responses import Response

from backend.app.api.routes import CurrentWorkspace
from backend.app.schemas.verification import VerificationReport, VerificationRequest, VerificationSummary

router = APIRouter(prefix="/api/v1/verifications", tags=["Verification"])


@router.post("", status_code=status.HTTP_201_CREATED)
def run_verification(request: VerificationRequest, workspace: CurrentWorkspace) -> VerificationReport:
    return workspace.verification.run(request)


@router.get("")
def list_verifications(workspace: CurrentWorkspace) -> list[VerificationSummary]:
    return workspace.verification.list()


@router.get("/{report_id}")
def get_verification(report_id: UUID, workspace: CurrentWorkspace) -> VerificationReport:
    return workspace.verification.get(report_id)


@router.get("/{report_id}/report")
def download_report(report_id: UUID, workspace: CurrentWorkspace) -> Response:
    report = workspace.verification.get(report_id)
    return Response(
        report.model_dump_json(indent=2) + "\n", media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="verification-{report_id}.json"'},
    )
