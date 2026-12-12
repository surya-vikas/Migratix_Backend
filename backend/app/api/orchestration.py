from typing import Literal
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, status
from fastapi.responses import Response

from backend.app.api.routes import CurrentWorkspace
from backend.app.schemas.orchestration import ActiveMigration, ApproveReplacement, OrchestrationRun, OrchestrationSummary, StartOrchestration

router = APIRouter(prefix="/api/v1/orchestrations", tags=["Orchestration"])


@router.post("", status_code=status.HTTP_202_ACCEPTED)
def start_orchestration(
    request: StartOrchestration, background: BackgroundTasks, workspace: CurrentWorkspace,
) -> OrchestrationRun:
    run = workspace.orchestration.enqueue(request)
    background.add_task(workspace.orchestration.process, run.id)
    return run


@router.get("")
def list_orchestrations(workspace: CurrentWorkspace) -> list[OrchestrationSummary]:
    workspace.orchestration.repository.expire_interrupted()
    return workspace.orchestration.repository.list()


@router.get("/active/{pipeline_key}")
def active_migration(pipeline_key: Literal["regional_sales"], workspace: CurrentWorkspace) -> ActiveMigration | None:
    return workspace.orchestration.repository.active(pipeline_key)


@router.get("/{run_id}")
def get_orchestration(run_id: UUID, workspace: CurrentWorkspace) -> OrchestrationRun:
    workspace.orchestration.repository.expire_interrupted()
    return workspace.orchestration.repository.get(run_id)


@router.get("/{run_id}/report")
def export_orchestration(run_id: UUID, workspace: CurrentWorkspace) -> Response:
    workspace.orchestration.repository.expire_interrupted()
    report = workspace.orchestration.repository.get(run_id)
    return Response(
        report.model_dump_json(indent=2) + "\n", media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="orchestration-{run_id}.json"'},
    )


@router.post("/{run_id}/approve")
def approve_replacement(run_id: UUID, request: ApproveReplacement, workspace: CurrentWorkspace) -> OrchestrationRun:
    return workspace.orchestration.approve(run_id, request.expected_active_migration_id)
