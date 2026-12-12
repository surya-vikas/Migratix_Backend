from uuid import UUID

from fastapi import APIRouter, status
from fastapi.responses import Response

from backend.app.api.routes import CurrentWorkspace
from backend.app.schemas.migration import DatabricksJob, MigrationResult, MigrationWarning, StartMigration
from backend.app.schemas.reporting import MigrationReport
from backend.app.services.migrations import ArtifactsUnavailable

router = APIRouter(prefix="/api/v1/migration-jobs", tags=["Migrations"])


@router.post("", status_code=status.HTTP_201_CREATED)
def start_migration(request: StartMigration, workspace: CurrentWorkspace) -> MigrationResult:
    return workspace.migrations.start(request.pipeline_id)


@router.get("/{job_id}")
def migration_status(job_id: UUID, workspace: CurrentWorkspace) -> MigrationResult:
    return workspace.migrations.get(job_id)


@router.get("/{job_id}/report")
def migration_report(job_id: UUID, workspace: CurrentWorkspace) -> MigrationReport:
    return workspace.reporting.migration_report(job_id)


@router.get("/{job_id}/report/download", response_class=Response)
def download_migration_report(job_id: UUID, workspace: CurrentWorkspace) -> Response:
    report = workspace.reporting.migration_report(job_id)
    return Response(
        report.model_dump_json(indent=2) + "\n",
        media_type="application/json",
        headers={"Content-Disposition": f'attachment; filename="migration-report-{job_id}.json"'},
    )


@router.get("/{job_id}/configuration", response_model_exclude_none=True)
def migration_configuration(job_id: UUID, workspace: CurrentWorkspace) -> DatabricksJob:
    return workspace.migrations.configuration(job_id)


@router.get("/{job_id}/warnings")
def migration_warnings(job_id: UUID, workspace: CurrentWorkspace) -> list[MigrationWarning]:
    result = workspace.migrations.get(job_id)
    if result.summary is None:
        raise ArtifactsUnavailable("The migration has no completed mapping report.")
    return result.summary.warnings


@router.get("/{job_id}/artifacts")
def migration_artifacts(job_id: UUID, workspace: CurrentWorkspace) -> Response:
    return Response(
        workspace.migrations.artifact_bytes(job_id, "bundle.zip"),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="migration-{job_id}.zip"'},
    )
