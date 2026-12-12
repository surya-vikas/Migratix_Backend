from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from backend.app.schemas.workspace import (
    DashboardOverview,
    ErrorResponse,
    ExamplePipeline,
    Health,
    JobList,
    JobQuery,
    ProjectStatus,
)
from backend.app.services.workspace import Workspace

router = APIRouter()


def get_workspace(request: Request) -> Workspace:
    return request.app.state.workspace


CurrentWorkspace = Annotated[Workspace, Depends(get_workspace)]


@router.get("/health", tags=["System"], responses={503: {"model": ErrorResponse}})
def health(workspace: CurrentWorkspace) -> Health:
    workspace.jobs.check()
    return Health()


@router.get("/api/v1/status", tags=["System"])
def project_status(workspace: CurrentWorkspace) -> ProjectStatus:
    return workspace.status()


@router.get("/api/v1/overview", tags=["System"])
def dashboard_overview(workspace: CurrentWorkspace) -> DashboardOverview:
    return workspace.reporting.overview()


@router.get("/api/v1/examples", tags=["Pipelines"])
def list_examples(workspace: CurrentWorkspace) -> list[ExamplePipeline]:
    return workspace.examples


@router.get(
    "/api/v1/migration-jobs",
    tags=["Migrations"],
    responses={422: {"model": ErrorResponse}},
)
def list_jobs(
    query: Annotated[JobQuery, Query()], workspace: CurrentWorkspace
) -> JobList:
    jobs, total = workspace.jobs.list(
        limit=query.limit, offset=query.offset, status=query.status
    )
    return JobList(
        items=workspace.reporting.job_rows(jobs, workspace.verification.latest_by_migration()),
        total=total,
        limit=query.limit,
        offset=query.offset,
    )
