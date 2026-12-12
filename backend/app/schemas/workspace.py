from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from backend.app.models.job import JobStatus
from backend.app.schemas.verification import VerificationStatus

SOURCE_PLATFORM = "Apache Airflow + PySpark"
TARGET_PLATFORM = "Databricks Workflows + PySpark"


class Health(BaseModel):
    status: Literal["ok"] = "ok"
    database: Literal["ready"] = "ready"


class ProjectStatus(BaseModel):
    name: str
    version: str
    environment: str
    phase: Literal[11] = 11
    source: str = SOURCE_PLATFORM
    target: str = TARGET_PLATFORM
    example_count: int
    migration_job_count: int
    migration_available: Literal[True] = True
    verification_available: Literal[True] = True


class ExamplePipeline(BaseModel):
    id: str
    name: str
    description: str
    file_name: str
    tags: list[str]
    scripts: list[str] = Field(default_factory=list)


class JobQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=2**63 - 1)
    status: JobStatus | None = None


class JobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    pipeline_name: str
    status: JobStatus
    created_at: datetime
    source: str = SOURCE_PLATFORM
    target: str = TARGET_PLATFORM
    verification_status: VerificationStatus | None = None
    verification_id: str | None = None
    requires_review: bool = False


class JobList(BaseModel):
    items: list[JobResponse]
    total: int
    limit: int
    offset: int


class DashboardOverview(BaseModel):
    total_pipelines: int
    total_migration_jobs: int
    successful_migrations: int
    failed_migrations: int
    verification_counts: dict[VerificationStatus, int]
    verification_success_rate: float | None
    recent_jobs: list[JobResponse]


class ErrorDetail(BaseModel):
    field: str
    code: str


class ApiError(BaseModel):
    code: str
    message: str
    details: list[ErrorDetail] = Field(default_factory=list)


class ErrorResponse(BaseModel):
    error: ApiError
