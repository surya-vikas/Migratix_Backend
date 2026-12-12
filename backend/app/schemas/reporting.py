from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

from backend.app.schemas.migration import MigrationResult
from backend.app.schemas.orchestration import Activation, Confidence, Stage, Suggestion
from backend.app.schemas.pipeline import Diagnostic
from backend.app.schemas.verification import VerificationReport


class ReportPipeline(BaseModel):
    id: str
    dag_id: str | None = None
    filename: str
    scripts: list[str]
    created_at: datetime
    parsed_at: datetime | None = None
    schedule: str | int | None = None
    task_count: int | None = None


class ArtifactReference(BaseModel):
    filename: str
    download_url: str
    archive_member: str | None = None


class ExecutionEvidence(BaseModel):
    status: Literal["not_run", "completed", "inconclusive", "failed"] = "not_run"
    engine: str | None = None
    runtime_version: str | None = None
    recorded_cases: int = 0
    duration_seconds: float | None = None


class MigrationReport(BaseModel):
    report_version: Literal["1.0"] = "1.0"
    migration: MigrationResult
    source_platform: str
    target_platform: str
    pipeline: ReportPipeline | None = None
    source_diagnostics: list[Diagnostic] = Field(default_factory=list)
    artifacts: list[ArtifactReference] = Field(default_factory=list)
    execution: ExecutionEvidence = Field(default_factory=ExecutionEvidence)
    verification: VerificationReport | None = None
    confidence: Confidence | None = None
    recommendations: list[Suggestion] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)
    limitations: list[str]
    orchestration_id: UUID | None = None
    orchestration_attempt: int | None = None
    stages: list[Stage] = Field(default_factory=list)
    activation: Activation | None = None
