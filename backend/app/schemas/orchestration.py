from datetime import datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.app.schemas.verification import Fault, VerificationDataset, VerificationStatus


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    AWAITING_APPROVAL = "awaiting_approval"
    NEEDS_REVIEW = "needs_review"
    INCONCLUSIVE = "inconclusive"
    FAILED = "failed"


class StartOrchestration(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: UUID | None = None
    retry_limit: int | None = Field(default=None, ge=0, le=3)
    exercise_fault: Fault | None = None
    dataset: VerificationDataset = "edge"

    @model_validator(mode="after")
    def verify_scope(self) -> "StartOrchestration":
        if self.pipeline_id is not None and self.exercise_fault is not None:
            raise ValueError("fault injection requires the registered regional sales example")
        return self


class ApproveReplacement(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_active_migration_id: UUID


class Stage(BaseModel):
    name: Literal["analyze", "generate_ir", "validate_ir", "generate_target", "execute", "verify", "recommend", "report"]
    status: Literal["running", "complete", "blocked", "failed"]
    attempt: int | None = None
    started_at: datetime
    finished_at: datetime | None = None
    message: str | None = None


class Suggestion(BaseModel):
    code: str
    title: str
    action: str
    output: str | None = None
    eligible_for_retry: bool = False
    applied_in_attempt: int | None = None


class ConfidenceFactor(BaseModel):
    factor: str
    weight: int
    observed_fraction: float = Field(ge=0, le=1)
    evidence: str


class Confidence(BaseModel):
    formula_version: Literal["1.0"] = "1.0"
    score: float = Field(ge=0, le=100)
    raw_score: float = Field(ge=0, le=100)
    cap_reason: str | None = None
    factors: list[ConfidenceFactor]


class Attempt(BaseModel):
    number: int = Field(ge=1)
    candidate: Literal["generated", "fault_rehearsal", "corrected"]
    migration_id: UUID | None = None
    verification_id: UUID | None = None
    status: Literal["generating", "verifying", "equivalent", "not_equivalent", "inconclusive", "execution_failed", "blocked"]
    verification_status: VerificationStatus | None = None
    confidence: Confidence | None = None
    suggestions: list[Suggestion] = Field(default_factory=list)
    message: str | None = None


class Activation(BaseModel):
    decision: Literal["initial", "pending", "approved"]
    candidate_id: UUID
    previous_id: UUID | None = None
    decided_at: datetime | None = None


class ActiveMigration(BaseModel):
    pipeline_key: str
    migration_id: UUID
    verification_id: UUID
    run_id: UUID | None = None
    updated_at: datetime


class OrchestrationRun(BaseModel):
    schema_version: Literal["1.0"] = "1.0"
    id: UUID
    created_at: datetime
    updated_at: datetime
    request: StartOrchestration
    retry_limit: int
    status: RunStatus = RunStatus.QUEUED
    pipeline_id: UUID | None = None
    pipeline_key: str | None = None
    stages: list[Stage] = Field(default_factory=list)
    attempts: list[Attempt] = Field(default_factory=list)
    activation: Activation | None = None
    message: str | None = None


class OrchestrationSummary(BaseModel):
    id: UUID
    created_at: datetime
    updated_at: datetime
    pipeline_key: str | None
    status: RunStatus
