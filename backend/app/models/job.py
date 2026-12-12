from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class JobStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class MigrationJob:
    id: str
    pipeline_name: str
    status: JobStatus
    created_at: datetime
    requires_review: bool = False
