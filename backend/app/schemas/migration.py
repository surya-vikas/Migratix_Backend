from datetime import datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.app.models.job import JobStatus
from backend.app.models.topology import topological_layers


class MappingStatus(StrEnum):
    SUPPORTED = "supported"
    WARNING = "supported_with_warning"
    REVIEW = "requires_manual_review"
    UNSUPPORTED = "unsupported"


class OperationMapping(BaseModel):
    task_id: str
    operation_id: str
    operation: str
    status: MappingStatus
    message: str | None = None
    emitted: bool = False


class MigrationWarning(BaseModel):
    code: str
    message: str
    task_id: str | None = None
    operation_id: str | None = None


class MigrationSummary(BaseModel):
    jobs_api_version: Literal["2.2"] = "2.2"
    total_tasks: int
    migrated_tasks: int
    unsupported_tasks: int
    manual_review_tasks: int
    warnings: list[MigrationWarning]
    generated_files: list[str]
    dependencies_preserved: bool
    dependency_count: int
    estimated_completeness: float = Field(ge=0, le=100)
    task_keys: dict[str, str]
    task_statuses: dict[str, MappingStatus]
    operations: list[OperationMapping]


class StartMigration(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pipeline_id: UUID


class MigrationResult(BaseModel):
    id: UUID
    pipeline_id: UUID
    pipeline_name: str
    status: JobStatus
    created_at: datetime
    summary: MigrationSummary | None = None
    error: str | None = None


class JobConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TaskDependency(JobConfigModel):
    task_key: str


class PythonTask(JobConfigModel):
    python_file: str = Field(pattern=r"^/Workspace/.+\.py$")
    source: Literal["WORKSPACE"] = "WORKSPACE"
    parameters: list[str] = Field(default_factory=list)


class JobTask(JobConfigModel):
    task_key: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,100}$")
    depends_on: list[TaskDependency]
    run_if: Literal["ALL_SUCCESS"] = "ALL_SUCCESS"
    environment_key: Literal["etl_python"] = "etl_python"
    spark_python_task: PythonTask
    max_retries: int | None = Field(default=None, ge=0)
    timeout_seconds: int | None = Field(default=None, ge=0)


class ServerlessSpec(JobConfigModel):
    environment_version: Literal["4"] = "4"
    dependencies: list[str] = Field(default_factory=list)


class ServerlessEnvironment(JobConfigModel):
    environment_key: Literal["etl_python"] = "etl_python"
    spec: ServerlessSpec = Field(default_factory=ServerlessSpec)


class PausedSchedule(JobConfigModel):
    quartz_cron_expression: str
    timezone_id: Literal["UTC"] = "UTC"
    pause_status: Literal["PAUSED"] = "PAUSED"


class DatabricksJob(JobConfigModel):
    name: str = Field(min_length=1, max_length=250)
    max_concurrent_runs: Literal[1] = 1
    schedule: PausedSchedule | None = None
    environments: list[ServerlessEnvironment] = Field(default_factory=lambda: [ServerlessEnvironment()], min_length=1, max_length=1)
    tasks: list[JobTask] = Field(min_length=1)

    @model_validator(mode="after")
    def check_dependencies(self) -> "DatabricksJob":
        keys = [task.task_key for task in self.tasks]
        if len(set(keys)) != len(keys):
            raise ValueError("Databricks task keys must be unique")
        edges = [(edge.task_key, task.task_key) for task in self.tasks for edge in task.depends_on]
        if len(edges) != len(set(edges)):
            raise ValueError("Databricks task dependencies must be unique")
        _, cycle = topological_layers(keys, edges)
        if cycle:
            raise ValueError("Databricks task graph contains a cycle")
        return self
