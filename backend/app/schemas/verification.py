from datetime import datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

VerificationDataset = Literal["edge", "nominal", "public"]


class VerificationStatus(StrEnum):
    EQUIVALENT = "equivalent_for_tested_input"
    NOT_EQUIVALENT = "not_equivalent"
    INCONCLUSIVE = "inconclusive"
    EXECUTION_FAILED = "execution_failed"


class Fault(StrEnum):
    FILTER_OPERATOR = "filter_operator"
    MISSING_TRANSFORMATION = "missing_transformation"
    JOIN_CONDITION = "join_condition"
    AGGREGATION = "aggregation"
    TYPE_CONVERSION = "type_conversion"
    MISSING_COLUMN = "missing_column"
    NULL_HANDLING = "null_handling"


class Rules(BaseModel):
    model_config = ConfigDict(extra="forbid")

    strategy: Literal["auto", "exact", "partitioned"] = "auto"
    exact_max_rows: int = Field(default=2000, ge=1, le=10_000)
    partitions: int = Field(default=4, ge=2, le=64)
    sample_limit: int = Field(default=6, ge=1, le=20)
    check_nullability: bool = True
    column_order_matters: bool = True
    require_row_order: bool = False
    position_column: str | None = Field(default=None, min_length=1)

    @model_validator(mode="after")
    def check_position_column(self) -> "Rules":
        if self.position_column and not self.require_row_order:
            raise ValueError("position_column requires require_row_order")
        return self


class VerificationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: Literal["case", "suite"] = "case"
    dataset: VerificationDataset = "edge"
    fault: Fault | None = None
    migration_job_id: UUID | None = None
    strategy: Literal["auto", "exact", "partitioned"] = "auto"

    @model_validator(mode="after")
    def check_options(self) -> "VerificationRequest":
        if self.mode == "suite" and (self.fault is not None or self.migration_job_id is not None or self.dataset != "edge"):
            raise ValueError("the suite selects its own datasets and fault variants")
        if self.migration_job_id is not None and self.fault is not None:
            raise ValueError("a saved migration cannot be combined with an injected fault")
        return self


class OperationTrace(BaseModel):
    operation: str
    file: str
    line: int | None = None
    expression: str | None = None


class Difference(BaseModel):
    category: str
    message: str
    column: str | None = None
    source: JsonValue = None
    target: JsonValue = None


class RowDifference(BaseModel):
    row: list[JsonValue]
    source_count: int
    target_count: int


class OutputComparison(BaseModel):
    output: str
    status: VerificationStatus
    strategy: Literal["exact", "partitioned"] | None = None
    source_rows: int | None = None
    target_rows: int | None = None
    source_schema: JsonValue = None
    target_schema: JsonValue = None
    source_only_rows: int | None = None
    target_only_rows: int | None = None
    duplicate_multiplicity_differences: int | None = None
    differences: list[Difference] = Field(default_factory=list)
    row_samples: list[RowDifference] = Field(default_factory=list)
    source_operations: list[OperationTrace] = Field(default_factory=list)
    target_operations: list[OperationTrace] = Field(default_factory=list)


class VerificationCase(BaseModel):
    id: str
    dataset: VerificationDataset
    fault: Fault | None = None
    expected_on_fixture: VerificationStatus
    status: VerificationStatus
    duration_seconds: float
    input_fingerprints: dict[str, str] = Field(default_factory=dict)
    outputs: list[OutputComparison] = Field(default_factory=list)
    message: str | None = None


class ExperimentMetrics(BaseModel):
    cases: int
    decided: int
    fixture_expectations_met: int
    true_positives: int
    true_negatives: int
    false_positives: int
    false_negatives: int
    accuracy: float | None
    recall: float | None
    precision: float | None


class VerificationReport(BaseModel):
    report_version: Literal["1.0"] = "1.0"
    id: UUID
    created_at: datetime
    pipeline: str = "regional_sales"
    engine: str = "local_pyspark"
    spark_version: str | None = None
    request: VerificationRequest
    candidate_migration_job_id: UUID | None = None
    verified_migration_job_id: UUID | None = None
    rules: Rules
    status: VerificationStatus
    cases: list[VerificationCase] = Field(default_factory=list)
    experiment: ExperimentMetrics | None = None
    message: str | None = None


class VerificationSummary(BaseModel):
    id: UUID
    created_at: datetime
    pipeline: str
    status: VerificationStatus
    request: VerificationRequest
    candidate_migration_job_id: UUID | None = None
    verified_migration_job_id: UUID | None = None

    @property
    def migration_id(self) -> UUID | None:
        return self.candidate_migration_job_id or self.verified_migration_job_id or self.request.migration_job_id
