from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field
from backend.app.schemas.source import SourceExpression, SourceReference


class Diagnostic(BaseModel):
    code: str
    message: str
    severity: Literal["warning", "error"] = "warning"
    file: str
    line: int | None = None
    task_id: str | None = None


class ObservedInput(BaseModel):
    kind: Literal["dataset", "expression"]
    operation: int | None = Field(default=None, ge=0)
    expression: str | None = None


class ObservedSymbol(BaseModel):
    kind: Literal["value", "literal", "import"]
    value: str | int


class ObservedIOCall(BaseModel):
    method: str
    parameters: SourceExpression
    symbols: dict[str, ObservedSymbol] = Field(default_factory=dict)


class Operation(BaseModel):
    name: str
    expression: str
    parameters: SourceExpression
    file: str
    line: int
    source: SourceReference | None = None
    original_expression: str | None = None
    original_parameters: SourceExpression | None = None
    inputs: list[ObservedInput] | None = None
    output: Literal["dataset", "expression", "none"] | None = None
    location: "DataLocation | None" = None
    symbols: dict[str, ObservedSymbol] = Field(default_factory=dict)
    io_calls: list[ObservedIOCall] = Field(default_factory=list)


class DataLocation(BaseModel):
    format: str | None
    paths: list[str] = Field(default_factory=list)
    path_expression: str | None = None
    options: dict[str, str] = Field(default_factory=dict)


class Transformation(BaseModel):
    file: str
    callable: str | None = None
    operations: list[Operation] = Field(default_factory=list)


class PipelineTask(BaseModel):
    id: str
    operator: str
    group: str | None = None
    supported: bool = True
    parameters: SourceExpression
    source: SourceReference | None = None
    definition_parameters: SourceExpression | None = None
    inputs: list[DataLocation] = Field(default_factory=list)
    outputs: list[DataLocation] = Field(default_factory=list)
    transformations: list[Transformation] = Field(default_factory=list)


class Dependency(BaseModel):
    upstream: str
    downstream: str


class GraphNode(BaseModel):
    id: str
    operator: str
    group: str | None = None


class DependencyGraph(BaseModel):
    nodes: list[GraphNode]
    edges: list[Dependency]
    execution_order: list[str]
    stages: list[list[str]]
    cycle: list[str]
    mermaid: str


class DagMetadata(BaseModel):
    id: str | None = None
    schedule: str | int | None = None
    schedule_expression: str | None = None
    description: str | None = None
    start_date_expression: str | None = None
    catchup: bool | None = None
    tags: list[str] = Field(default_factory=list)
    source: SourceReference | None = None
    configuration: SourceExpression | None = None


class PipelineAnalysis(BaseModel):
    schema_version: int = 1
    lineage_version: Literal[1, 2] | None = None
    valid: bool
    complete: bool
    dag: DagMetadata
    tasks: list[PipelineTask]
    graph: DependencyGraph
    warnings: list[Diagnostic]


class PipelineRecord(BaseModel):
    id: str
    filename: str
    scripts: list[str]
    created_at: datetime
    parsed_at: datetime | None = None


class PipelineDetail(PipelineRecord):
    analysis: PipelineAnalysis | None = None
