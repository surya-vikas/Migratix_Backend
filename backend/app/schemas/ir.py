from collections import defaultdict
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from backend.app.models.topology import topological_layers
from backend.app.schemas.source import SourceExpression, SourceReference


class IRModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class OperationKind(StrEnum):
    READ_CSV = "read_csv"
    READ_JSON = "read_json"
    CREATE_DATASET = "create_dataset"
    SELECT = "select"
    FILTER = "filter"
    SET_COLUMN = "set_column"
    DROP_COLUMNS = "drop_columns"
    CAST = "cast"
    JOIN = "join"
    GROUP = "group"
    AGGREGATE = "aggregate"
    SORT = "sort"
    HANDLE_NULLS = "handle_nulls"
    ALIAS = "alias"
    ACTION = "action"
    WRITE_PARQUET = "write_parquet"
    WRITE_DELTA = "write_delta"


class DataType(IRModel):
    kind: Literal[
        "unknown", "boolean", "int8", "int16", "int32", "int64", "float32", "float64",
        "decimal", "string", "binary", "date", "timestamp", "local_timestamp",
    ]
    precision: int | None = Field(default=None, ge=1, le=38)
    scale: int | None = Field(default=None, ge=0, le=38)
    source_name: str | None = None

    @model_validator(mode="after")
    def check_decimal(self) -> "DataType":
        if self.kind == "decimal":
            if self.precision is None or self.scale is None or self.scale > self.precision:
                raise ValueError("decimal requires precision and scale with 0 ≤ scale ≤ precision")
        elif self.precision is not None or self.scale is not None:
            raise ValueError("precision and scale apply only to decimals")
        return self


class DataField(IRModel):
    name: str = Field(min_length=1)
    data_type: DataType
    nullable: bool | None = None


class Dataset(IRModel):
    id: str = Field(min_length=1)
    role: Literal["input", "intermediate", "output"]
    format: Literal["csv", "json", "parquet", "delta", "memory"]
    shape: Literal["table", "grouped"] = "table"
    paths: list[str] = Field(default_factory=list)
    path_expression: str | None = None
    options: dict[str, str] = Field(default_factory=dict)
    fields: list[DataField] | None = None
    source: SourceReference


class InputPort(IRModel):
    kind: Literal["dataset", "expression", "inline_expression", "unresolved_dataset"]
    ref: str | None = Field(default=None, min_length=1)
    text: str | None = None

    @model_validator(mode="after")
    def check_reference(self) -> "InputPort":
        if self.kind in {"dataset", "expression"} and self.ref is None:
            raise ValueError(f"{self.kind} input requires a reference")
        if self.kind in {"inline_expression", "unresolved_dataset"} and self.ref is not None:
            raise ValueError(f"{self.kind} cannot refer to a produced value")
        if self.kind == "inline_expression" and not self.text:
            raise ValueError("inline expression input requires source text")
        return self


class OutputPort(IRModel):
    kind: Literal["dataset", "expression"]
    ref: str = Field(min_length=1)
    data_type: DataType | None = None

    @model_validator(mode="after")
    def check_type(self) -> "OutputPort":
        if self.kind == "dataset" and self.data_type is not None:
            raise ValueError("dataset output types belong to its schema fields")
        return self


class IRSymbol(IRModel):
    kind: Literal["value", "literal", "import"]
    value: str


class IRIOCall(IRModel):
    method: str
    arguments: SourceExpression
    symbols: dict[str, IRSymbol] = Field(default_factory=dict)


class IROperation(IRModel):
    id: str = Field(min_length=1)
    kind: OperationKind
    variant: str = Field(min_length=1)
    inputs: list[InputPort]
    output: OutputPort
    source: SourceReference
    source_callable: str | None = None
    expression: str = Field(min_length=1)
    arguments: SourceExpression
    symbols: dict[str, IRSymbol] = Field(default_factory=dict)
    io_calls: list[IRIOCall] = Field(default_factory=list)


class TaskExecution(IRModel):
    kind: Literal["transform", "command", "control", "opaque"]
    source_operator: str
    source_arguments: SourceExpression
    source_options: SourceExpression | None = None
    retry_limit: int | None = Field(default=None, ge=0)
    priority: int | None = None
    queue: str | None = None
    timeout_expression: str | None = None


class IRTask(IRModel):
    id: str = Field(min_length=1)
    group: str | None = None
    execution: TaskExecution
    source: SourceReference
    operations: list[IROperation]


class IRDependency(IRModel):
    upstream: str = Field(min_length=1)
    downstream: str = Field(min_length=1)


class PipelineMetadata(IRModel):
    id: str = Field(min_length=1)
    description: str | None = None
    tags: list[str] = Field(default_factory=list)
    schedule: str | int | None = None
    schedule_expression: str | None = None
    start_date_expression: str | None = None
    catchup: bool | None = None
    source: SourceReference
    configuration: SourceExpression | None = None


class IRIssue(IRModel):
    code: str = Field(min_length=1)
    message: str = Field(min_length=1)
    severity: Literal["warning", "error"] = "warning"
    source: SourceReference
    task_id: str | None = None
    expression: str | None = None


READS = {OperationKind.READ_CSV: "csv", OperationKind.READ_JSON: "json"}
WRITES = {OperationKind.WRITE_PARQUET: "parquet", OperationKind.WRITE_DELTA: "delta"}


class WorkflowIR(IRModel):
    ir_version: Literal["1.0"]
    pipeline: PipelineMetadata
    tasks: list[IRTask]
    dependencies: list[IRDependency]
    datasets: list[Dataset]
    issues: list[IRIssue]

    @model_validator(mode="after")
    def validate_graph(self) -> "WorkflowIR":
        task_ids = {task.id for task in self.tasks}
        if len(task_ids) != len(self.tasks):
            raise ValueError("task IDs must be unique")
        pairs = [(edge.upstream, edge.downstream) for edge in self.dependencies]
        if len(set(pairs)) != len(pairs):
            raise ValueError("task dependencies must be unique")
        stages, cycle = topological_layers((task.id for task in self.tasks), pairs)
        if cycle:
            raise ValueError("task dependency cycle: " + " → ".join(cycle))
        parents = defaultdict(set)
        for source, target in pairs:
            parents[target].add(source)
        ancestors: dict[str, set[str]] = {}
        for layer in stages:
            for task_id in layer:
                ancestors[task_id] = parents[task_id].union(*(ancestors[parent] for parent in parents[task_id]))
        self.validate_ports(ancestors)
        return self

    def validate_ports(self, ancestors: dict[str, set[str]]) -> None:
        datasets = {dataset.id: dataset for dataset in self.datasets}
        if len(datasets) != len(self.datasets):
            raise ValueError("dataset IDs must be unique")
        producers = {}
        operation_ids = set()
        for task in self.tasks:
            for index, operation in enumerate(task.operations):
                if operation.id in operation_ids:
                    raise ValueError(f"duplicate operation ID {operation.id}")
                operation_ids.add(operation.id)
                output = operation.output
                if output.ref in producers:
                    raise ValueError(f"multiple producers for {output.ref}")
                if (output.ref in datasets) != (output.kind == "dataset"):
                    raise ValueError(f"{operation.id} output {output.ref} has an invalid value kind")
                producers[output.ref] = (task.id, index, output.kind)
        for dataset in self.datasets:
            if (dataset.id in producers) != (dataset.role != "input"):
                raise ValueError(f"{dataset.role} dataset {dataset.id} has an invalid producer")
        for task in self.tasks:
            for index, operation in enumerate(task.operations):
                for port in operation.inputs:
                    if port.ref is None:
                        continue
                    producer = producers.get(port.ref)
                    if producer is None:
                        if port.kind == "dataset" and port.ref in datasets:
                            continue
                        raise ValueError(f"{operation.id} references missing value {port.ref}")
                    owner, position, kind = producer
                    if kind != port.kind:
                        raise ValueError(f"{operation.id} expects a {port.kind} for {port.ref}, got {kind}")
                    if (owner == task.id and position >= index) or (
                        owner != task.id and owner not in ancestors[task.id]
                    ):
                        raise ValueError(f"{operation.id} uses {port.ref} before its producer")
                self.validate_operation(operation, datasets)

    @staticmethod
    def validate_operation(operation: IROperation, datasets: dict[str, Dataset]) -> None:
        kind = operation.kind
        frame_inputs = [port for port in operation.inputs if port.kind in {"dataset", "unresolved_dataset"}]
        output = datasets.get(operation.output.ref)
        expected_inputs = 2 if kind == OperationKind.JOIN else 1
        if kind == OperationKind.CREATE_DATASET or (operation.output.kind == "expression" and kind != OperationKind.ACTION):
            expected_inputs = 0
        if len(frame_inputs) != expected_inputs:
            raise ValueError(f"{operation.id} ({kind}) requires {expected_inputs} dataset inputs")
        if kind == OperationKind.CAST:
            if operation.output.kind != "expression" or operation.output.data_type is None or not operation.inputs:
                raise ValueError(f"{operation.id} cast requires an expression input and typed expression output")
        elif kind == OperationKind.HANDLE_NULLS and operation.output.kind == "expression" and not operation.inputs:
            raise ValueError(f"{operation.id} null expression requires at least one input")
        elif kind == OperationKind.ACTION:
            if operation.output.kind != "expression":
                raise ValueError(f"{operation.id} action requires an expression output")
        elif kind != OperationKind.HANDLE_NULLS and output is None:
            raise ValueError(f"{operation.id} ({kind}) requires a dataset output")
        if kind in READS:
            source = datasets.get(frame_inputs[0].ref)
            if source is None or source.role != "input" or source.format != READS[kind]:
                raise ValueError(f"{operation.id} requires a {READS[kind]} input dataset")
        if output:
            expected_role = "output" if kind in WRITES else "intermediate"
            expected_format = WRITES[kind] if kind in WRITES else "memory"
            expected_shape = "grouped" if kind == OperationKind.GROUP else "table"
            if (output.role, output.format, output.shape) != (expected_role, expected_format, expected_shape):
                raise ValueError(f"{operation.id} requires a {expected_role} {expected_format} {expected_shape} output")
        for port in frame_inputs:
            dataset = datasets.get(port.ref)
            if dataset and dataset.shape == "grouped" and kind != OperationKind.AGGREGATE:
                raise ValueError(f"{operation.id} cannot consume grouped dataset {dataset.id}")
