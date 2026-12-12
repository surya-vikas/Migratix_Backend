import ast
import re

from pydantic import ValidationError

from backend.app.schemas.ir import (
    READS, WRITES, DataField, DataType, Dataset, InputPort, IRDependency, IRIOCall, IRIssue, IRSymbol,
    IROperation, IRTask, OperationKind, OutputPort, PipelineMetadata, TaskExecution, WorkflowIR,
)
from backend.app.schemas.pipeline import DataLocation, Operation, PipelineAnalysis, PipelineTask
from backend.app.schemas.source import SourceReference


class IRConversionError(ValueError):
    """The source analysis cannot be represented as a valid workflow IR."""


KINDS = {
    "createDataFrame": OperationKind.CREATE_DATASET,
    "select": OperationKind.SELECT, "selectExpr": OperationKind.SELECT,
    "filter": OperationKind.FILTER, "where": OperationKind.FILTER,
    "withColumn": OperationKind.SET_COLUMN, "drop": OperationKind.DROP_COLUMNS,
    "cast": OperationKind.CAST, "join": OperationKind.JOIN, "groupBy": OperationKind.GROUP,
    "agg": OperationKind.AGGREGATE, "orderBy": OperationKind.SORT, "sort": OperationKind.SORT,
    "alias": OperationKind.ALIAS,
}
KINDS.update(dict.fromkeys(
    ("dropna", "fillna", "replace", "na.drop", "na.fill", "na.replace", "coalesce",
     "isnull", "isnan", "nanvl", "ifnull", "when", "isNull", "isNotNull", "eqNullSafe"),
    OperationKind.HANDLE_NULLS,
))
TYPE_NAMES = {
    "boolean": "boolean", "bool": "boolean", "tinyint": "int8", "byte": "int8",
    "smallint": "int16", "short": "int16", "int": "int32", "integer": "int32",
    "bigint": "int64", "long": "int64", "float": "float32", "real": "float32",
    "double": "float64", "string": "string", "binary": "binary", "date": "date",
    "timestamp_ntz": "local_timestamp", "timestamp": "timestamp", "timestamp_ltz": "timestamp",
}
DECIMAL = re.compile(r"(?:decimal|numeric)(?:\s*\(\s*(\d{1,2})\s*(?:,\s*(\d{1,2}))?\s*\))?")
FIELD = re.compile(r"([A-Za-z_][A-Za-z_0-9]*)\s+([A-Za-z_]+(?:\s*\(\s*\d{1,2}(?:\s*,\s*\d{1,2})?\s*\))?)\s*(,|$)")


def _literal_value(text: str | None) -> str | int | None:
    if text is None:
        return None
    try:
        value = ast.parse(text.strip(), mode="eval").body
    except (SyntaxError, ValueError, RecursionError):
        return None
    sign = 1
    if isinstance(value, ast.UnaryOp) and isinstance(value.op, (ast.UAdd, ast.USub)):
        sign = -1 if isinstance(value.op, ast.USub) else 1
        operand = value.operand
        return sign * operand.value if isinstance(operand, ast.Constant) and type(operand.value) is int else None
    return value.value if isinstance(value, ast.Constant) and type(value.value) in (str, int) else None


def _string_literal(text: str | None) -> str | None:
    value = _literal_value(text)
    return value if isinstance(value, str) else None


def _data_type(name: str | None, original: str | None = None) -> DataType:
    if name:
        simple = name.lower().strip()
        if simple in TYPE_NAMES:
            return DataType(kind=TYPE_NAMES[simple], source_name=name)
        match = DECIMAL.fullmatch(simple)
        if match:
            precision, scale = int(match[1] or 10), int(match[2] or 0)
            if 1 <= precision <= 38 and 0 <= scale <= precision:
                return DataType(kind="decimal", precision=precision, scale=scale, source_name=name)
    return DataType(kind="unknown", source_name=name if name is not None else original)


def _declared_fields(options: dict[str, str]) -> list[DataField] | None:
    ddl = _string_literal(options.get("schema"))
    if not ddl:
        return None
    remaining = ddl.strip()
    fields = []
    while remaining:
        match = FIELD.match(remaining)
        if not match:
            return None
        data_type = _data_type(match[2])
        if data_type.kind == "unknown":
            return None
        fields.append(DataField(name=match[1], data_type=data_type))
        remaining = remaining[match.end():].lstrip()
        if match[3] == "," and not remaining:
            return None
    return fields or None


def _kind(operation: Operation) -> OperationKind | None:
    if operation.location:
        formats = READS if operation.name.startswith("read.") else WRITES
        return next((kind for kind, fmt in formats.items() if fmt == operation.location.format), None)
    if operation.name.startswith("aggregate."):
        return OperationKind.AGGREGATE
    if operation.name.startswith("action."):
        return OperationKind.ACTION
    return KINDS.get(operation.name)


def _dataset(
    identifier: str, role, fmt, source: SourceReference,
    location: DataLocation | None = None, *, grouped=False, fields=None,
) -> Dataset:
    return Dataset(
        id=identifier, role=role, format=fmt, source=source,
        shape="grouped" if grouped else "table",
        paths=location.paths if location else [],
        path_expression=location.path_expression if location else None,
        options=location.options if location else {},
        fields=fields,
    )


class _Conversion:
    def __init__(self, analysis: PipelineAnalysis) -> None:
        self.datasets: list[Dataset] = []
        self.issues = [
            IRIssue(
                code=item.code, message=item.message, severity=item.severity,
                task_id=item.task_id, source=SourceReference(file=item.file, line=item.line),
            )
            for item in analysis.warnings
        ]

    def issue(self, code: str, message: str, task_id: str, source: SourceReference, text: str | None = None):
        self.issues.append(IRIssue(code=code, message=message, task_id=task_id, source=source, expression=text))

    def execution(self, task: PipelineTask, source: SourceReference) -> TaskExecution:
        kind = {
            "EmptyOperator": "control", "BashOperator": "command",
            "PythonOperator": "transform", "SparkSubmitOperator": "transform", "@task": "transform",
        }.get(task.operator, "opaque") if task.supported else "opaque"
        config = task.definition_parameters if task.operator == "@task" else task.parameters
        values = config.keywords if config else {}
        retries = _literal_value(values.get("retries"))
        priority = _literal_value(values.get("priority_weight"))
        retry_limit = retries if type(retries) is int and retries >= 0 else None
        if "retries" in values and retry_limit is None:
            self.issue("unresolved_retry_limit", "Retry limit is outside the supported nonnegative integer subset.", task.id, source, values["retries"])
        return TaskExecution(
            kind=kind, source_operator=task.operator, source_arguments=task.parameters,
            source_options=task.definition_parameters, retry_limit=retry_limit,
            priority=priority if type(priority) is int else None,
            queue=_string_literal(values.get("queue")), timeout_expression=values.get("execution_timeout"),
        )

    def operations(self, task: PipelineTask) -> list[IROperation]:
        operations = []
        for script_index, transformation in enumerate(task.transformations, 1):
            outputs: dict[int, OutputPort] = {}

            def symbols(observed) -> dict[str, IRSymbol]:
                result = {}
                for name, binding in observed.items():
                    if binding.kind == "value":
                        port = outputs.get(binding.value)
                        if port:
                            result[name] = IRSymbol(kind="value", value=port.ref)
                    else:
                        result[name] = IRSymbol(kind=binding.kind, value=str(binding.value))
                return result

            for index, observed in enumerate(transformation.operations):
                if observed.output is None:
                    continue
                source = observed.source or SourceReference(file=observed.file, line=observed.line)
                text = observed.original_expression or observed.expression
                kind = _kind(observed)
                if kind is None or observed.output == "none":
                    self.issue("unsupported_operation", f"No IR operation is defined for {observed.name}.", task.id, source, text)
                    continue
                op_id = f"{task.id}:op:{script_index}:{index + 1}"
                arguments = observed.original_parameters or observed.parameters
                inputs = []
                for item in observed.inputs or []:
                    previous = outputs.get(item.operation)
                    if previous and previous.kind == item.kind:
                        inputs.append(InputPort(kind=previous.kind, ref=previous.ref, text=item.expression))
                    elif item.kind == "dataset":
                        inputs.append(InputPort(kind="unresolved_dataset", text=item.expression))
                        self.issue("unresolved_dataset_input", f"Could not resolve a dataset input for {observed.name}.", task.id, source, item.expression)
                    elif item.expression:
                        inputs.append(InputPort(kind="inline_expression", text=item.expression))

                fields = None
                if kind in READS and observed.location:
                    location = observed.location
                    fields = _declared_fields(location.options)
                    if "schema" in location.options and fields is None:
                        self.issue("unresolved_dataset_schema", "Declared schema is outside the statically typed field subset.", task.id, source, location.options["schema"])
                    source_id = f"{op_id}:input"
                    self.datasets.append(_dataset(source_id, "input", READS[kind], source, location, fields=fields))
                    inputs.insert(0, InputPort(kind="dataset", ref=source_id))

                if observed.output == "dataset":
                    output_id = f"{op_id}:dataset"
                    if kind in WRITES:
                        dataset = _dataset(output_id, "output", WRITES[kind], source, observed.location)
                    else:
                        dataset = _dataset(output_id, "intermediate", "memory", source, grouped=kind == OperationKind.GROUP, fields=fields)
                    self.datasets.append(dataset)
                    output = OutputPort(kind="dataset", ref=output_id)
                else:
                    data_type = None
                    if kind == OperationKind.CAST:
                        target = arguments.keywords.get("dataType") or next(iter(arguments.positional), None)
                        data_type = _data_type(_string_literal(target), target)
                        if data_type.kind == "unknown":
                            self.issue("unresolved_cast_type", "Cast target is outside the statically known type subset.", task.id, source, target)
                    elif observed.name in {"isNull", "isNotNull", "isnull", "isnan", "eqNullSafe"}:
                        data_type = DataType(kind="boolean")
                    output = OutputPort(kind="expression", ref=f"{op_id}:expression", data_type=data_type)
                operations.append(IROperation(
                    id=op_id, kind=kind, variant=observed.name, inputs=inputs, output=output,
                    source=source, source_callable=transformation.callable,
                    expression=text, arguments=arguments,
                    symbols=symbols(observed.symbols),
                    io_calls=[
                        IRIOCall(method=call.method, arguments=call.parameters, symbols=symbols(call.symbols))
                        for call in observed.io_calls
                    ],
                ))
                outputs[index] = output
        return operations


def to_workflow_ir(analysis: PipelineAnalysis) -> WorkflowIR:
    if not analysis.valid or not analysis.dag.id:
        message = next((item.message for item in analysis.warnings if item.severity == "error"), "The source analysis has no valid DAG identifier.")
        raise IRConversionError(message)
    if analysis.lineage_version not in (1, 2) or analysis.dag.source is None:
        raise IRConversionError("The source analysis must be refreshed to include operation lineage.")
    converter = _Conversion(analysis)
    tasks = []
    for task in analysis.tasks:
        source = task.source or analysis.dag.source
        tasks.append(IRTask(
            id=task.id, group=task.group, source=source,
            execution=converter.execution(task, source),
            operations=converter.operations(task),
        ))
    try:
        return WorkflowIR(
            ir_version="1.0",
            pipeline=PipelineMetadata(**analysis.dag.model_dump()),
            tasks=tasks, datasets=converter.datasets, issues=converter.issues,
            dependencies=[IRDependency(**edge.model_dump()) for edge in analysis.graph.edges],
        )
    except ValidationError as exc:
        message = exc.errors(include_input=False, include_url=False)[0]["msg"]
        raise IRConversionError(f"Invalid workflow IR: {message}") from exc
