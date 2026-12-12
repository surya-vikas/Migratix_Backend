import ast
import json
from dataclasses import dataclass, field

from backend.app.schemas.ir import READS, WRITES, Dataset, IROperation, IRIOCall, OperationKind
from backend.app.schemas.migration import MappingStatus
from backend.app.schemas.source import SourceExpression
from backend.app.services.target_expressions import (
    SAFE_SQL, SENSITIVE_FIELD, ExpressionRenderer, MappingError, literal, validate_paths,
)


FRAME_METHODS = {
    OperationKind.SELECT: {"select", "selectExpr"},
    OperationKind.FILTER: {"filter", "where"},
    OperationKind.SET_COLUMN: {"withColumn"},
    OperationKind.DROP_COLUMNS: {"drop"},
    OperationKind.JOIN: {"join"},
    OperationKind.GROUP: {"groupBy"},
    OperationKind.AGGREGATE: {"agg", "aggregate.agg", "aggregate.count", "aggregate.sum",
                              "aggregate.min", "aggregate.max", "aggregate.avg", "aggregate.mean"},
    OperationKind.SORT: {"orderBy", "sort"},
    OperationKind.ALIAS: {"alias"},
    OperationKind.HANDLE_NULLS: {"dropna", "fillna", "replace", "na.drop", "na.fill", "na.replace"},
    OperationKind.ACTION: {"action.collect", "action.count", "action.show", "action.take", "action.first", "action.head"},
}
SCALAR_NULLS = {"coalesce", "isnull", "isnan", "nanvl", "ifnull", "when", "isNull", "isNotNull", "eqNullSafe"}
READ_OPTIONS = {
    "header", "inferschema", "enforceschema", "delimiter", "sep", "quote", "escape", "comment",
    "encoding", "charset", "nullvalue", "nanvalue", "positiveinf", "negativeinf", "emptyvalue",
    "dateformat", "timestampformat", "timestampntzformat", "multiline", "mode",
    "ignoreleadingwhitespace", "ignoretrailingwhitespace", "columnnameofcorruptrecord", "linesep",
    "locale", "allowcomments", "allowunquotedfieldnames", "allowsinglequotes", "compression",
}
WRITE_OPTIONS = {"compression", "mergeschema", "overwriteschema", "maxrecordsperfile"}
WRITE_MODES = {"append", "overwrite", "ignore", "error", "errorifexists", "default"}


@dataclass(frozen=True)
class PathParameter:
    flag: str
    value: str | list[str]


@dataclass
class TaskScript:
    datasets: dict[str, Dataset]
    lines: list[str] = field(default_factory=list)
    values: dict[str, str] = field(default_factory=dict)
    parameters: list[PathParameter] = field(default_factory=list)

    def renderer(self, symbols) -> ExpressionRenderer:
        return ExpressionRenderer(symbols, self.values, set(self.datasets))

    def dataset_inputs(self, operation: IROperation) -> list[str]:
        bindings = [item for item in operation.inputs if item.kind in {"dataset", "unresolved_dataset"}]
        if any(item.ref not in self.values for item in bindings):
            raise MappingError("A required dataset producer is unresolved or belongs to another task.")
        return [self.values[item.ref] for item in bindings]

    def emit(self, operation: IROperation) -> list[str]:
        renderer = self.renderer(operation.symbols)
        kind, variant = operation.kind, operation.variant
        notes = []
        expression = renderer.parse(operation.expression)
        if isinstance(expression, ast.Call) and isinstance(expression.func, ast.Attribute):
            if variant.rsplit(".", 1)[-1] != expression.func.attr:
                raise MappingError("The source call does not match the recorded operation variant.", MappingStatus.UNSUPPORTED)
        if kind in READS or kind in WRITES:
            source, notes = self.io(operation, renderer)
        elif kind == OperationKind.CREATE_DATASET and variant == "createDataFrame":
            if not operation.arguments.positional and "data" not in operation.arguments.keywords:
                raise MappingError("In-memory dataset creation requires explicit rows.")
            args = operation.arguments
            arguments = renderer.arguments(args)
            rows = literal(renderer.render(args.positional[0] if args.positional else args.keywords["data"]))
            if not isinstance(rows, (list, tuple)):
                raise MappingError("In-memory dataset generation supports literal row sequences.")
            schema = args.positional[1] if len(args.positional) > 1 else args.keywords.get("schema")
            if rows and schema is not None and SENSITIVE_FIELD.search(renderer.render(schema)):
                raise MappingError("Literal rows assigned to credential-like fields were excluded.")
            source = f"spark.createDataFrame({', '.join(arguments)})"
        elif kind == OperationKind.CAST and variant == "cast":
            if not operation.output.data_type or operation.output.data_type.kind == "unknown":
                raise MappingError("The cast target type is unresolved.")
            source = self.scalar(operation, renderer, {"cast"})
        elif kind == OperationKind.HANDLE_NULLS and operation.output.kind == "expression":
            source = self.scalar(operation, renderer, SCALAR_NULLS)
        elif variant in FRAME_METHODS.get(kind, ()):
            values = self.dataset_inputs(operation)
            target = values[0]
            method = variant.removeprefix("aggregate.").removeprefix("action.")
            arguments = operation.arguments.model_copy(deep=True)
            if kind == OperationKind.JOIN:
                if arguments.positional:
                    arguments.positional.pop(0)
                    if "other" in arguments.keywords:
                        raise MappingError("Join supplies the right dataset twice.")
                    rendered = [values[1], *renderer.arguments(arguments)]
                elif "other" in arguments.keywords:
                    del arguments.keywords["other"]
                    rendered = [f"other={values[1]}", *renderer.arguments(arguments)]
                else:
                    raise MappingError("Join has no explicit right-dataset argument.")
            else:
                rendered = renderer.arguments(arguments)
            if variant in {"filter", "where", "selectExpr"}:
                for arg in [*arguments.positional, *arguments.keywords.values()]:
                    if isinstance(parsed := renderer.parse(renderer.render(arg)), ast.Constant) and isinstance(parsed.value, str):
                        if SAFE_SQL.search(parsed.value):
                            raise MappingError("SQL text uses syntax outside the supported expression subset.")
            if kind == OperationKind.ACTION:
                notes.append("The Spark action is preserved. Its return value stays local to the Python task.")
            source = f"{target}.{method}({', '.join(rendered)})"
        else:
            raise MappingError("The operation and source variant do not have a supported target mapping.", MappingStatus.UNSUPPORTED)

        if kind in WRITES:
            self.lines.append(source)
        else:
            variable = f"value_{len(self.lines) + 1}"
            self.lines.append(f"{variable} = {source}")
            self.values[operation.output.ref] = variable
        return notes

    @staticmethod
    def scalar(operation: IROperation, renderer: ExpressionRenderer, methods: set[str]) -> str:
        expression = renderer.parse(operation.expression)
        if not isinstance(expression, ast.Call):
            raise MappingError("The scalar operation is not a Python call.")
        name = getattr(expression.func, "attr", None)
        if name is None and isinstance(expression.func, ast.Name):
            symbol = operation.symbols.get(expression.func.id)
            name = symbol.value.rsplit(".", 1)[-1] if symbol and symbol.kind == "import" else None
        if name != operation.variant or name not in methods:
            raise MappingError("The scalar expression disagrees with its IR operation.", MappingStatus.UNSUPPORTED)
        return ast.unparse(renderer.call(expression))

    def io(self, operation: IROperation, renderer: ExpressionRenderer) -> tuple[str, list[str]]:
        read = operation.kind in READS
        fmt = (READS if read else WRITES)[operation.kind]
        direction = "input" if read else "output"
        if read:
            dataset = self.datasets[operation.inputs[0].ref]
            source = "spark.read"
        else:
            dataset = self.datasets[operation.output.ref]
            source = f"{self.dataset_inputs(operation)[0]}.write"
        if not dataset.paths:
            raise MappingError("The input or output path could not be resolved statically.")
        variant_prefix = "read." if read else "write."
        method = operation.variant.removeprefix(variant_prefix)
        valid_methods = {fmt, "load"} if read else ({"parquet", "save"} if fmt == "parquet" else {"save"})
        if not operation.variant.startswith(variant_prefix) or method not in valid_methods:
            raise MappingError("I/O format disagrees with the IR operation.", MappingStatus.UNSUPPORTED)

        config_format = None
        bound_paths = []
        for config in operation.io_calls:
            suffix, bound, setting = self.builder(config, read, direction)
            source += suffix
            if bound is not None:
                bound_paths = bound
            if setting is not None:
                config_format = setting
        arguments = operation.arguments
        if arguments.unpacked:
            raise MappingError("Expanded I/O options need manual review.")
        positional = list(arguments.positional)
        keywords = dict(arguments.keywords)
        if positional and "path" in keywords:
            raise MappingError("I/O supplies the path twice.")
        emitted = []
        if positional:
            argument, bound_paths = self.path(renderer, positional.pop(0), direction)
            emitted.append(argument)
        elif "path" in keywords:
            argument, bound_paths = self.path(renderer, keywords.pop("path"), direction)
            emitted.append(f"path={argument}")
        if positional:
            raise MappingError("Use named I/O options beyond the path for this mapping.")
        for key, text in keywords.items():
            if key == "format" and method in {"load", "save"}:
                config_format = literal(renderer.render(text))
            elif key == "mode" and not read:
                self.validate_mode(renderer, text)
            elif key == "partitionBy" and not read:
                literal(renderer.render(text))
            elif key != "schema" or not read:
                self.verify_option(key, read)
            emitted.append(f"{key}={renderer.render(text)}")
        if method in {"load", "save"} and config_format != fmt:
            raise MappingError("The terminal I/O format does not match the recorded format.", MappingStatus.UNSUPPORTED)
        if dataset.paths != bound_paths:
            raise MappingError("I/O path binding disagrees with the recorded dataset location.")
        notes = [] if all(path.startswith(("/Volumes/", "s3://", "abfss://", "gs://")) for path in bound_paths) else [
            "Review the source path for target accessibility. The generated task parameter preserves it verbatim."
        ]
        return f"{source}.{method}({', '.join(emitted)})", notes

    def path(self, renderer: ExpressionRenderer, text: str, direction: str) -> tuple[str, list[str]]:
        value = literal(renderer.render(text))
        locations = validate_paths(value)
        number = 1 + sum(param.flag.startswith(f"--{direction}-") for param in self.parameters)
        name = f"{direction}_{number}"
        self.parameters.append(PathParameter(f"--{direction}-{number}", value))
        return f"json.loads(args.{name})", locations

    @staticmethod
    def verify_option(key: str, read: bool) -> None:
        if key.lower() not in (READ_OPTIONS if read else WRITE_OPTIONS):
            raise MappingError("The data option is outside the credential-free supported subset.")

    @staticmethod
    def validate_mode(renderer: ExpressionRenderer, text: str) -> None:
        mode = literal(renderer.render(text))
        if not isinstance(mode, str) or mode.lower() not in WRITE_MODES:
            raise MappingError("The write mode is outside the supported subset.")

    def builder(self, config: IRIOCall, read: bool, direction: str) -> tuple[str, list[str] | None, str | None]:
        method, args = config.method, config.arguments
        renderer = self.renderer(config.symbols)
        positional, keywords, paths, fmt = args.positional, args.keywords, None, None
        if args.unpacked:
            raise MappingError("Expanded builder options need manual review.")
        if method == "option":
            key_expr = positional[0] if positional else keywords.get("key")
            val_expr = positional[1] if len(positional) == 2 else keywords.get("value")
            if key_expr is None or val_expr is None or len(positional) + len(keywords) != 2:
                raise MappingError("An I/O option requires a literal key and explicit value.")
            key = literal(renderer.render(key_expr))
            if not isinstance(key, str):
                raise MappingError("An I/O option requires a literal string key.")
            if key.lower() == "path":
                value, paths = self.path(renderer, val_expr, direction)
            else:
                self.verify_option(key, read)
                value = renderer.render(val_expr)
            values = [repr(key), value]
        elif method == "options" and not positional:
            values = []
            for key, text in keywords.items():
                if key.lower() == "path":
                    value, paths = self.path(renderer, text, direction)
                else:
                    self.verify_option(key, read)
                    value = renderer.render(text)
                values.append(f"{key}={value}")
        elif method in {"format", "schema", "mode", "partitionBy"}:
            if (method == "schema" and not read) or (method in {"mode", "partitionBy"} and read):
                raise MappingError("An I/O builder call is incompatible with its direction.")
            values = renderer.arguments(args)
            if method in {"format", "mode"}:
                if len(positional) + len(keywords) != 1:
                    raise MappingError("A literal format or write mode is required.")
                value = next(iter(positional or list(keywords.values())))
                if method == "format":
                    fmt = literal(renderer.render(value))
                    if not isinstance(fmt, str) or fmt not in {"csv", "json", "parquet", "delta"}:
                        raise MappingError("An unsupported data format was encountered.")
                else:
                    self.validate_mode(renderer, value)
        else:
            raise MappingError("The I/O builder call has no supported target mapping.")
        return f".{method}({', '.join(values)})", paths, fmt

    def script(self) -> str:
        args = [
            "    parser = argparse.ArgumentParser()",
            *(f"    parser.add_argument({param.flag!r}, required=True)" for param in self.parameters),
            "    args = parser.parse_args()",
        ] if self.parameters else []
        imports = "import argparse\nimport json\n" if self.parameters else ""
        result = "\n".join([
            imports + "from pyspark.sql import SparkSession, functions as F",
            "", "", "def main():", *args, "    spark = SparkSession.builder.getOrCreate()",
            *(f"    {line}" for line in self.lines),
            "", "", 'if __name__ == "__main__":', "    main()", "",
        ])
        ast.parse(result)
        return result

    def task_parameters(self) -> list[str]:
        return [part for parameter in self.parameters for part in (parameter.flag, json.dumps(parameter.value, ensure_ascii=True))]
