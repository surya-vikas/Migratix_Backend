import ast
from dataclasses import dataclass, field, replace

from backend.app.schemas.pipeline import (
    DataLocation, Diagnostic, ObservedInput, ObservedIOCall, ObservedSymbol, Operation,
    PipelineTask, Transformation,
)
from backend.app.services.static_source import (
    UNKNOWN, Source, add_import, argument, expression, literal, parameters, qualified,
)

FRAME_OPERATIONS = {
    "select", "selectExpr", "filter", "where", "withColumn", "drop", "join",
    "groupBy", "agg", "orderBy", "sort", "alias", "dropna", "fillna", "replace",
}
COLUMN_OPERATIONS = {"cast", "isNull", "isNotNull", "eqNullSafe"}
FUNCTION_OPERATIONS = {"coalesce", "isnull", "isnan", "nanvl", "ifnull", "when"}
CONFIG_OPERATIONS = {"format", "option", "options", "schema", "mode", "partitionBy"}


@dataclass(frozen=True)
class Value:
    kind: str
    format: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    path: ast.expr | None = None
    producer: int | None = None
    io_calls: tuple[ObservedIOCall, ...] = ()


class SparkAnalyzer:
    def __init__(
        self, source: Source, task: PipelineTask, warnings: list[Diagnostic],
        callable_node: ast.FunctionDef | None = None, budget: list[int] | None = None,
    ) -> None:
        self.source = source
        self.task = task
        self.warnings = warnings
        self.transformation = Transformation(file=source.name, callable=callable_node.name if callable_node else None)
        self.aliases: dict[str, str] = {}
        self.constants: dict = {}
        self.constant_texts: dict[str, str] = {}
        self.values = {"spark": Value("session")}
        self.functions = {item.name: item for item in source.tree.body if isinstance(item, ast.FunctionDef)}
        self.active_functions: set[str] = set()
        self.analyzed_functions: set[str] = set()
        self.budget = budget if budget is not None else [15_000]
        self.exhausted = False
        if callable_node:
            for item in source.tree.body:
                if isinstance(item, (ast.Import, ast.ImportFrom)):
                    add_import(item, self.aliases)
                elif isinstance(item, ast.Assign):
                    value = literal(item.value, self.constants)
                    for target in item.targets:
                        if isinstance(target, ast.Name):
                            self.constants[target.id] = value
                            self.bind_constant(target.id, item.value)
            self.analyze_function(callable_node)
        else:
            self.visit_block(source.tree.body)
        task.transformations.append(self.transformation)

    def warn(self, code: str, message: str, node: ast.AST) -> None:
        self.warnings.append(Diagnostic(
            code=code, message=message, file=self.source.name, line=getattr(node, "lineno", None),
            task_id=self.task.id,
        ))

    def bind_constant(self, name: str, node: ast.expr) -> None:
        original = self.constant_texts.get(node.id) if isinstance(node, ast.Name) else None
        if original is None and all(isinstance(child, (
            ast.Constant, ast.List, ast.Tuple, ast.Dict, ast.Load, ast.UnaryOp, ast.USub, ast.UAdd,
        )) for child in ast.walk(node)):
            original = self.source.segment(node)
        self.constant_texts.pop(name, None)
        if original is not None:
            self.constant_texts[name] = original

    def symbols(self, call: ast.Call) -> dict[str, ObservedSymbol]:
        result = {}
        for node in ast.walk(call):
            if not isinstance(node, ast.Name) or node.id in result:
                continue
            bound = self.values.get(node.id)
            if bound and bound.producer is not None:
                result[node.id] = ObservedSymbol(kind="value", value=bound.producer)
            elif node.id in self.constant_texts:
                result[node.id] = ObservedSymbol(kind="literal", value=self.constant_texts[node.id])
            elif node.id in self.aliases:
                result[node.id] = ObservedSymbol(kind="import", value=self.aliases[node.id])
        return result

    def record(self, name: str, call: ast.Call, *, inputs=None, output=None, location=None, io_calls=()) -> int:
        index = len(self.transformation.operations)
        self.transformation.operations.append(Operation(
            name=name, expression=ast.unparse(call), parameters=parameters(call),
            file=self.source.name, line=call.lineno,
            original_expression=self.source.segment(call), original_parameters=parameters(call, self.source),
            source=self.source.reference(call), inputs=inputs, output=output, location=location,
            symbols=self.symbols(call), io_calls=list(io_calls),
        ))
        return index

    def operand(self, kind, node: ast.expr | None, value: Value | None) -> ObservedInput:
        kinds = {"dataset": {"frame", "grouped", "writer", "nulls"}, "expression": {"column"}}
        return ObservedInput(
            kind=kind, operation=value.producer if value and value.kind in kinds[kind] else None,
            expression=self.source.segment(node) if node is not None else None,
        )

    def analyze_function(self, node: ast.FunctionDef) -> None:
        if node.name in self.analyzed_functions or len(self.active_functions) >= 20:
            self.warn("dynamic_transformation", "Repeated, recursive, or deeply nested Python helpers are not expanded.", node)
            return
        self.analyzed_functions.add(node.name)
        self.active_functions.add(node.name)
        previous = (self.aliases, self.constants, self.values, self.constant_texts)
        self.aliases, self.constants, self.values, self.constant_texts = (dict(mapping) for mapping in previous)
        for name in [*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs]:
            self.constants.pop(name.arg, None)
            self.values.pop(name.arg, None)
            self.constant_texts.pop(name.arg, None)
        self.visit_block(node.body)
        self.aliases, self.constants, self.values, self.constant_texts = previous
        self.active_functions.remove(node.name)

    def visit_block(self, statements: list[ast.stmt]) -> None:
        for node in statements:
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                add_import(node, self.aliases)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
                value = self.inspect(node.value)
                constant = literal(node.value, self.constants)
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    if isinstance(target, ast.Name):
                        self.constants[target.id] = constant
                        self.values[target.id] = value
                        self.aliases.pop(target.id, None)
                        self.bind_constant(target.id, node.value)
                    else:
                        self.warn("dynamic_transformation", "Only simple name assignments are tracked.", target)
            elif isinstance(node, ast.Expr):
                previous_count = len(self.transformation.operations)
                self.inspect(node.value)
                if (
                    isinstance(node.value, ast.Call) and not self.exhausted
                    and len(self.transformation.operations) == previous_count
                    and not qualified(node.value.func, self.aliases).endswith((".stop", ".show"))
                ):
                    self.warn("unresolved_transformation_call", "A standalone Python call had no statically recognized Spark operation.", node)
            elif isinstance(node, ast.Return):
                self.inspect(node.value)
                break
            elif isinstance(node, ast.Try) and not node.handlers and not node.orelse:
                self.visit_block(node.body)
                self.visit_block(node.finalbody)
            elif isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'" and not node.orelse:
                self.visit_block(node.body)
            elif not isinstance(node, (ast.FunctionDef, ast.Pass)):
                self.warn("dynamic_transformation", f"{type(node).__name__} is outside the transformation subset.", node)
                for target in ast.walk(node):
                    if isinstance(target, ast.Name) and isinstance(target.ctx, (ast.Store, ast.Del)):
                        self.constants.pop(target.id, None)
                        self.values.pop(target.id, None)
                        self.constant_texts.pop(target.id, None)

    def inspect(self, node: ast.AST | None) -> Value | None:
        if node is None:
            return None
        if self.budget[0] <= 0:
            if not self.exhausted:
                self.warn("analysis_limit", "The transformation analysis reached its complexity limit.", node)
                self.exhausted = True
            return None
        self.budget[0] -= 1
        if isinstance(node, ast.Name):
            return self.values.get(node.id)
        if isinstance(node, (ast.Attribute, ast.Subscript)):
            receiver = self.inspect(node.value)
            if isinstance(node, ast.Attribute):
                kind = receiver.kind if receiver else None
                if (kind, node.attr) == ("session", "read"):
                    return Value("reader")
                if (kind, node.attr) == ("frame", "write"):
                    return replace(receiver, kind="writer")
                if (kind, node.attr) == ("frame", "na"):
                    return replace(receiver, kind="nulls")
            return Value("column") if receiver and receiver.kind == "frame" else None
        if not isinstance(node, ast.Call):
            for child in ast.iter_child_nodes(node):
                self.inspect(child)
            return None

        receiver_node = node.func.value if isinstance(node.func, ast.Attribute) else None
        receiver = self.inspect(receiver_node)
        start = len(self.transformation.operations)
        arguments = {arg: self.inspect(arg) for arg in [*node.args, *(item.value for item in node.keywords)]}
        expression_inputs = [
            self.operand("expression", arg, value)
            for arg, value in arguments.items() if value and value.kind == "column" and value.producer is not None
        ]
        mentioned = {item.operation for item in expression_inputs}
        expression_inputs.extend(
            ObservedInput(kind="expression", operation=index)
            for index in range(start, len(self.transformation.operations))
            if index not in mentioned and self.transformation.operations[index].output == "expression"
        )
        name = qualified(node.func, self.aliases)
        short = name.rsplit(".", 1)[-1] if name else getattr(node.func, "attr", "")
        if short == "getOrCreate" and isinstance(node.func, ast.Attribute):
            if any(
                qualified(item, self.aliases).endswith("SparkSession.builder")
                for item in ast.walk(node.func.value) if isinstance(item, ast.Attribute)
            ):
                if any(
                    isinstance(item, ast.Call) and isinstance(item.func, ast.Attribute)
                    and item.func.attr not in {"appName", "master"}
                    for item in ast.walk(node.func.value)
                ):
                    self.warn("spark_session_configuration", "Spark session builder settings need explicit target review.", node)
                return Value("session")
        if name.startswith("pyspark.sql.functions."):
            if short in FUNCTION_OPERATIONS:
                inputs = [self.operand("expression", arg, value) for arg, value in arguments.items()]
                direct = {item.operation for item in inputs if item.operation is not None}
                inputs.extend(item for item in expression_inputs if item.operation not in direct)
                index = self.record(short, node, inputs=inputs, output="expression")
                return Value("column", producer=index)
            return Value("column")
        if isinstance(node.func, ast.Name) and node.func.id in self.functions:
            if node.args or node.keywords:
                self.warn("dynamic_transformation", f"Arguments to helper {node.func.id} are not bound statically.", node)
            self.analyze_function(self.functions[node.func.id])
            return None
        if not receiver:
            return None
        if receiver.kind in {"reader", "writer"}:
            return self.inspect_io(receiver, short, node)
        dataset_input = self.operand("dataset", receiver_node, receiver)
        if receiver.kind == "frame" and short in FRAME_OPERATIONS:
            inputs = [dataset_input]
            if short == "join":
                other = argument(node, "other", 0)
                inputs.append(self.operand("dataset", other, arguments.get(other)))
            index = self.record(short, node, inputs=[*inputs, *expression_inputs], output="dataset")
            return Value("grouped" if short == "groupBy" else "frame", producer=index)
        if receiver.kind == "frame" and short in {"collect", "count", "show", "take", "first", "head"}:
            index = self.record(f"action.{short}", node, inputs=[dataset_input, *expression_inputs], output="expression")
            return Value("scalar", producer=index)
        if receiver.kind == "grouped" and short in {"agg", "count", "sum", "min", "max", "avg", "mean"}:
            index = self.record(f"aggregate.{short}", node, inputs=[dataset_input, *expression_inputs], output="dataset")
            return Value("frame", producer=index)
        if receiver.kind == "nulls" and short in {"drop", "fill", "replace"}:
            index = self.record(f"na.{short}", node, inputs=[dataset_input, *expression_inputs], output="dataset")
            return Value("frame", producer=index)
        if receiver.kind == "column":
            if short in COLUMN_OPERATIONS:
                inputs = [self.operand("expression", receiver_node, receiver), *expression_inputs]
                index = self.record(short, node, inputs=inputs, output="expression")
                return Value("column", producer=index)
            return Value("column")
        if receiver.kind == "session" and short == "createDataFrame":
            index = self.record(short, node, inputs=[], output="dataset")
            return Value("frame", producer=index)
        if (receiver.kind, short) != ("session", "stop"):
            self.warn("unsupported_spark_operation", f"Spark operation {short or '<dynamic>'} is outside the supported subset.", node)
            self.record(short or "<dynamic>", node, inputs=[], output="none")
        return None

    def inspect_io(self, receiver: Value, name: str, call: ast.Call) -> Value | None:
        read = receiver.kind == "reader"
        action = "read" if read else "write"
        fmt, options, path = receiver.format, dict(receiver.options), receiver.path
        if name in CONFIG_OPERATIONS:
            self.record(f"{action}.{name}", call)
            if name == "format":
                value = literal(argument(call, "source", 0), self.constants)
                fmt = value.lower() if isinstance(value, str) else None
                if fmt is None:
                    self.warn("dynamic_io_format", f"Spark {action} format is not a literal string.", call)
            elif name == "option":
                key = literal(argument(call, "key", 0), self.constants)
                value_node = argument(call, "value", 1)
                if isinstance(key, str) and value_node:
                    options[key] = ast.unparse(value_node)
                    if key == "path":
                        path = value_node
                else:
                    self.warn("dynamic_io_option", f"Spark {action} option key or value is unresolved.", call)
            elif name == "options":
                options.update({item.arg: ast.unparse(item.value) for item in call.keywords if item.arg})
                path = argument(call, "path") or path
                if any(item.arg is None for item in call.keywords):
                    self.warn("dynamic_io_option", f"Spark {action} options include keyword expansion.", call)
            else:
                values = [*call.args, *(item.value for item in call.keywords)]
                options[name] = ", ".join(ast.unparse(item) for item in values)
            config = ObservedIOCall(
                method=name, parameters=parameters(call, self.source), symbols=self.symbols(call),
            )
            return replace(receiver, format=fmt, options=options, path=path, io_calls=(*receiver.io_calls, config))

        terminal = {"csv", "json", "load"} if read else {"parquet", "save"}
        if name not in terminal:
            self.record(f"{action}.{name}", call, inputs=[], output="none")
            self.warn("unsupported_io", f"Spark {action} method {name} is unsupported.", call)
            return None
        supplied_format = argument(call, "format")
        if name not in {"load", "save"}:
            fmt = name
        elif supplied_format is not None:
            value = literal(supplied_format, self.constants)
            fmt = value.lower() if isinstance(value, str) else None
        valid_formats = {"csv", "json"} if read else {"parquet", "delta"}
        if fmt not in valid_formats:
            self.warn("unsupported_io_format", f"Spark {action} format {fmt or '<unresolved>'} is outside the supported subset.", call)
        path = argument(call, "path", 0) or path
        value = literal(path, self.constants)
        paths = [value] if isinstance(value, str) else value if isinstance(value, list) and all(isinstance(item, str) for item in value) else []
        if not paths:
            self.warn("dynamic_io_path", f"Spark {action} path could not be resolved statically.", call)
        options.update({item.arg: ast.unparse(item.value) for item in call.keywords if item.arg not in {"path", "format", None}})
        if any(item.arg is None for item in call.keywords):
            self.warn("dynamic_io_option", f"Spark {action} uses keyword expansion.", call)
        location = DataLocation(format=fmt, paths=paths, path_expression=expression(path), options=options)
        (self.task.inputs if read else self.task.outputs).append(location)
        input_binding = [] if read else [self.operand("dataset", call.func.value, receiver)]
        index = self.record(
            f"{action}.{name}", call, inputs=input_binding, output="dataset",
            location=location, io_calls=receiver.io_calls,
        )
        return Value("frame", producer=index) if read else None
