import ast
import re
from dataclasses import dataclass, field
from pathlib import PurePosixPath

from backend.app.schemas.pipeline import DagMetadata, Diagnostic, PipelineAnalysis, PipelineTask
from backend.app.services.dependency_graph import build_graph
from backend.app.services.spark_analysis import SparkAnalyzer
from backend.app.services.static_source import (
    Source, add_import, argument, expression, literal, parameters, qualified,
)

IDENTIFIER = re.compile(r"[A-Za-z0-9_.-]{1,250}\Z")
SAFE_BASH = re.compile(r"(?:true|pwd|echo(?: [A-Za-z0-9_.,:/=-]+)*)\Z")
SUPPORTED = {"PythonOperator", "BashOperator", "SparkSubmitOperator", "EmptyOperator", "@task"}
SHIFT = (ast.LShift, ast.RShift)


@dataclass(frozen=True)
class Reference:
    id: str
    group: bool = False
    xcom: bool = False


@dataclass
class Scope:
    aliases: dict[str, str] = field(default_factory=dict)
    constants: dict = field(default_factory=dict)
    references: dict[str, Reference] = field(default_factory=dict)
    functions: dict[str, ast.FunctionDef] = field(default_factory=dict)
    task_functions: dict[str, ast.Call | None] = field(default_factory=dict)

    def child(self) -> "Scope":
        return Scope(
            dict(self.aliases), dict(self.constants), dict(self.references),
            dict(self.functions), dict(self.task_functions),
        )


class AirflowParser:
    def __init__(self, source: Source, scripts: dict[str, Source] | None = None) -> None:
        self.source = source
        self.scripts = scripts or {}
        self.dag = DagMetadata()
        self.dag_count = 0
        self.dag_aliases: set[str] = set()
        self.dag_factories: set[str] = set()
        self.tasks: dict[str, PipelineTask] = {}
        self.groups: dict[str, str | None] = {}
        self.links: list[tuple[list[Reference], list[Reference], ast.AST]] = []
        self.warnings: list[Diagnostic] = []
        self.spark_budget = [15_000]

    def warn(self, code: str, message: str, node: ast.AST | None = None, *, error=False, task_id=None) -> None:
        self.warnings.append(Diagnostic(
            code=code, message=message, severity="error" if error else "warning",
            file=self.source.name, line=getattr(node, "lineno", None), task_id=task_id,
        ))

    def parse(self) -> PipelineAnalysis:
        self.visit_block(self.source.tree.body, Scope())
        if not self.dag_count:
            self.warn("missing_dag", "No supported Airflow DAG definition was found.", error=True)
        if self.dag_factories:
            self.warn("uninstantiated_dag", "The decorated DAG definition has no directly observed factory call.")
        if self.dag_count == 1 and not self.tasks:
            self.warn("no_static_tasks", "No tasks could be resolved statically in this DAG.")
        graph = build_graph(self.tasks.values(), self.resolve_edges())
        if graph.cycle:
            self.warn("dependency_cycle", "Dependency cycle: " + " → ".join(graph.cycle), error=True)
        return PipelineAnalysis(
            lineage_version=2,
            valid=not any(item.severity == "error" for item in self.warnings),
            complete=not self.warnings, dag=self.dag, tasks=list(self.tasks.values()),
            graph=graph, warnings=self.warnings,
        )

    @staticmethod
    def kind(node: ast.AST, scope: Scope) -> str:
        name = qualified(node, scope.aliases)
        if name.startswith("airflow."):
            return name.rsplit(".", 1)[-1]
        if name.rsplit(".", 1)[-1].endswith("Operator"):
            return name
        return ""

    def decorator(self, node: ast.FunctionDef, scope: Scope, kind: str) -> tuple[bool, ast.Call | None]:
        for item in node.decorator_list:
            if self.kind(item.func if isinstance(item, ast.Call) else item, scope) == kind:
                return True, item if isinstance(item, ast.Call) else None
        return False, None

    def dag_definition(self, node: ast.AST, call: ast.Call | None, scope: Scope, fallback: str | None = None) -> bool:
        self.dag_count += 1
        if self.dag_count != 1:
            self.warn("multiple_dags", "Only one DAG definition per file is supported; later DAGs are omitted.", node, error=True)
            return False
        dagger = argument(call, "dag_id", 0) if call else None
        value = literal(dagger, scope.constants) if dagger is not None else fallback
        if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
            self.warn("invalid_dag_id", "The DAG ID must be a static Airflow identifier.", node, error=True)
            value = None
        schedule_node = None
        if call:
            schedule_node = argument(call, "schedule") or argument(call, "schedule_interval")
            if any(item.arg is None for item in call.keywords):
                self.warn("dynamic_dag_config", "DAG configuration expands dynamic keyword arguments.", call)
        schedule = literal(schedule_node, scope.constants)
        if schedule_node is not None and not (schedule is None or type(schedule) in {str, int}):
            self.warn("dynamic_schedule", "Schedule is preserved as an expression and was not evaluated.", schedule_node)
        desc = literal(argument(call, "description"), scope.constants) if call else None
        start_date = argument(call, "start_date") if call else None
        catchup = literal(argument(call, "catchup"), scope.constants) if call else None
        tags = literal(argument(call, "tags"), scope.constants) if call else None
        self.dag = DagMetadata(
            id=value, schedule=schedule if type(schedule) in {str, int} else None,
            schedule_expression=expression(schedule_node),
            description=desc if isinstance(desc, str) else None,
            start_date_expression=expression(start_date),
            catchup=catchup if isinstance(catchup, bool) else None,
            tags=tags if isinstance(tags, list) and all(isinstance(tag, str) for tag in tags) else [],
            source=self.source.reference(node),
            configuration=parameters(call) if call else None,
        )
        return True

    def visit_block(
        self, statements: list[ast.stmt], scope: Scope, active: bool = False, group: str | None = None,
    ) -> None:
        for node in statements:
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                add_import(node, scope.aliases)
                if any(item.name == "*" for item in node.names):
                    self.warn("wildcard_import", "Wildcard imports cannot be resolved statically.", node)
            elif isinstance(node, ast.FunctionDef):
                is_task, config = self.decorator(node, scope, "task")
                is_dag, definition = self.decorator(node, scope, "dag")
                scope.functions[node.name] = node
                scope.aliases.pop(node.name, None)
                scope.constants.pop(node.name, None)
                scope.references.pop(node.name, None)
                scope.task_functions.pop(node.name, None)
                self.dag_aliases.discard(node.name)
                if is_dag and self.dag_definition(node, definition, scope, node.name):
                    self.dag_factories.add(node.name)
                    self.visit_block(node.body, scope.child(), active=True)
                elif is_task:
                    scope.task_functions[node.name] = config
            elif isinstance(node, ast.With):
                self.visit_with(node, scope, active, group)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                if not all(isinstance(target, ast.Name) for target in targets):
                    self.warn("dynamic_assignment", "Only simple assignments are inspected.", node)
                    continue
                names = [target.id for target in targets]
                if isinstance(node.value, ast.Call) and self.kind(node.value.func, scope) == "DAG":
                    if self.dag_definition(node, node.value, scope):
                        self.dag_aliases.update(names)
                    continue
                ref = self.visit_expression(node.value, scope, active, group)
                value = literal(node.value, scope.constants)
                for name in names:
                    scope.aliases.pop(name, None)
                    scope.functions.pop(name, None)
                    scope.task_functions.pop(name, None)
                    self.dag_aliases.discard(name)
                    scope.constants[name] = value
                    scope.references.pop(name, None)
                    if ref:
                        scope.references[name] = ref
            elif isinstance(node, ast.Expr) and not isinstance(node.value, ast.Constant):
                self.visit_expression(node.value, scope, active, group)
            elif not isinstance(node, (ast.Pass, ast.Expr, ast.Return)):
                self.warn("dynamic_workflow", f"{type(node).__name__} is outside the static workflow subset.", node)
                for item in ast.walk(node):
                    if isinstance(item, ast.Name) and isinstance(item.ctx, (ast.Store, ast.Del)):
                        scope.constants.pop(item.id, None)
                        scope.references.pop(item.id, None)
                        scope.aliases.pop(item.id, None)
                        self.dag_aliases.discard(item.id)

    def visit_with(self, node: ast.With, scope: Scope, active: bool, group: str | None) -> None:
        if len(node.items) != 1:
            self.warn("dynamic_context", "Only a single literal DAG or TaskGroup context is supported.", node)
            return
        item = node.items[0]
        alias = item.optional_vars.id if isinstance(item.optional_vars, ast.Name) else None
        if isinstance(item.context_expr, ast.Name) and item.context_expr.id in self.dag_aliases:
            if alias:
                self.dag_aliases.add(alias)
            self.visit_block(node.body, scope, True, group)
            return
        if not isinstance(item.context_expr, ast.Call):
            self.warn("dynamic_context", "Context manager is outside the supported DAG and TaskGroup subset.", node)
            return
        call = item.context_expr
        kind = self.kind(call.func, scope)
        if kind == "DAG":
            if self.dag_definition(node, call, scope):
                if alias:
                    self.dag_aliases.add(alias)
                self.visit_block(node.body, scope, True, group)
            return
        if kind == "TaskGroup" and active:
            value = literal(argument(call, "group_id", 0), scope.constants)
            prefix = argument(call, "prefix_group_id")
            suffix = argument(call, "add_suffix_on_collision")
            if (
                not isinstance(value, str) or not IDENTIFIER.fullmatch(value)
                or (prefix is not None and literal(prefix, scope.constants) is not True)
                or (suffix is not None and literal(suffix, scope.constants) is not False)
                or any(item.arg is None for item in call.keywords)
            ):
                self.warn("dynamic_task_group", "TaskGroup needs a literal ID and default ID prefix and collision behavior.", call)
                return
            key = f"{group}.{value}" if group else value
            if key in self.groups or key in self.tasks or len(key) > 250:
                self.warn("duplicate_group_id", f"Task group ID {key} is invalid or duplicated.", call, error=True)
                return
            self.groups[key] = group
            if alias:
                scope.references[alias] = Reference(key, group=True)
            self.visit_block(node.body, scope, True, key)
            return
        self.warn("unsupported_context", "Context manager is outside the supported DAG and TaskGroup subset.", node)

    def visit_expression(self, node: ast.expr, scope: Scope, active: bool, group: str | None) -> Reference | None:
        if isinstance(node, ast.Name):
            return scope.references.get(node.id)
        if isinstance(node, ast.BinOp) and isinstance(node.op, SHIFT):
            self.operand(node, scope, active, group)
            return None
        if not isinstance(node, ast.Call):
            return None

        name = node.func.id if isinstance(node.func, ast.Name) else ""
        if name in self.dag_factories:
            self.dag_factories.remove(name)
            if node.args or node.keywords:
                self.warn("dynamic_factory_arguments", "Arguments to the DAG factory were not evaluated.", node)
            return None
        kind = "@task" if name in scope.task_functions else self.kind(node.func, scope)
        if kind != "@task" and not kind.endswith("Operator"):
            self.warn("unsupported_call", "Python call is outside the static workflow subset.", node)
            return None
        dag_arg = argument(node, "dag")
        attached = isinstance(dag_arg, ast.Name) and dag_arg.id in self.dag_aliases
        if (dag_arg is not None and not attached) or (not active and not attached):
            self.warn("unbound_task", "The task could not be bound to the supported DAG.", node, error=True)
            return None
        group_arg = argument(node, "task_group")
        if group_arg is not None:
            reference = scope.references.get(group_arg.id) if isinstance(group_arg, ast.Name) else None
            if not reference or not reference.group:
                self.warn("dynamic_task_group", "The explicit task group could not be resolved.", node)
                return None
            group = reference.id
        task_config = scope.task_functions.get(name)
        if len(self.tasks) >= 200:
            if not any(warning.code == "task_limit" for warning in self.warnings):
                self.warn("task_limit", "The analysis supports up to 200 tasks.", node, error=True)
            return None
        identifier = argument(task_config, "task_id") if task_config and kind == "@task" else None
        if kind != "@task":
            identifier = argument(node, "task_id")
        task_id = literal(identifier, scope.constants) if identifier is not None else name if kind == "@task" else None
        if not isinstance(task_id, str) or not IDENTIFIER.fullmatch(task_id):
            self.warn("invalid_task_id", "Task ID must be a static Airflow identifier.", node, error=True)
            return None
        full_id = f"{group}.{task_id}" if group else task_id
        if full_id in self.tasks or full_id in self.groups or len(full_id) > 250:
            if kind == "@task":
                self.warn("repeated_taskflow_call", f"Repeated TaskFlow invocation of {full_id} is not assigned an inferred ID.", node)
            else:
                self.warn("duplicate_task_id", f"Task ID {full_id} is invalid or duplicated.", node, error=True)
            return None
        known = kind == "@task" or (kind in SUPPORTED and qualified(node.func, scope.aliases).startswith("airflow."))
        task = PipelineTask(
            id=full_id, operator=kind, group=group, supported=known,
            parameters=parameters(node), source=self.source.reference(node),
            definition_parameters=parameters(task_config) if kind == "@task" and task_config else None,
        )
        self.tasks[full_id] = task
        if any(item.arg is None for item in node.keywords):
            self.warn("dynamic_task_config", "Task configuration expands dynamic keyword arguments.", node, task_id=full_id)
        result = Reference(full_id, xcom=kind == "@task")
        if kind == "@task":
            args = [*node.args, *(keyword.value for keyword in node.keywords)]
            for value in args:
                if isinstance(value, ast.Name):
                    upstream = scope.references.get(value.id)
                    if upstream and upstream.xcom:
                        self.links.append(([upstream], [result], value))
                elif any(
                    isinstance(child, ast.Name) and child.id in scope.references
                    for child in ast.walk(value)
                ):
                    self.warn("dynamic_taskflow_input", "A nontrivial TaskFlow argument may carry an unresolved dependency.", value, task_id=full_id)
        self.analyze_task(task, node, scope, name)
        return result

    def analyze_task(self, task: PipelineTask, node: ast.Call, scope: Scope, name: str) -> None:
        if not task.supported:
            self.warn("unsupported_operator", f"Operator {task.operator} is outside the supported subset.", node, task_id=task.id)
        elif task.operator == "BashOperator":
            command = literal(argument(node, "bash_command"), scope.constants)
            if not isinstance(command, str) or not SAFE_BASH.fullmatch(command):
                task.supported = False
                self.warn("unsupported_bash_command", "Only literal true, pwd, and simple echo commands are recognized.", node, task_id=task.id)
        elif task.operator == "SparkSubmitOperator":
            application = literal(argument(node, "application"), scope.constants)
            path = PurePosixPath(application.replace("\\", "/")) if isinstance(application, str) else None
            script = self.scripts.get(path.name) if path and not path.is_absolute() and ":" not in application and ".." not in path.parts else None
            if script:
                SparkAnalyzer(script, task, self.warnings, budget=self.spark_budget)
            else:
                self.warn("missing_transformation_script", "Spark application must reference a supplied relative Python sidecar.", node, task_id=task.id)
        elif task.operator in {"PythonOperator", "@task"}:
            target = argument(node, "python_callable") if task.operator == "PythonOperator" else ast.Name(id=name)
            func = scope.functions.get(target.id) if isinstance(target, ast.Name) else None
            if func:
                SparkAnalyzer(self.source, task, self.warnings, func, self.spark_budget)
                return
            remote = qualified(target, scope.aliases)
            module, _, function = remote.rpartition(".")
            script = self.scripts.get(f"{module.lstrip('.').rsplit('.', 1)[-1]}.py") if module and function else None
            func = next((item for item in script.tree.body if isinstance(item, ast.FunctionDef) and item.name == function), None) if script else None
            if script and func:
                SparkAnalyzer(script, task, self.warnings, func, self.spark_budget)
            else:
                self.warn("unresolved_python_callable", "Python callable could not be resolved to a local function or supplied sidecar.", node, task_id=task.id)

    def operand(self, node: ast.expr, scope: Scope, active: bool, group: str | None) -> list[Reference] | None:
        if isinstance(node, ast.BinOp) and isinstance(node.op, SHIFT):
            left = self.operand(node.left, scope, active, group)
            right = self.operand(node.right, scope, active, group)
            if left and right and not (isinstance(node.left, (ast.List, ast.Tuple)) and isinstance(node.right, (ast.List, ast.Tuple))):
                pair = (right, left) if isinstance(node.op, ast.LShift) else (left, right)
                self.links.append((*pair, node))
                return right
            if left and right:
                self.warn("unsupported_dependency", "List-to-list shift dependencies are unsupported.", node)
            return None
        if isinstance(node, (ast.List, ast.Tuple)):
            nodes = [self.operand(item, scope, active, group) for item in node.elts]
            if not nodes or not all(item and len(item) == 1 for item in nodes):
                self.warn("unsupported_dependency", "Dependency lists must contain known task or group references.", node)
                return None
            return [item[0] for item in nodes]
        ref = self.visit_expression(node, scope, active, group) if isinstance(node, (ast.Call, ast.Name)) else None
        if ref:
            return [ref]
        self.warn("unresolved_dependency", f"Dependency endpoint {ast.unparse(node)} is unresolved.", node, error=isinstance(node, ast.Name))
        return None

    def resolve_edges(self) -> set[tuple[str, str]]:
        result: set[tuple[str, str]] = set()
        ordered = sorted(self.links, key=lambda link: (
            min((len(self.ancestors(reference.id)) for reference in [*link[0], *link[1]] if reference.group), default=10_000)
        ), reverse=True)
        for upstream, downstream, node in ordered:
            sources = [task_id for reference in upstream for task_id in self.boundary(reference, True, result)]
            targets = [task_id for reference in downstream for task_id in self.boundary(reference, False, result)]
            if not sources or not targets:
                self.warn("unresolved_group_boundary", "A TaskGroup had no resolvable dependency boundary.", node)
                continue
            if len(sources) * len(targets) + len(result) > 12_000:
                self.warn("dependency_limit", "Expanded dependencies exceed the analysis limit.", node, error=True)
                break
            result.update((source, target) for source in sources for target in targets)
        return result

    def ancestors(self, group: str | None) -> list[str]:
        result = []
        while group is not None:
            result.append(group)
            group = self.groups[group]
        return result

    def boundary(self, reference: Reference, upstream: bool, edges: set[tuple[str, str]]) -> list[str]:
        if not reference.group:
            return [reference.id]
        members = [task_id for task_id, task in self.tasks.items() if reference.id in self.ancestors(task.group)]
        member_set = set(members)
        internal = {edge[0 if upstream else 1] for edge in edges if edge[0] in member_set and edge[1] in member_set}
        return [task_id for task_id in members if task_id not in internal]
