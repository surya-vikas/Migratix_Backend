"""Direct, static Airflow-to-Jobs translation for flat SparkSubmit DAGs."""

import ast
from dataclasses import dataclass
from uuid import UUID

from backend.app.schemas.migration import DatabricksJob, JobTask, PythonTask, TaskDependency


class BaselineUnsupported(ValueError):
    pass


@dataclass(frozen=True)
class BaselinePackage:
    configuration: DatabricksJob
    scripts: dict[str, str]


def literal_keywords(call: ast.Call) -> dict:
    if call.args or any(item.arg is None for item in call.keywords):
        raise BaselineUnsupported("Only named, literal constructor arguments are supported.")
    try:
        return {item.arg: ast.literal_eval(item.value) for item in call.keywords}
    except ValueError as exc:
        raise BaselineUnsupported("Constructor arguments must be literal.") from exc


def direct_translate(dag: str, sidecars: dict[str, str], job_id: UUID) -> BaselinePackage:
    """Read a flat DAG AST and copy its one PySpark script without interpreting it."""
    module = ast.parse(dag)
    definitions = [node for node in module.body if isinstance(node, ast.With)]
    if len(definitions) != 1 or len(definitions[0].items) != 1:
        raise BaselineUnsupported("Expected a single flat with-DAG block.")
    definition = definitions[0]
    call = definition.items[0].context_expr
    if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name) or call.func.id != "DAG":
        raise BaselineUnsupported("Expected a literal DAG constructor.")
    options = literal_keywords(call)
    if set(options) != {"dag_id", "schedule"} or options["schedule"] is not None:
        raise BaselineUnsupported("Only the DAG ID and an unscheduled run are supported.")

    tasks = {}
    dependencies = []
    for node in definition.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp) and isinstance(node.value.op, ast.RShift):
            dependencies.append((node.value.left, node.value.right))
            continue
        if not (
            isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Call) and isinstance(node.value.func, ast.Name)
        ):
            raise BaselineUnsupported("Nested groups, dynamic statements and chained dependencies are unsupported.")
        operator = node.value.func.id
        arguments = literal_keywords(node.value)
        if operator == "EmptyOperator" and set(arguments) == {"task_id"}:
            script = "pass\n"
        elif operator == "SparkSubmitOperator" and set(arguments) == {"task_id", "application"}:
            application = arguments["application"]
            if application not in sidecars:
                raise BaselineUnsupported("SparkSubmit requires a bundled sidecar.")
            script = sidecars[application]
        else:
            raise BaselineUnsupported(f"Unsupported operator or options: {operator}.")
        tasks[node.targets[0].id] = (arguments["task_id"], script, operator)
    if sum(operator == "SparkSubmitOperator" for _, _, operator in tasks.values()) != 1:
        raise BaselineUnsupported("Exactly one Spark transform is supported.")

    def endpoint(node):
        nodes = node.elts if isinstance(node, ast.List) else [node]
        if not nodes or any(not isinstance(item, ast.Name) or item.id not in tasks for item in nodes):
            raise BaselineUnsupported("Every dependency must name a declared task or list of tasks.")
        return [tasks[item.id][0] for item in nodes]

    parents = {key: set() for key, _, _ in tasks.values()}
    for left, right in dependencies:
        for target in endpoint(right):
            parents[target].update(endpoint(left))
    scripts, specs = {}, []
    for key, script, _ in tasks.values():
        filename = f"tasks/{key}.py"
        scripts[filename] = script
        specs.append(JobTask(
            task_key=key, depends_on=[TaskDependency(task_key=parent) for parent in sorted(parents[key])],
            spark_python_task=PythonTask(python_file=f"/Workspace/Shared/etl-benchmark/{job_id}/{filename}"),
        ))
    return BaselinePackage(DatabricksJob(name=options["dag_id"], tasks=specs), scripts)
