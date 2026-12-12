import ast
import hashlib
import re
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from backend.app.schemas.ir import WorkflowIR
from backend.app.schemas.migration import (
    DatabricksJob, JobTask, MappingStatus, MigrationSummary, MigrationWarning, OperationMapping,
    PausedSchedule, PythonTask, TaskDependency,
)
from backend.app.services.target_expressions import MappingError, check_sensitive, literal
from backend.app.services.target_pyspark import TaskScript


PRESETS = {
    "@hourly": "0 0 * * * ?", "@daily": "0 0 0 * * ?", "@midnight": "0 0 0 * * ?",
    "@weekly": "0 0 0 ? * SUN", "@monthly": "0 0 0 1 * ?", "@yearly": "0 0 0 1 1 ?",
    "@annually": "0 0 0 1 1 ?",
}
MANUAL_SCRIPT = 'raise RuntimeError("Migration requires manual review. See summary.json.")\n'
NONBLOCKING_ISSUES = {"dynamic_schedule", "unresolved_retry_limit", "unresolved_dataset_schema"}
WINDOWS_RESERVED = re.compile(r"(?i)^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])$")
COMMON_TASK_OPTIONS = {
    "task_id", "task_group", "dag", "retries", "priority_weight", "queue", "execution_timeout", "trigger_rule",
}


@dataclass(frozen=True)
class MigrationPackage:
    configuration: DatabricksJob
    scripts: dict[str, str]
    summary: MigrationSummary


def task_keys(ids: list[str]) -> dict[str, str]:
    result = {}
    used = set()
    for task_id in sorted(ids):
        check_sensitive(task_id)
        key = re.sub(r"[^A-Za-z0-9_-]", "_", task_id)
        if key != task_id or len(key) > 100 or not key or key.casefold() in used or WINDOWS_RESERVED.fullmatch(key):
            digest = hashlib.sha256(task_id.encode()).hexdigest()[:16]
            key = f"{key[:83] or 'task'}_{digest}"
        if key.casefold() in used:
            raise MappingError("Source task keys could not be mapped uniquely.")
        used.add(key.casefold())
        result[task_id] = key
    return result


def map_schedule(ir: WorkflowIR, warn) -> PausedSchedule | None:
    source = ir.pipeline
    if source.catchup:
        warn("catchup_review", "Historical catchup runs are excluded. Plan any backfill separately.")
    if source.schedule is None and source.schedule_expression in {None, "None"}:
        return None
    utc = bool(source.start_date_expression and re.search(r"\btzinfo\s*=\s*(?:timezone\.utc|UTC)\s*\)?$", source.start_date_expression))
    cron = PRESETS.get(source.schedule) if isinstance(source.schedule, str) else None
    if cron is None and isinstance(source.schedule, str):
        daily = re.fullmatch(r"(\d{1,2})\s+(\d{1,2})\s+\*\s+\*\s+\*", source.schedule)
        if daily and int(daily[1]) < 60 and int(daily[2]) < 24:
            cron = f"0 {int(daily[1])} {int(daily[2])} * * ?"
    if not cron or not utc:
        warn("schedule_review", "Schedule was left manual because its cadence or UTC timezone could not be mapped safely.")
        return None
    return PausedSchedule(quartz_cron_expression=cron)


def timeout_seconds(text: str) -> int:
    try:
        call = ast.parse(text, mode="eval").body
        if not isinstance(call, ast.Call) or ast.unparse(call.func) not in {"timedelta", "datetime.timedelta"} or call.args:
            raise ValueError
        values = {entry.arg: ast.literal_eval(entry.value) for entry in call.keywords}
        if len(values) != len(call.keywords) or not all(
            key in {"days", "seconds", "minutes", "hours", "weeks"} and type(value) is int
            for key, value in values.items()
        ):
            raise ValueError
        seconds = timedelta(**values).total_seconds()
        if seconds <= 0 or seconds > 2**31 - 1:
            raise ValueError
        return int(seconds)
    except (ValueError, TypeError, SyntaxError, OverflowError) as exc:
        raise MappingError("The task timeout needs explicit target configuration.") from exc


def bash_script(text: str) -> str:
    check_sensitive(text)
    if text == "true":
        return "pass\n"
    if text == "pwd":
        return "from pathlib import Path\n\nprint(Path.cwd())\n"
    if re.fullmatch(r"echo(?: [A-Za-z0-9_.,:/=][A-Za-z0-9_.,:/=-]*)*", text):
        return f"print({text[5:]!r})\n"
    raise MappingError("The shell command has no equivalent in the supported target subset.", MappingStatus.UNSUPPORTED)


def orchestration_defaults(ir: WorkflowIR) -> tuple[dict[str, str], bool]:
    configuration = ir.pipeline.configuration
    values = configuration.keywords if configuration else {}
    if configuration and configuration.unpacked:
        return {}, True
    if set(values) - {
        "dag_id", "schedule", "schedule_interval", "description", "tags", "start_date",
        "catchup", "default_args", "max_active_runs",
    }:
        return {}, True
    if "max_active_runs" in values and values["max_active_runs"] != "1":
        return {}, True
    if "default_args" not in values:
        return {}, False
    try:
        options = ast.parse(values["default_args"], mode="eval").body
    except (SyntaxError, ValueError, RecursionError):
        return {}, True
    if not isinstance(options, ast.Dict) or not all(
        isinstance(key, ast.Constant) and key.value in {
            "retries", "execution_timeout", "priority_weight", "queue", "trigger_rule", "start_date",
        }
        for key in options.keys
    ):
        return {}, True
    return {key.value: ast.unparse(value) for key, value in zip(options.keys, options.values)}, False


def generate_databricks(ir: WorkflowIR, job_id: UUID) -> MigrationPackage:
    if not ir.tasks:
        raise MappingError("The workflow contains no statically resolved tasks.")
    check_sensitive(ir.pipeline.id)
    keys = task_keys([task.id for task in ir.tasks])
    prefix = f"/Workspace/Shared/etl-migrations/{job_id}"
    parents: dict[str, list[str]] = {task.id: [] for task in ir.tasks}
    for edge in ir.dependencies:
        parents[edge.downstream].append(keys[edge.upstream])
    warnings: list[MigrationWarning] = []
    mappings: list[OperationMapping] = []
    specs: list[JobTask] = []
    scripts: dict[str, str] = {}
    status: dict[str, MappingStatus] = {}
    datasets = {dataset.id: dataset for dataset in ir.datasets}

    def warn(code, message, task_id=None, operation_id=None):
        warnings.append(MigrationWarning(code=code, message=message, task_id=task_id, operation_id=operation_id))

    schedule = map_schedule(ir, warn)
    defaults, defaults_review = orchestration_defaults(ir)
    if defaults_review:
        warn("orchestration_settings_review", "Source workflow defaults or concurrency settings need manual translation.")
    for issue in ir.issues:
        warn(issue.code, "Source analysis reported a limitation. Review the original source and IR.", issue.task_id)
        if issue.code == "unsupported_operation":
            mappings.append(OperationMapping(
                task_id=issue.task_id or "<workflow>", operation_id=f"source-issue-{len(warnings)}",
                operation="unmapped_source_operation", status=MappingStatus.UNSUPPORTED,
                message="This operation was excluded from the normalized IR.",
            ))
    global_review = defaults_review or any(issue.task_id is None and issue.code not in NONBLOCKING_ISSUES for issue in ir.issues)

    for task in ir.tasks:
        plan = TaskScript(datasets)
        task_assessments = []
        task_status = MappingStatus.SUPPORTED
        script = None
        for operation in task.operations:
            try:
                notes = plan.emit(operation)
                assessment = MappingStatus.WARNING if notes else MappingStatus.SUPPORTED
                message = " ".join(notes) if notes else None
            except MappingError as exc:
                message, assessment = str(exc), exc.status
            if message:
                warn("operation_mapping", message, task.id, operation.id)
            task_assessments.append(OperationMapping(
                task_id=task.id, operation_id=operation.id, operation=operation.kind,
                status=assessment, message=message,
            ))

        if global_review or any(issue.task_id == task.id and issue.code not in NONBLOCKING_ISSUES for issue in ir.issues):
            task_status = MappingStatus.REVIEW
        if task.execution.kind == "opaque" or any(item.status == MappingStatus.UNSUPPORTED for item in task_assessments) or any(
            issue.task_id == task.id and issue.code == "unsupported_operation" for issue in ir.issues
        ):
            task_status = MappingStatus.UNSUPPORTED
        elif any(item.status == MappingStatus.REVIEW for item in task_assessments):
            task_status = MappingStatus.REVIEW
        options = task.execution.source_arguments
        declared = task.execution.source_options or options
        overrides = declared.keywords
        effective = {**defaults, **overrides}
        retries = task.execution.retry_limit
        timeout = None
        try:
            if "trigger_rule" in effective and literal(effective["trigger_rule"]) != "all_success":
                raise MappingError("The source trigger rule needs manual translation.")
            if "depends_on_past" in overrides or "wait_for_downstream" in overrides:
                raise MappingError("Source cross-run dependencies need manual translation.")
            if timeout_expression := effective.get("execution_timeout"):
                timeout = timeout_seconds(timeout_expression)
                warn("timeout_review", "The literal timeout was mapped to seconds. Review target timeout behavior.", task.id)
            if "queue" in effective or "priority_weight" in effective:
                warn("execution_settings_review", "Source queue and priority have no direct serverless setting.", task.id)
            if retries is None and "retries" in effective:
                value = literal(effective["retries"])
                if type(value) is not int or value < 0:
                    raise MappingError("The retry limit requires manual translation.")
                retries = value
            if options.unpacked or declared.unpacked:
                raise MappingError("Expanded task settings need manual translation.")
            if task.execution.kind == "transform":
                # SparkSubmit options with runtime semantics need an explicit target policy.
                if task.execution.source_operator == "SparkSubmitOperator":
                    review = set(overrides) - COMMON_TASK_OPTIONS - {"application", "application_args"}
                    if review or ("application_args" in overrides and literal(overrides["application_args"])):
                        raise MappingError("SparkSubmit arguments or runtime configuration need manual translation.")
                else:
                    if task.execution.source_operator == "@task" and (options.positional or options.keywords):
                        raise MappingError("TaskFlow arguments and XCom inputs require an explicit target binding.")
                    if set(overrides) - COMMON_TASK_OPTIONS - {"python_callable"}:
                        raise MappingError("Airflow callable configuration needs manual translation.")
                if not task.operations or not any(line for line in plan.lines):
                    raise MappingError("The task has no statically mapped transformation body.")
                if not any(item.operation.startswith("write_") or item.operation == "action" for item in task_assessments):
                    warn("no_terminal_action", "The source has no observed action or persisted output. Spark may leave its transformations unevaluated.", task.id)
                script = plan.script()
            elif task.execution.kind == "command":
                command = literal(options.keywords.get("bash_command", "None"))
                if not isinstance(command, str):
                    raise MappingError("The shell command is unresolved.")
                if set(overrides) - COMMON_TASK_OPTIONS - {"bash_command"}:
                    raise MappingError("Shell context and output options need manual translation.")
                script = bash_script(command)
                warn("command_context", "The command equivalent runs in the target Python context without Airflow output handling.", task.id)
            elif task.execution.kind == "control":
                if set(overrides) - COMMON_TASK_OPTIONS:
                    raise MappingError("Control-task settings need manual translation.")
                script = "pass\n"
        except MappingError as exc:
            if task_status != MappingStatus.UNSUPPORTED:
                task_status = exc.status
            warn("task_mapping", str(exc), task.id)
        if task_status == MappingStatus.SUPPORTED and any(warning.task_id == task.id for warning in warnings):
            task_status = MappingStatus.WARNING
        status[task.id] = task_status
        migrated = task_status in {MappingStatus.SUPPORTED, MappingStatus.WARNING} and script is not None
        if not migrated:
            warn("manual_task_placeholder", "The task is a blocking placeholder. Its dependency links were retained.", task.id)
        mappings.extend(
            item.model_copy(update={"emitted": migrated and item.status in {MappingStatus.SUPPORTED, MappingStatus.WARNING}})
            for item in task_assessments
        )
        file = f"tasks/{keys[task.id]}.py"
        scripts[file] = script if migrated else MANUAL_SCRIPT
        specs.append(JobTask(
            task_key=keys[task.id], depends_on=[TaskDependency(task_key=value) for value in parents[task.id]],
            spark_python_task=PythonTask(
                python_file=f"{prefix}/{file}", parameters=plan.task_parameters() if migrated else [],
            ),
            max_retries=retries if migrated else 0,
            timeout_seconds=timeout if migrated else None,
        ))

    configuration = DatabricksJob(name=ir.pipeline.id, tasks=specs, schedule=schedule)
    graph = {(edge.task_key, task.task_key) for task in configuration.tasks for edge in task.depends_on}
    expected = {(keys[edge.upstream], keys[edge.downstream]) for edge in ir.dependencies}
    migrated_count = sum(value in {MappingStatus.SUPPORTED, MappingStatus.WARNING} for value in status.values())
    return MigrationPackage(configuration, scripts, MigrationSummary(
        total_tasks=len(ir.tasks), migrated_tasks=migrated_count,
        unsupported_tasks=sum(value == MappingStatus.UNSUPPORTED for value in status.values()),
        manual_review_tasks=sum(value == MappingStatus.REVIEW for value in status.values()),
        warnings=warnings, operations=mappings, task_keys=keys, dependencies_preserved=graph == expected,
        task_statuses=status,
        dependency_count=len(expected),
        estimated_completeness=round(100 * migrated_count / len(ir.tasks), 2),
        generated_files=["job.json", "summary.json", *scripts, "bundle.zip"],
    ))
