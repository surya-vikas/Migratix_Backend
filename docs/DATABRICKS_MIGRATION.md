# Databricks migration packages

The migration service consumes a validated workflow IR and generates a Databricks Jobs API 2.2 create-job payload. The payload uses workspace Python script tasks and the pinned serverless environment version 4. The API generates files only. [Create a new job](https://docs.databricks.com/api/jobs/v2/create-job) · [Python script tasks](https://docs.databricks.com/aws/en/jobs/tasks/python-script) · [Serverless environment 4](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/four)

## Package layout

Each generation creates a new directory under `data/generated/migrations/<job-id>/`.

| File | Purpose |
| --- | --- |
| `job.json` | Jobs API create payload with task paths, graph, data-location parameters, retry settings, timeouts, and eligible paused schedules |
| `tasks/*.py` | Generated PySpark, control steps, or blocking manual-review placeholders |
| `summary.json` | Task and operation classifications, warnings, task-key mappings, artifact names, and estimated completeness |
| `bundle.zip` | Archive of the payload, scripts, and report |

The `python_file` values describe the expected workspace placement under `/Workspace/Shared/etl-migrations/<job-id>/tasks/`. Review or change them for your workspace. Dataset locations are passed as JSON-encoded Python script parameters. The generated code preserves the declared write mode, so confirm destinations and permissions before running it. Relative and local source paths are preserved in the payload and flagged for review.

## Mapping behavior

- CSV and JSON reads, Parquet and Delta path writes, ordered reader/writer settings, selection, filters, expressions, column changes, joins, grouping, aggregation, sorting, null handling, casts, and supported Spark actions map through the IR. Source names are resolved to IR values before generating Python.
- Operation decisions use **supported**, **supported with warning**, **requires manual review**, and **unsupported**. A task with a blocking mapping retains its original dependency links and receives a placeholder that raises on invocation. The completeness estimate is the percentage of source tasks for which the service emitted a mapped script, including scripts with advisory warnings.
- Supported Airflow control tasks produce no-op scripts. A small literal shell subset maps to Python, with a warning about the execution context. Spark actions retain their operation, and callable return values stay within the task. Airflow callable arguments and XCom transfers require explicit target bindings.
- The generator maps eligible UTC schedules to paused Quartz schedules. Other schedules, backfills, source queues, and Spark session settings require review. It excludes credential-bearing options, signed or credential-bearing storage URIs, and recognizable secrets. Runtime credentials belong in the target workspace.

## API

| Method and path | Behavior |
| --- | --- |
| `POST /api/v1/migration-jobs` | Generate a package from a parsed pipeline. Body is `{"pipeline_id":"<uuid>"}`. |
| `GET /api/v1/migration-jobs/{id}` | Retrieve generation status and its summary |
| `GET /api/v1/migration-jobs/{id}/configuration` | Retrieve the Jobs API payload |
| `GET /api/v1/migration-jobs/{id}/artifacts` | Download the ZIP |
| `GET /api/v1/migration-jobs/{id}/warnings` | Retrieve generation warnings |

A succeeded job means package generation completed. The summary records whether individual tasks require manual work. The existing migration history list includes generated jobs.
