# Source pipeline analysis

FastAPI initializes the SQLite repositories and local artifact directories at startup. The dashboard reads workspace status and example metadata from the API. Its overview and demonstration verification results explicitly use sample data. Migration history defaults to persisted jobs, which this phase leaves empty.

## Source bundle

Upload one UTF-8 Python DAG and up to four optional UTF-8 Python scripts. The limits are 256 KiB per file and 1 MiB of source bytes per bundle. Names must be plain, distinct `.py` filenames. The API stores original bytes under `data/uploads/<uuid>/` with server-chosen filenames. SQLite stores the original names, timestamps, and parsed JSON. An optional `ETL_DATA_DIR` override changes both paths together.

Source analysis uses Python's AST. The API has no path that imports uploaded modules, starts an Airflow worker, executes shell commands, opens referenced datasets, or runs Spark. It resolves a relative SparkSubmit path to the matching uploaded basename. Python callables can reference direct local functions or matching supplied sidecar modules. It does not discover source files from the host filesystem or network.

## Supported syntax

| Feature | Static subset |
| --- | --- |
| DAG metadata | One direct `DAG(...)` or `@dag` definition with a static identifier. Reports schedule, description, tags, catchup, and start date expression when available. |
| Operators | PythonOperator, SparkSubmitOperator, EmptyOperator, direct TaskFlow `@task`, and BashOperator with literal `true`, `pwd`, or `echo` followed by simple unquoted words. |
| Dependencies | Forward and reverse shifts, chains, fan-out, fan-in, and simple direct TaskFlow argument references. |
| Groups | `with TaskGroup(...)` with static IDs and default prefix/collision behavior. Group links resolve to member roots or leaves. |
| Spark I/O | CSV and JSON reads, Parquet writes, Delta path writes using `format("delta").save(...)`, and literal format/path options. Unresolved path expressions remain visible in the result. |
| Spark expressions | select, filter/where, withColumn, drop, join, grouping and aggregates, orderBy, cast, and common null operations. The JSON records the normalized expression, arguments, filename, and source line. |

Branches, loops, runtime-generated IDs, dynamic schedules, missing sidecars, and other unresolved constructs produce diagnostics. A cyclic dependency graph retains its observed links and cycle path and provides an empty execution order. `valid` means the recognized graph has no parser errors. `complete` means analysis emitted no errors or warnings. A partial report can still contain a valid observed subgraph. Parser success does not imply Airflow runtime compatibility or semantic equivalence.

The JSON contract includes the DAG metadata, tasks, data locations, transformation operations, typed diagnostics, topological order, execution stages, and Mermaid graph text. The browser draws stages and each task's upstream links. It also displays transformations and diagnostics and can export the structured analysis.

## API

| Method and path | Behavior |
| --- | --- |
| `POST /api/v1/pipelines` | Multipart upload with one `dag` file and repeatable `scripts` fields |
| `POST /api/v1/pipelines/{id}/parse` | Parse a saved bundle and persist the analysis |
| `GET /api/v1/pipelines/{id}` | Retrieve a bundle and its analysis when available |
| `GET /api/v1/pipelines/{id}/graph` | Retrieve nodes, dependencies, stages, cycle, and Mermaid text |
| `GET /api/v1/pipelines/{id}/warnings` | Retrieve parser warnings and errors |
| `GET /api/v1/pipelines/{id}/ir` | Retrieve the validated workflow IR for an analyzed source |
| `GET /api/v1/pipelines` | List the 30 most recently uploaded bundles |
| `POST /api/v1/examples/{example_id}/analyze` | Save and parse a bundled example |

Malformed or unsupported uploads receive structured HTTP errors. An unparsed bundle returns 409 for graph and diagnostic requests. Structurally invalid but syntactically valid DAGs produce a persisted report with errors and can be inspected in the dashboard.

This development API binds to loopback. The development frontend proxies API calls to `127.0.0.1:8000`. Use `ETL_DEV_API_TARGET` for a different development proxy target, `VITE_API_BASE_URL` for a frontend built against a separate API origin, or `ETL_CORS_ORIGINS` on the backend for additional allowed origins. The storage directories are local application state.

## Workflow IR 1.0

The IR identifies a pipeline by its source DAG ID and a task by its fully qualified task ID. Operation IDs use the task ID and the observed script and operation positions. Dataset and expression ports reference stable IDs derived from those positions. Analyzing the same source produces the same IDs across uploads. Moving an operation can change its positional ID.

The task graph records orchestration edges. A separate set of typed ports records statically observed data flow within transformations, including both inputs of a join. Reads consume external datasets and emit intermediate datasets. Writes consume intermediate datasets and emit external destinations. Grouping emits a grouped dataset for the aggregation step. Column casts and scalar null operations emit expressions. Task execution records known retry limits, priority, queue, and the original timeout expression when present.

Operation names are normalized across supported variants. The original call and argument text are preserved, with newline normalization for the source span. A source reference records the filename, one-based lines, and zero-based UTF-8 byte columns. Type validation covers known scalar cast targets, simple literal field declarations, operation input counts, dataset kinds and formats, and producer ordering. Dynamic types and missing lineage stay explicit. The parser does not infer lineage across tasks from matching filenames.

The endpoint returns 409 for an unparsed source and 422 when a valid IR cannot be constructed, including a dependency cycle. Older saved analyses are enriched from their stored source files when the IR is requested. Their saved Phase 2 analysis remains available through the original endpoints. The IR JSON is validated on deserialization with `WorkflowIR.model_validate_json` and contains no target-platform execution configuration. Delta output describes the observed destination and format. Running the transformation requires a compatible runtime.

## Verification

From the activated WSL development environment, run:

```bash
python -m pytest -q backend/tests tools/phase0/check_python.py
python -m pip check
```

From the project root in Windows PowerShell, run:

```powershell
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend run format:check
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
```
