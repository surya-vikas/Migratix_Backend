# API reference

The running API publishes Swagger UI at `http://127.0.0.1:8000/docs` and the OpenAPI document at `/openapi.json`. Routes in the table use the `/api/v1` prefix except for `/health`.

| Route | Request and response |
| --- | --- |
| `GET /health` | Check SQLite readiness. |
| `GET /status`, `GET /overview` | Project version, platforms, and live workspace metrics. |
| `GET /examples`, `POST /examples/{example_id}/analyze` | List catalog examples or analyze one. |
| `GET /pipelines`, `POST /pipelines` | List saved source bundles or upload multipart `dag` with repeated optional `scripts` file fields. |
| `POST /pipelines/{id}/parse` | Parse the stored source bundle. |
| `GET /pipelines/{id}` and suffixes `/graph`, `/warnings`, `/ir` | Source metadata, graph, diagnostics, and versioned IR. |
| `POST /migration-jobs` | Generate a local package using `{"pipeline_id":"<UUID>"}`. |
| `GET /migration-jobs` | Paginated job history with optional `limit`, `offset`, and `status` filters. |
| `GET /migration-jobs/{id}` and suffixes `/configuration`, `/warnings`, `/artifacts` | Migration metadata, Jobs JSON, mapping warnings, or package ZIP. |
| `GET /migration-jobs/{id}/report` and `/report/download` | Read or download the consolidated JSON report. |
| `POST /verifications` | Run a controlled comparison using a registered `migration_job_id` or a fixture option. Use `{"mode":"suite"}` for the registered fault suite. |
| `GET /verifications`, `GET /verifications/{id}`, `GET /verifications/{id}/report` | List, view, or download comparison evidence. |
| `POST /orchestrations`, `GET /orchestrations` | Queue or list local runs. A queued run returns HTTP 202 with its ID. |
| `GET /orchestrations/{id}` and `/report` | Poll state or download the orchestration audit. |
| `GET /orchestrations/active/regional_sales` | Read the active package and its evidence. |
| `POST /orchestrations/{id}/approve` | Approve replacement with the current `expected_active_migration_id`. A stale incumbent returns HTTP 409. |

Application errors use `{"error":{"code":"…","message":"…","details":[]}}`. The API checks loopback peers and Host headers, and it checks browser origins on API routes before requests reach handlers. The Vite development and preview proxies also require loopback peers. Configure the documented local startup command with forwarded headers disabled. The implementation is for one trusted workstation user and has no per-user authentication.
