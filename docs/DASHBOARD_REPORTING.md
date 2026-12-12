# Dashboard and migration reporting

The dashboard reads the local workspace database and saved comparison reports.

## Overview metrics

| Metric | Definition |
| --- | --- |
| Total pipelines | Saved source bundles, including copies of bundled examples that were analyzed or uploaded |
| Total migration jobs | All recorded jobs, including orchestration attempts |
| Successful migrations | Generated packages with complete task mappings and preserved dependencies |
| Failed migrations | Jobs whose package generation failed |
| Verification success rate | Jobs equivalent on the tested inputs divided by jobs with a linked comparison outcome. Inconclusive comparisons and execution failures are included in the denominator. The dashboard shows a dash when there are no linked results. |

History displays generation and verification independently. A generated package with blocking mappings is marked **Needs mapping review**. Each job uses its latest linked comparison by timestamp. Standalone baselines, fault suites, and results without a matching migration job are excluded from the overview rate.

## Report contents

Open a migration ID in **Migration history**, or choose a recent migration from **Reports**. The consolidated JSON contains source metadata and diagnostics, the migration summary and operation mappings, references to configuration and ZIP contents, local execution evidence, the latest saved semantic comparison, recorded errors, confidence factors, and recommendations. Reports link to the orchestration attempt when one exists. A report is available after generation, and its verification section is populated after a comparison is saved.

Only the pinned regional sales source and recognized generated candidate are eligible for local execution. An upload of the unchanged bundled source is eligible. Equivalence applies to the recorded controlled inputs and comparison rules.

| Endpoint | Result |
| --- | --- |
| `GET /api/v1/overview` | Live metrics and recent job records |
| `GET /api/v1/migration-jobs` | Paginated history with the latest linked verification status |
| `GET /api/v1/migration-jobs/{id}/report` | Consolidated migration report |
| `GET /api/v1/migration-jobs/{id}/report/download` | The same report as a JSON attachment |

Run the reporting checks from the activated Ubuntu environment with `python -m pytest -q backend/tests/test_reporting.py`. The end-to-end case uploads the registered source, parses the DAG and IR, generates the Databricks package, executes the controlled local Spark comparison, and checks the downloaded report against the overview and history.
