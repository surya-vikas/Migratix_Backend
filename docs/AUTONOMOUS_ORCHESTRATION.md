# Autonomous migration orchestration

In the dashboard, open **Automation** and start a run. The registered regional sales example runs through source analysis, IR generation and validation, target packaging, local Spark execution, verification, and reporting. The executor and comparator are the Phase 5 worker. The execution stage records whether the worker ran successfully, and the verification stage records its comparison result.

Supplying an uploaded pipeline ID runs static analysis and target generation up to the supported mapping boundary. The report records the execution gate and links to any generated artifacts. Local Spark execution is restricted to the pinned regional sales source and generated packages whose configuration and scripts match the registered candidate. The worker uses controlled inputs, isolated directories, and a bounded invocation with an allowlist of inherited runtime settings.

## Confidence formula

For each generated attempt, the raw score is the sum of weight times observed fraction, rounded to two decimals. If a count-based denominator is zero, that factor earns zero points.

| Factor | Weight | Observed fraction |
| --- | ---: | --- |
| Supported operations | 30 | Count of supported operations and operations supported with warnings divided by assessed operations |
| Dependency preservation | 20 | 1 when target dependency preservation was established, 0 otherwise |
| Transformation mapping | 20 | Total quality credit divided by assessed operations. An emitted supported mapping earns 1, an emitted supported mapping with warnings earns 0.75, and all others earn 0 |
| Verification | 25 | 1 for equivalent on the tested input, 0.25 for inconclusive, 0 for mismatch, execution failure, or missing evidence |
| Unsupported behavior | 5 | Fraction of tasks without a blocking unsupported or manual-review mapping |

An observed mismatch caps the score at 49. A result without successful eligible verification evidence is capped at 59. The report includes the applicable cap when it changes the score. The score summarizes migration evidence. A successful comparison establishes equivalence for the tested input under the existing verification rules.

## Recommendations, attempts, and approval

- Mismatch categories generate deterministic review suggestions for the affected outputs. Automatic correction is available for registered fault rehearsals when an observed mismatch matches the known mutation. The correction restores the corresponding source mapping, validates its IR, and runs the corrected candidate on the original controlled input.
- `ETL_ORCHESTRATION_RETRY_LIMIT` defaults to 1 and accepts 0–3. A run can override it with `retry_limit`. This is the number of additional attempts allowed. The current rules have one distinct automatic correction per rehearsal. Every attempted candidate has its own record, and generated packages retain distinct IDs and directories.
- A rehearsal fault masked by the input yields an inconclusive run and a suggestion to improve test coverage. Blocked mappings or a verified mismatch without a successful retry require review. An execution failure leaves the saved attempt and any generated package available.
- The first eligible verified candidate can become active locally. When a previously verified regional sales package is available, it becomes the incumbent and a new verified candidate waits for approval. The approval request names the expected incumbent. A concurrent change returns HTTP 409 and requires review of the refreshed incumbent. Approval changes the local SQLite pointer and retains both packages.
- The local API admits one orchestration at a time in its process. Stale interrupted runs are marked failed after 30 minutes without a progress update.

## API

| Request | Result |
| --- | --- |
| `POST /api/v1/orchestrations` | Enqueue a run and return HTTP 202 with its ID |
| `GET /api/v1/orchestrations` | List recent runs |
| `GET /api/v1/orchestrations/{id}` | Read status, stages, attempts, recommendations, and approval |
| `GET /api/v1/orchestrations/{id}/report` | Download the JSON audit report |
| `GET /api/v1/orchestrations/active/regional_sales` | Read the active local package and its verification evidence |
| `POST /api/v1/orchestrations/{id}/approve` | Approve replacement using `expected_active_migration_id` |

Example start payload for a two-attempt aggregation rehearsal:

```json
{"dataset":"edge","exercise_fault":"aggregation","retry_limit":1}
```

Each attempt includes its generated package and verification IDs when available. Use the existing migration and verification APIs to retrieve the package and detailed output differences.
