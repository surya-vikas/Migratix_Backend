# Semantic equivalence verification

The runner starts a local PySpark worker, materializes controlled CSV and JSON inputs, runs the registered regional sales source script, and executes the corresponding Phase 4-generated Python tasks in dependency order. Both sides read the same input bytes and write to separate temporary destinations. Input hashes are recorded for reproducibility. The worker captures declared schemas at the Parquet write boundary and compares the materialized outputs. Each report contains bounded mismatch samples, directional row counts, and the source and target operation traces.

The regional sales source script is a pinned repository fixture. The local runner exercises its data-producing PySpark script directly and follows the generated dependency graph on the target side. Airflow scheduling, Databricks compute, and other orchestrator behavior remain outside this experiment. A saved migration is executable through this runner only when its configuration and scripts match the registered workflow byte for byte after configuration parsing. The runner executes the corresponding freshly generated scripts in a controlled workspace. Arbitrary uploads and edited packages remain available for static analysis.

## Comparison rules

| Dimension | Rule |
| --- | --- |
| Output sets | Compare by declared output name. Missing or unexpected outputs are differences. |
| Schema | Compare column names, column order, and declared Spark data types, including decimal precision and scale. Check logical nullability by default and compare physical read-back schemas too. |
| Unordered rows | Compare full row multisets. A row with two occurrences differs from the same row with one occurrence. Row counts are reported independently. |
| Ordered rows | Require a position column with unique, contiguous integers starting at zero on each side. Equal multisets are compared by actual positions. Missing or invalid position evidence yields an inconclusive result when the values otherwise agree. Parquet scan order is outside the regional sales output contract. |
| Nulls | Null equals null for multiset matching. Null counts are reported by column, and a moved null is found by comparing complete rows. |
| Floating point | Finite values compare exactly, with signed zero treated as equal. All NaNs compare equal, and infinities compare by sign. The engine does not apply a tolerance. |
| Decimals | Values and declared precision and scale are exact. No rounding is applied during comparison. Decimal samples are emitted as strings to preserve precision. |
| Timestamps | Timestamps with time zone semantics are compared as microseconds since the UTC epoch. Timestamp-without-time-zone values compare as local wall-clock values and are a distinct type. UTC is used in the local runner. |
| Other values | Boolean, integral, date, binary, and binary-collated string values compare exactly. Complex nested or unsupported types, ambiguous names, and unmaterialized streams yield inconclusive value comparisons unless a separate difference already establishes a mismatch. |

The exact path collects small, materialized outputs up to the configured row bound and counts canonical rows. It retains only the requested highest-ranked mismatch samples. The partitioned path tags the source and target rows, groups on the complete row, and lets Spark aggregate partial counts before the shuffle. Spark may hash rows to route them, but comparisons use the full values inside the groups. The comparator caps partitions used for downstream mismatch processing and collects only aggregate counts and bounded samples. Very wide or skewed records can still increase shuffle costs.

## Running an experiment

From **Verification results**, choose **Run comparison** for one dataset and candidate or **Run fault suite** for the registered 10-case benchmark. To verify an existing package, open **Verify regional sales** on its migration panel or supply its job ID on the verification page. Results remain scoped to the registered inputs. A single successful comparison does not establish equivalence for all inputs.

The edge dataset includes fractional values, duplicates, nulls, excluded statuses, and an unmatched join key. The seven mutations change a filter operator, remove a filter, change a join predicate, change a sum to a max, change a floating cast to a scaled decimal cast, remove an output column, or change null filling. The nominal dataset contains only completed records. Its missing-filter run demonstrates a fault masked by insufficient input coverage.

The experimental confusion matrix treats an injected mutation as a positive case and a reported mismatch as detection. Accuracy is `(TP + TN) / decided cases`, recall is `TP / (TP + FN)`, and precision is `TP / (TP + FP)`. Inconclusive and execution-failed cases are excluded from those denominators and shown separately through the decided count. The report also counts how many outcomes matched the independently specified expectation for each concrete fixture.

The local Spark 4.1.1 benchmark matched **10 of 10 fixture expectations**. Both generated baselines were equivalent for their tested inputs. All seven faults were detected on the edge fixture. The nominal fixture masked the missing filter, yielding 7 true positives, 2 true negatives, 0 false positives, and 1 false negative for mutation detection. Accuracy was 90%, recall 87.5%, and precision 100% for this small suite.

## Reporting API

| Method and path | Behavior |
| --- | --- |
| `POST /api/v1/verifications` | Run a registered case or suite and save the returned report. For example, send `{"mode":"case","dataset":"edge","fault":"aggregation"}` or `{"mode":"suite"}`. |
| `GET /api/v1/verifications` | List the 30 newest completed reports |
| `GET /api/v1/verifications/{id}` | Open the report with comparison rules and mismatch details |
| `GET /api/v1/verifications/{id}/report` | Download report JSON |

The outcomes are **Equivalent for tested input**, **Not equivalent**, **Inconclusive**, and **Execution failed**. Reports are saved in `data/reports/verifications/<id>/report.json`. The local server runs one verification worker at a time. A suite typically takes longer than a single case, and the request remains open while the worker runs.
