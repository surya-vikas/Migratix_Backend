# Research evaluation

The IR-based approach generated unblocked packages for seven of eight benchmark DAGs per trial. The direct baseline generated five. Both methods executed five clean materialized workloads per trial, with four workloads in common. Each method matched the reference output on every paired case. The benchmark was run twice on the same software and fixtures.

## Experimental setup

The evaluation includes hand-labeled synthetic workloads, two adaptations of Apache Spark's public SQL example, an unsupported deduplication operation, and seven injected faults in regional sales. The direct baseline statically maps flat SparkSubmit DAGs and copies their PySpark scripts. The proposed approach normalizes workflows into a typed IR, generates target tasks, and verifies materialized outputs. A separate row-multiset and schema oracle evaluates both methods. Details about data provenance, supported subsets, metrics, and repetition are in the [benchmark methodology](../benchmark/README.md).

The application and benchmark were tested on Ubuntu WSL with Python 3.14.4, Java 17, Apache Airflow 3.4.0, and PySpark 4.1.1. The experiments executed locally with one Spark worker thread, UTC, case-sensitive SQL, and four shuffle partitions. The comparison used the exact strategy and the Jobs configuration was checked against the project's Jobs API 2.2 schema. The [environment record](../benchmark/results/reference/environment.json) gives exact settings and SHA-256 values. The [installed Python versions](../benchmark/results/reference/installed-python.txt) capture the full package set.

## Migration and output results

| Metric across two trials | Direct baseline | IR with verification |
| --- | ---: | ---: |
| Unblocked package generation | 10/16 (62.5%) | 14/16 (87.5%) |
| Source operation instances carried into emitted tasks | 50/100 (50%) | 92/100 (92%) |
| Clean primary cases with materialized execution, over all planned DAGs | 10/16 (62.5%) | 10/16 (62.5%) |
| Offline equivalence on each method's clean primary executions | 10/10 | 10/10 |
| Offline equivalence on shared clean executions | 8/8 | 8/8 |

The additional IR packages include regional sales and two TaskFlow originals. The original TaskFlow examples collect rows locally, but their Airflow return values do not have a migrated XCom contract. The benchmark exercised related transformations using separately materialized variants. The direct baseline also ran the deduplication case by copying the original PySpark operation. The IR mapped it to an unsupported placeholder. These cases account for the difference between static package coverage and materialized execution coverage.

![Migration coverage and paired output agreement](../benchmark/results/reference/benchmark.png)

## Semantic error detection

The injected cases changed a filter operator, removed a filter, changed a join condition, changed an aggregation, changed a cast, removed a column, or changed null filling. The verifier found every edge-input difference in both trials. When the original input contained only completed orders, the missing filter produced the same materialized rows.

| Ground truth | TP | FP | TN | FN | Precision | Recall | False positive rate | False negative rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Whether a mutation was injected | 14 | 0 | 4 | 2 | 100% | 87.5% | 0% | 12.5% |
| Whether the offline oracle observed an output difference | 14 | 0 | 6 | 0 | 100% | 100% | 0% | 0% |

The direct baseline produces no semantic verdict, so detector precision and recall are unavailable for it. Across all 38 local executions, including the baseline and clean and faulty IR cases, there were no execution errors. The confusion matrices represent the 20 regional sales detector trials. They include four clean controls and the repeated masked fault.

![Confusion matrices for injected mutations and observable differences](../benchmark/results/reference/detection.png)

## Timing and reproducibility

Migration timing includes checked ZIP generation. Target execution timing covers local tasks through output materialization and opening the Parquet result. Production verification timing is measured separately after the offline oracle reads the output.

| Median duration | Direct baseline | IR with verification |
| --- | ---: | ---: |
| Package migration on shared cases | 86.1 ms | 90.5 ms |
| Target execution on shared cases | 343.2 ms | 348.2 ms |
| Verification on IR clean primary cases | Unavailable | 457.4 ms |

The [generated tables](../benchmark/results/reference/TABLES.md) also give the minima, maxima, and sample counts.

The observations were repeated in one machine and JVM. They support descriptive local measurements. Overlapping timing ranges and the small workload inventory limit performance conclusions. Spark startup, application overhead, cluster provisioning, and cloud I/O differ from the measured work.

## Final validation

- The backend and environment suite passed 135 tests, including a real Spark test that uploads a DAG, parses it, retrieves the IR, generates a package, executes source and target, checks output equivalence, and downloads the migration report. [Backend test output](../benchmark/results/reference/backend-tests.txt)
- All five frontend tests passed. Lint, TypeScript and Vite build, and formatting checks passed. [Frontend test output](../benchmark/results/reference/frontend-tests.txt)
- A separate HTTP demonstration started both services and loaded the dashboard entry point. The regional sales upload passed through parsing, IR retrieval, package export, local Spark execution, verification, and report download. Each side produced three matching rows on the tested input. [Live demonstration record](../benchmark/results/reference/live-demo.json)
- The release audit matched 42 ZIPs to the raw hashes, validated 200 archive members, and found zero credential indicators in the scanned content. [Release audit](../benchmark/results/reference/release-audit.json)

## Limitations and validity

- Local PySpark comparison measures output behavior on specific inputs. Airflow orchestration and XCom behavior, Databricks serverless execution, scheduling, access control, retries under distributed failures, and cloud I/O semantics require separate evaluation.
- The workloads are small. Two public adaptations share a source dataset. The experiments do not estimate accuracy or performance for a representative population of real pipelines.
- The exact multiset path was used here. The partitioned path is covered by backend tests. This evaluation does not measure its throughput or behavior under large skewed data.
- The mutation study centers on one pipeline and one set of controlled edge cases. The masked fault shows that a successful comparison can coexist with an incorrect transformation.
- Coverage depends on the assessed AST and operation subset. The comparison is against this specified direct baseline. No comparison to a third-party migration tool was run.

## Future work

Add registered workloads with explicit XCom and ordered-output contracts. Evaluate typed Delta outputs and the partitioned comparator on larger, skewed datasets. Use fresh worker processes, randomized run order, more repetitions, and independent public workloads for timing. Validate the Jobs artifacts on an explicitly authorized Databricks workspace and add external baselines with matched feature support.

## Evidence and reproduction

The [first raw trial](../benchmark/results/reference/trial-1/raw.json) and [second raw trial](../benchmark/results/reference/trial-2/raw.json) include input hashes, generated package references, rows, mismatches, and durations. The [migration CSV](../benchmark/results/reference/migrations.csv), [comparison CSV](../benchmark/results/reference/comparisons.csv), and [summary JSON](../benchmark/results/reference/summary.json) are regenerated from that evidence. See the [reproduction commands](../benchmark/README.md#reproduce), the [architecture diagram](ARCHITECTURE.md), and the [final project report outline](PROJECT_REPORT_OUTLINE.md).
