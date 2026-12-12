# Phase 8 benchmark methodology

## Pipeline and dataset provenance

| Case | Origin and coverage |
| --- | --- |
| Original daily orders | Existing synthetic TaskFlow example with inline rows, filtering, sorting, and aggregation. The public application uses its static package; its returned row list is an Airflow XCom contract. |
| Original customer snapshot | Existing synthetic TaskFlow example with inline rows, a join, and a filter. Its returned row list is also an XCom contract. |
| Regional sales | Existing synthetic Airflow task-group fixture and sidecar. The edge and nominal inputs are defined in [fixtures.py](../backend/app/verification/fixtures.py). They exercise CSV and JSON input, joins, aggregation, casting, duplicates, and null handling. |
| Daily orders Parquet | Project-authored materializing variant. The synthetic CSV distinguishes completed from excluded orders and includes a missing amount and a duplicate. |
| Customer snapshot Parquet | Project-authored materializing variant with a dependency diamond. The synthetic JSON includes an unmatched key, a null region, and a duplicate join match. |
| Public adult filter | PySpark SQL example adapted into an Airflow SparkSubmit task and Parquet output. Spark's `age > 21` example yields one row on the upstream `people.json`. |
| Public age increment | Another adaptation from the same upstream example and dataset. It preserves the missing age while incrementing known ages. |
| Unsupported deduplication | Project-authored case exercising Spark `dropDuplicates`. The duplicates agree on their values, so either identical representative produces the expected output. This operation is outside the IR's mapping subset. |

The two public adaptations are based on Apache Spark v4.1.1. The upstream dataset is bundled with the applicable [Apache License 2.0](APACHE-LICENSE-2.0.txt) and [attribution](NOTICE.txt). The adaptations add Airflow wrappers and Parquet sinks and express the cited filter and projection using PySpark columns. [Upstream example](https://github.com/apache/spark/blob/v4.1.1/examples/src/main/python/sql/basic.py) · [Upstream data](https://github.com/apache/spark/blob/v4.1.1/examples/src/main/resources/people.json) · [Upstream notice](https://github.com/apache/spark/blob/v4.1.1/NOTICE)

The [fixture registry](registry.py) defines the static operation inventory, expected dependency edges, and hand-calculated output rows. The run checks the [fixture hashes](fixture-sha256.json) before execution and records the SHA-256 of the actual CSV and JSON inputs used in each comparison. Source hashes normalize line endings. The main workload evaluates all eight DAGs statically. The two original TaskFlow examples generate local Spark actions, but their XCom contracts do not have target materializations and receive no runtime equivalence claim. Their materializing variants are included in the execution comparison.

## Methods

**Direct baseline.** The translator walks a flat, literal, unscheduled `with DAG` block with one bundled `SparkSubmitOperator`, optional `EmptyOperator` tasks, and simple `>>` edges, including task lists. It emits Jobs 2.2 JSON and copies the PySpark sidecar verbatim. It supports the deduplication source by passthrough. Its contract excludes TaskFlow and XCom, task groups, shell tasks, schedules, dynamic constructs, expression normalization, I/O parameter generation, and built-in semantic verification. The benchmark binds its relative I/O paths to the declared local fixtures. This is a specific internal baseline.

**IR method.** The standard AST analyzer feeds the typed IR, which is serialized and validated before the deterministic Jobs generator runs. Generated tasks execute in graph order under local Spark. The semantic verifier compares logical and materialized schemas and full unordered row multiplicities. Blocking operations produce auditable placeholders and count as unsuccessful package generation. The application comparator and the benchmark runner share the same production modules. The benchmark runner has an expanded checked-in allowlist for the research fixtures only.

**Offline oracle.** The runner first checks source rows against the independent golden rows. It then compares materialized target rows as Python tuple multisets and checks logical and physical schema equality, independently of the production comparator. The oracle evaluates outputs from both methods, including the direct baseline which supplies no semantic verdict. This oracle is scoped to the scalar, finite, small datasets in this benchmark.

## Metrics and protocol

- **Migration success** is the number of packages with no blocked tasks and all expected edges preserved divided by the eight planned DAGs per trial. The runtime completion row reports materialized primary cases that ran across the same denominator. The two TaskFlow return cases are listed separately as unavailable for output verification.
- **Operation coverage** counts operation instances carried into emitted runnable task scripts over the curated source inventory. The same denominator is used for both methods. Baseline coverage represents copied operations. IR coverage represents emitted mappings, including mapped warnings. Builder settings and control tasks are excluded. Embedded casts are counted as separate operations, and terminal actions are counted.
- **Equivalence** is the fraction of clean executed primary cases whose output passes the offline oracle. The paired comparison includes only cases both methods executed. The extra nominal regional test is reserved for the detection experiment.
- **Detection** labels each injected mutation as positive, including the nominal missing-filter case whose input masks the change. A second confusion matrix labels observable differences according to the offline oracle. Precision is TP/(TP+FP), recall is TP/(TP+FN), FPR is FP/(FP+TN), and FNR is FN/(FN+TP). Undecided outcomes are tracked separately. A method without a built-in verdict has no detector metrics.
- **Migration time** measures source reading, translation, ZIP creation, schema validation of the generated configuration, and artifact checks together. Paired timings use the same executable pipelines for each method.
- **Execution time** measures target task execution through materialization and opening the Parquet output. Source preparation and execution, Spark startup, the independent oracle, and the production comparator are recorded separately. The oracle reads the small output before production verification. The timings are warm local measurements with order effects.

The reference run uses two sequential trials with separate Spark contexts, isolated scratch directories, and reversed method order in the second trial. Both trials share the Python process and JVM. The eight fault runs per trial are seven edge-fixture perturbations and one repeat of the missing-filter variant on nominal data. The two clean regional runs per trial serve as negative controls. Rates aggregate repeated observations for reproducibility. The trials do not represent independent workloads for statistical inference.

## Reproduce

From the activated Ubuntu WSL virtual environment:

```bash
source tools/phase0/activate.sh
python -m pip install --constraint benchmark/results/reference/installed-python.txt -r benchmark/requirements.txt
export SPARK_LOCAL_IP=127.0.0.1
python -m benchmark.run --out benchmark/results/reproduction --repeats 2
python -m benchmark.summarize benchmark/results/reproduction
python -m tools.phase8.check_release benchmark/results/reproduction
```

Choose a new output directory for each rerun. `environment.json` captures software versions, Spark settings, and source and fixture hashes. Each trial contains raw JSON and ZIP packages. The summarizer produces two CSV files, a JSON summary, Markdown tables, and two PNG charts. Run-to-run timing variation is expected. The release checker verifies repeated output records, archive integrity and content, and the published summary.
