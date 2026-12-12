# Phase 10 performance and scalability evaluation

The optimization reduced the median comparison time in all six measured cases. The clearest large-case improvement was the 500,000-row mismatch, which went from **1.345 s to 0.834 s**. All six before-and-after comparisons produced identical complete report digests, including row counts, mismatch counts, samples, and selected strategy.

## Changes

- **Parsing and migration.** The parser reuses validated ASTs by filename and source bytes. Concurrent requests for the same saved upload share one analysis, while other uploads can proceed on separate locks. Analysis is serialized once for storage. Repeated IR requests reuse a bounded cache keyed by the saved analysis JSON and return independent models. Legacy analyses still follow their reinspection path.
- **Verification.** One Spark action retrieves both sides' row counts, null counts, and available ordering evidence. The partitioned path lets Spark combine full-row counts locally before shuffling and caps partitions used for downstream mismatch processing. It still compares full rows and duplicate multiplicities. The exact path keeps only the highest-ranked requested mismatch samples while counting all differences.
- **Execution.** A verification worker builds each trusted fixture variant once per run and reuses the baseline package for source trace evidence. Workspace code and working-directory adjustments remain ordered. Spark can run independent work in the same query when the configured execution slots allow it.

## Measurements

The laptop exposed an Intel Core i7-1360P, 16 logical CPUs, and approximately 7.6 GiB of RAM to Ubuntu WSL2. Both versions used Python 3.14.4, OpenJDK 17.0.21.1, PySpark 4.1.1, SQLite 3.46.1, Pydantic 2.14.2, and FastAPI 0.162.0. The comparison benchmark used Spark `local[2]`, four shuffle partitions, a 512 MiB driver setting, UTC, and case-sensitive SQL. The real API worker used its existing `local[1]` settings. Full environment records and source hashes are saved for [baseline](../benchmark/results/phase10/before.json) and [optimized](../benchmark/results/phase10/after.json) runs.

The benchmark materializes Parquet on local scratch storage at **500**, **50,000**, and **500,000** rows per side. Each dataset contains three columns, repeated keys and full rows, and null amounts. Each size has an independently materialized equal candidate and a candidate that changes every 97th row. Parquet bytes for the source were 8,479, 261,512, and 2,466,920 respectively. The two larger sizes use partitioned comparison. Dataset construction and Spark startup are excluded from the stage comparison timings. Each case has three measured repetitions after one warm-up.

| Local operation | Baseline median | Optimized median | Change |
| --- | ---: | ---: | ---: |
| Upload and parse a distinct source bundle | 4.963 ms | 3.148 ms | 36.6% shorter |
| Request IR for the same parsed source | 0.822 ms | 0.436 ms | 47.0% shorter |
| Generate a new package for the same source | 5.003 ms | 4.417 ms | 11.7% shorter |
| Start a worker, execute both pipelines, compare, and save the report | 19.261 s | 15.435 s | 19.9% shorter |

The first three rows use 11 measured samples after warm-up. The end-to-end row uses two cold workers per version and includes worker startup, source and target execution, comparison, and report persistence. The [complete tables](../benchmark/results/phase10/TABLES.md) include all comparison cases, timings with minima and maxima, and the compressed candidate sizes.

![Baseline and optimized full-row verification timings](../benchmark/results/phase10/comparison.png)

The larger changed cases contained 516 and 5,155 source-only rows and the same number of target-only rows, respectively. Both versions reported those counts and the same full comparison details. The 50,000-row changed case showed a 3.2% shorter median with overlapping ranges. Treat that result as measured variation on this workstation. The benchmark does not estimate cluster throughput, peak memory, or performance on wider or more skewed data.

## Reproduce

The baseline is the Phase 9 implementation. In this workspace its source snapshot is under `artifacts/phase10-baseline-source`. To recreate it elsewhere, apply the [baseline patch](../benchmark/results/phase10/baseline-source.patch) to a separate copy of the optimized checkout. Run the same harness from the baseline and optimized source with the activated WSL environment. Use a new results directory. Matplotlib from the Phase 8 benchmark requirements is used to render the chart.

```bash
source tools/phase0/activate.sh
export SPARK_LOCAL_IP=127.0.0.1
(cd artifacts/phase10-baseline-source && python -m tools.phase10.measure --out ../../artifacts/phase10-reproduction/before.json)
python -m tools.phase10.measure --out artifacts/phase10-reproduction/after.json
python -m tools.phase10.report artifacts/phase10-reproduction
```

The dataset generator, timing boundaries, and digest check are in [measure.py](../tools/phase10/measure.py) and [report.py](../tools/phase10/report.py). The renderer stops when a comparison report, selected strategy, or environment setting differs.

## Validation

The backend and environment suite passed 154 tests, and Python dependency consistency checks passed. The frontend passed six tests, lint, TypeScript and Vite build, and the formatting check. The regression tests cover cache invalidation, concurrent parsing of one bundle, independent returned IR models, ordered comparison, and bounded mismatch sampling. [Backend test log](../benchmark/results/phase10/backend-tests.txt) · [Frontend test log](../benchmark/results/phase10/frontend-tests.txt)

The generated configuration, scripts, mapping summaries, and traces had matching digests for the clean registered fixture and all seven mutations. The optimized worker matched all ten expected outcomes in the registered fault suite, including the nominal input that masks the missing filter. [Fault suite check](../benchmark/results/phase10/fault-suite-check.json)
