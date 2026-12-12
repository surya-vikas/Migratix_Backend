# Benchmark tables

Timing cells show median [min, max] in seconds and the sample count.

| Metric | Direct | IR + verification |
| --- | ---: | ---: |
| Package generation success | 10/16 (62.5%) | 14/16 (87.5%) |
| Source operations carried into emitted tasks | 50/100 (50.0%) | 92/100 (92.0%) |
| Materialized primary cases executed over all planned cases | 10/16 (62.5%) | 10/16 (62.5%) |
| Clean executed cases equivalent by offline oracle | 10/10 (100.0%) | 10/10 (100.0%) |
| Paired clean cases equivalent by offline oracle | 8/8 (100.0%) | 8/8 (100.0%) |
| Migration time, same executable pipelines | 0.0861 [0.0587, 0.1205], n=8 | 0.0905 [0.0739, 0.1092], n=8 |
| Target run time, same executable pipelines | 0.3432 [0.2540, 0.6540], n=8 | 0.3482 [0.2203, 0.5585], n=8 |
| Verification time, clean primary cases | N/A | 0.4574 [0.3086, 0.7677], n=10 |

| Pipeline | Direct | IR + verification |
| --- | --- | --- |
| original_daily_orders | Blocked · 0/6 operations | Generated, no materialized contract · 6/6 operations |
| original_customer_snapshot | Blocked · 0/6 operations | Generated, no materialized contract · 6/6 operations |
| regional_sales | Blocked · 0/13 operations | Generated, executed · 13/13 operations |
| daily_orders_parquet | Generated, executed · 8/8 operations | Generated, executed · 8/8 operations |
| customer_snapshot_parquet | Generated, executed · 6/6 operations | Generated, executed · 6/6 operations |
| spark_public_people | Generated, executed · 4/4 operations | Generated, executed · 4/4 operations |
| spark_public_age_increment | Generated, executed · 3/3 operations | Generated, executed · 3/3 operations |
| unsupported_deduplicate | Generated, executed · 4/4 operations | Blocked · 0/4 operations |

| Detection denominator | TP | FP | TN | FN | Precision | Recall | FPR | FNR |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Injected mutation | 14 | 0 | 4 | 2 | 100.0% | 87.5% | 0.0% | 12.5% |
| Observable output mismatch | 14 | 0 | 6 | 0 | 100.0% | 100.0% | 0.0% | 0.0% |
