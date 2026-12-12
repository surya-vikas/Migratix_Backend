# Performance measurements

Timing columns show median [minimum, maximum]. Negative change indicates a shorter median.

| Local operation | Baseline (ms) | Optimized (ms) | Median change |
| --- | ---: | ---: | ---: |
| Upload and parse a distinct source bundle | 4.963 [4.461, 6.644] | 3.148 [2.882, 3.559] | -36.6% |
| Request IR for the same parsed source | 0.822 [0.778, 1.087] | 0.436 [0.400, 0.540] | -47.0% |
| Generate a new package for the same source | 5.003 [4.825, 5.553] | 4.417 [4.094, 4.647] | -11.7% |
| Start a fresh worker, execute, compare, and save report | 19260.961 [17644.817, 20877.105] | 15434.933 [14680.929, 16188.936] | -19.9% |

| Rows per side | Candidate | Strategy | Source Parquet bytes | Candidate Parquet bytes | Baseline (s) | Optimized (s) | Median change |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 500 | equal | exact | 8,479 | 8,479 | 0.875 [0.647, 1.181] | 0.613 [0.558, 0.665] | -30.0% |
| 500 | changed | exact | 8,479 | 8,536 | 0.621 [0.550, 0.704] | 0.412 [0.354, 0.480] | -33.7% |
| 50,000 | equal | partitioned | 261,512 | 261,512 | 0.860 [0.813, 1.043] | 0.763 [0.720, 0.877] | -11.3% |
| 50,000 | changed | partitioned | 261,512 | 258,534 | 0.849 [0.803, 0.983] | 0.821 [0.640, 0.892] | -3.2% |
| 500,000 | equal | partitioned | 2,466,920 | 2,466,920 | 1.137 [1.131, 1.185] | 0.954 [0.811, 0.972] | -16.1% |
| 500,000 | changed | partitioned | 2,466,920 | 2,550,083 | 1.345 [1.210, 1.420] | 0.834 [0.816, 1.142] | -38.0% |

Every before/after pair has the same strategy and complete comparison-report SHA-256.
