# Demonstration inputs and captured evidence

[Run the clean setup and demonstration](../docs/FINAL_DEMONSTRATION.md).

The [NOAA dataset](datasets/noaa/README.md) contains 30 published daily precipitation measurements from three stations. The files adapt those observations to the registered pipeline's input schema. The demonstration checks their SHA-256 values against the fingerprints reported by the running Spark worker. Both output datasets and all mismatch details come from executed PySpark tasks.

## Captured clean-run evidence

- [Run summary and input fingerprints](evidence/summary.json)
- [Successful migration report](evidence/successful-migration-report.json) and [target package](evidence/successful-package.zip)
- [Faulty migration report](evidence/faulty-migration-report.json), [target package](evidence/faulty-package.zip), and [orchestration report](evidence/fault-orchestration.json)
- [Source analysis](evidence/source-analysis.json) and [workflow IR](evidence/workflow-ir.json)
- [Successful comparison](evidence/successful-verification.json) and [mismatch comparison](evidence/faulty-verification.json)

The dashboard URLs in the summary refer to the live workspace that generated the evidence. Launch a new demo run to get links for a new workspace. Each saved JSON report can be read directly.
