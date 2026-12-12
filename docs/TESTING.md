# Testing and release validation

With the Ubuntu environment activated, run the backend and real Spark tests from the repository root.

```bash
source tools/phase0/activate.sh
export SPARK_LOCAL_IP=127.0.0.1
python -m pytest -q backend/tests tools/phase0/check_python.py
python -m pip check
```

From PowerShell, run the frontend checks.

```powershell
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend run build
npm.cmd --prefix frontend run format:check
```

The suite checks static parsing and upload safety, dependency validation, IR serialization, generation, artifact structure, comparison rules, retries and approval, and dashboard record binding. The reporting integration test uploads the pinned regional sales source, parses it, retrieves its IR, generates a package, starts a real local Spark worker, and checks the downloaded report against history and the overview.

For release evidence, compare every saved benchmark package with the raw archive hashes, check every ZIP member and generated script, and scan source and results for known credential patterns. Run `python -m tools.phase8.check_release benchmark/results/reference` from the activated Ubuntu environment. Credential pattern coverage is limited by the patterns and file scope. The check reports findings by path and line only.

The [benchmark methodology](../benchmark/README.md) documents how to repeat the research experiments and regenerate the tables and chart.

The Phase 8 reference results identify the source tree that produced them. Security fixes in later phases change those source fingerprints. Generate a new run in a separate output directory before running the current-source release check.
