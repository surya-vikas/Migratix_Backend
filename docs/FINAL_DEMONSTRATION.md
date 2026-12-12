# Reproducible local demonstration

Use Windows for the dashboard and x86-64 Ubuntu on WSL2 for the API and local Spark. The demonstration uses the existing loopback configuration. It generates Jobs API 2.2 artifacts for inspection and executes the registered comparison locally. The source Airflow scheduler, Docker, cloud credentials, and a Databricks workspace are unnecessary for the walkthrough.

## Install in a fresh environment

Use Ubuntu Python 3.14, Bash, curl, tar, Windows Node.js 24 with npm, and Windows Python 3.10 or newer for the demonstration client. The validated environment used Ubuntu Python 3.14.4, Node.js 24.19.0, and npm 11.17.0. Run the commands from the project checkout. Allow disk space for the Python environment, Java, Node dependencies, and package caches. The PySpark source download is approximately 455 MB.

In Ubuntu Bash:

```bash
bash tools/demo/bootstrap.sh "$HOME/.local/share/etl-demo"
```

The installer requires a new runtime directory. It creates a Python virtual environment, uses the pinned direct requirements and recorded dependency constraints, and checks the installed environment with pip. It verifies the pinned pip wheel and Temurin JRE archive. Initial installation uses public package registries. The demo itself uses the bundled fixtures and has no paid runtime dependency. [Python dependency constraints](../benchmark/results/reference/installed-python.txt) · [pip 26.3](https://pypi.org/project/pip/26.3/#files) · [Temurin release](https://github.com/adoptium/temurin17-binaries/releases/tag/jdk-17.0.21.1%2B2) · [PySpark release](https://pypi.org/project/pyspark/4.1.1/#files)

The installer checks its asset cache before downloading. Use `ETL_DEMO_ASSET_CACHE` to point it at an existing trusted download cache. The recognized filenames are `OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz`, `pip-26.3-py3-none-any.whl`, and the optional `pyspark-4.1.1.tar.gz`. Each of these is checked against its recorded SHA-256 before use.

## Start both application components

Leave this command running in an Ubuntu Bash terminal:

```bash
bash tools/demo/start-api.sh "$HOME/.local/share/etl-demo" artifacts/demo-workspace
```

In a separate Windows PowerShell terminal, run the following from the same checkout. The first startup installs from the npm lockfile, builds the production frontend, and starts the preview.

```powershell
.\tools\demo\start-ui.ps1 -Install
```

On later launches, omit `-Install` to reuse the installed frontend dependencies. Use the [dashboard](http://127.0.0.1:5173/), [API health](http://127.0.0.1:8000/health), and [API documentation](http://127.0.0.1:8000/docs). Stop each service with Ctrl+C. The API data directory retains the dashboard's job history, reports, and artifacts.

## Run the complete demo

From a third terminal in Windows PowerShell, run the standard-library demo client:

```powershell
python .\tools\demo\run.py --out artifacts/demo-evidence
```

Use a fresh API data directory and a fresh output directory for each automated demo. The client checks the production dashboard and its JavaScript asset through the Vite preview, verifies API health, then carries out these steps against the running API:

1. Upload the regional sales DAG and its sidecar, parse the task graph, and obtain its normalized IR. Generate and download the target ZIP. Run the source and target on the checked-in NOAA precipitation observations. Require equivalent output schemas and full rows.
2. Start the registered changed-aggregation rehearsal with a retry limit of zero. Download the real faulty ZIP and check that it preserves the task graph while using max in place of sum. Require a semantic mismatch with matching row counts and schemas. The generated package and its rejected comparison remain available for inspection.
3. Download both verification reports and both consolidated migration reports. Check that Migration history exposes the same verdicts. The run prints dashboard links and saves them in `summary.json`.

The script stops on an unexpected outcome and preserves any evidence it has already downloaded. Spark starts separately for each verification. Allow a few minutes on a cold machine.

## Presenter walkthrough

| Show | Describe |
| --- | --- |
| **Pipeline migration** or the captured source analysis and IR | Regional sales is a registered Airflow example with task groups and a SparkSubmit sidecar. Point out how the source graph becomes task dependencies in the Jobs JSON. |
| **Migration history** and the successful report | The real Spark comparison used public NOAA observations and returned equivalent for the tested input. Expand the output schema and row counts. The legacy output column `total_sales` represents station precipitation totals in this walkthrough. |
| **Automation** and the faulty package | The rehearsal produced a complete package using max in place of sum. Compare the aggregation lines in the two ZIPs. The task graph is unchanged between the packages. |
| The faulty report's mismatch samples | Show the equal row counts, the row-value mismatch, and the observed source and target amounts. The data-producing Spark tasks executed successfully and the semantic check rejected their outputs. |
| **Reports** and the downloaded JSON | Show evidence the evaluator can take away, including the dataset fingerprints, operation traces, mismatch samples, and review suggestions. |

Browse the [Airflow examples](../examples/source_pipelines) and the [NOAA input provenance and files](../demo/datasets/noaa/README.md). When manually repeating the walkthrough, select **NOAA precipitation** in both Verification and Automation. The [sample evidence index](../demo/README.md) links to captured reports from the clean validation run.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Installer says the runtime directory exists | Reuse the runtime after a successful install. For an interrupted install, choose a separate empty destination and pass that path to the startup command. |
| Download, dependency resolution, or digest check fails | Confirm GitHub and PyPI connectivity in WSL. An existing archive cache is useful for PySpark or Java. Use the exact filenames above. For a digest error, use a fresh cache and download the asset again through the installer. |
| The proxy health request fails | First check the direct API health on port 8000 and read the Ubuntu console. If only the Windows connection fails, check localhost forwarding in WSL and confirm both scripts are using 127.0.0.1. |
| A port is already in use | Stop the earlier project service from its terminal if appropriate. The guide and script use fixed local ports so they cannot quietly use a different deployment. |
| Frontend scripts or assets are missing | Start from the same checkout and run the Windows script with `-Install`. Confirm Node 24 and that npm completed the production build. |
| The demo says the workspace or evidence directory already exists | Restart the API with a different empty data directory and choose a new `--out` path. This preserves past results. |
| Worker reports an execution failure or inconclusive result | Check the API log, the runtime's `java17/bin/java -version`, and Python dependency consistency with `venv/bin/python -m pip check`. Use the bundled DAG and sidecar. Edited uploads remain available for static analysis. |
| The faulty comparison shows equal row counts | Open record differences. The mutation changes some aggregate values while preserving the count and schema. |
