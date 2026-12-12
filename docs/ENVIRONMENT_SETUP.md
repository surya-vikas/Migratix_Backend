# Phase 0 environment

## Machine and toolchain

Inspected on 7 December 2026. The host is Windows 11 Home Single Language x64, version 10.0.26300, on an Intel Core i7-1360P with 16 logical processors and 15.69 GiB of RAM. The C: volume had 697.27 GiB free at inspection. Windows reported 1.65 GiB of free RAM at the first sample. Run Spark and Airflow checks in separate sessions, with only one active check at a time.

| Component | Environment and version |
| --- | --- |
| Windows Python and pip | Python 3.13.15 and pip 26.2.1, existing |
| Git and VS Code | Git 2.55.0.windows.4 and VS Code 1.148.0 x64, existing |
| Node.js and npm | Node.js 24.19.0 LTS and npm 11.17.0, existing |
| Windows Java | Microsoft OpenJDK 17.0.20, existing |
| Linux | WSL 2.7.12.0, Ubuntu 26.04 LTS x86_64, existing |
| Project Python, pip, and virtualenv | Ubuntu Python 3.14.4, pip 26.3, and virtualenv 21.16.0 |
| Linux Java | Eclipse Temurin JRE 17.0.21.1+2, user-local |
| SQLite and AST | SQLite 3.46.1 and Python standard-library `ast` |
| Python packages | Exact direct dependencies in [requirements.txt](../requirements.txt) |
| Frontend packages | Exact direct dependencies in [package.json](../frontend/package.json), resolved dependencies in the npm lockfile |

Docker was unavailable on the inspected path. WSL already provided Ubuntu for local Airflow and Spark. Before setup, Ubuntu had Python and SQLite but lacked `pip`, `ensurepip`, and Java. Airflow and PySpark were absent from the checked Python installations. No existing project virtual environment was found. Java for Linux, the Python virtual environment, and Airflow state live under `~/.local/share/etl-migration`. Git was initialized inside the project because Git originally discovered the repository at the Windows user-profile root.

## Reproduce the installation

From Ubuntu Bash, in the checkout:

```bash
cd '/mnt/c/Users/Admin/Desktop/Major Project'
state="$HOME/.local/share/etl-migration"
mkdir -p "$state/java17"
curl -fsSL https://bootstrap.pypa.io/virtualenv.pyz -o "$state/virtualenv.pyz"
python3 "$state/virtualenv.pyz" --app-data "$state/virtualenv-cache" "$state/.venv"
source tools/phase0/activate.sh
curl -fsSL https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.14.txt \
  -o "$state/airflow-upstream-constraints.txt"
grep -v '^importlib_metadata==' "$state/airflow-upstream-constraints.txt" > "$state/constraints.txt"
printf '%s\n' 'importlib_metadata==8.7.1' >> "$state/constraints.txt"
python -m pip install --constraint "$state/constraints.txt" -r requirements.txt
python -m pip check
```

Airflow's upstream constraint selects `importlib_metadata==8.9.0`. Delta Lake requires 8.7.1 or lower, so this environment uses 8.7.1 for that one dependency. If the 434 MiB PySpark archive is interrupted, resume the download, verify the archive against its published SHA-256, and pass the local archive as an additional argument to the same pip command. [Airflow installation](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html) · [PySpark 4.1.1 release files](https://pypi.org/project/pyspark/4.1.1/#files)

Download the Linux x64 Temurin 17 JRE tarball into `$state`, verify its SHA-256 against the release, and extract it with `tar -xf <archive> -C "$JAVA_HOME" --strip-components=1`. Confirm the runtime with `"$JAVA_HOME/bin/java" -version`. The Python package bundles the Spark distribution. With `--delta`, the Spark fixture resolves compatible Delta jars from Maven Central on its first run. [Temurin release files](https://github.com/adoptium/temurin17-binaries/releases/tag/jdk-17.0.21.1%2B2) · [Delta Lake compatibility](https://docs.delta.io/releases/)

From Windows PowerShell, in the checkout:

```powershell
Set-Location 'C:\Users\Admin\Desktop\Major Project'
npm.cmd --prefix frontend ci
```

## Activate and start

From PowerShell, launch `wsl -d Ubuntu`, then run:

```bash
cd '/mnt/c/Users/Admin/Desktop/Major Project'
source tools/phase0/activate.sh
```

### Airflow

```bash
airflow db migrate
airflow standalone
```

Open [the Airflow UI](http://localhost:8080). Airflow creates local sign-in details in `$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated` on first startup. Read them locally if prompted and keep the generated password file private. Stop the service with Ctrl+C.

### FastAPI

```bash
python -m uvicorn tools.phase0.health_api:app --host 127.0.0.1 --port 8000
```

Check [the health endpoint](http://localhost:8000/health) for `{"status":"ok"}`. Stop the service with Ctrl+C.

### Frontend

In Windows PowerShell at the project root:

```powershell
npm.cmd --prefix frontend run dev -- --host 127.0.0.1 --port 5173 --strictPort
```

Open [the current dashboard](http://localhost:5173). The [project README](../README.md) has the application API startup command. Stop Vite with Ctrl+C.

## Verification commands

### Results on this machine

| Check | Observed result |
| --- | --- |
| Python, AST, Pydantic, pytest, SQLite | The script and pytest both passed. The script parsed a Python expression, validated a typed value, and round-tripped it through an in-memory SQLite table. |
| FastAPI and Uvicorn | `GET /health` returned `{"status":"ok"}`. |
| Airflow standalone | The local API health endpoint reported healthy metadata database, scheduler, triggerer, and DAG processor. |
| Airflow DAG | SQLite schema migration succeeded. Airflow listed `environment_smoke` and ran `check_local_execution` to success. |
| Spark | Spark 4.1.1 launched a local session and executed a Python worker. CSV and Parquet round-trips, JSON input, filtering, casting, joining, aggregation, and comparison passed. |
| Frontend | Vite served the HTML and transformed React entry with HTTP 200. TypeScript, Vite build, ESLint, Prettier, and Vitest passed. The generated CSS contained the Tailwind utility used by the smoke page. |
| Dependency and Git checks | `pip check` reported no broken requirements. npm's lockfile matched the manifest. Git resolved the project root and ignored local secrets and generated dependencies. |

The PySpark download encountered connection resets. A resumed download verified against PyPI's SHA-256 and installed successfully. Airflow emitted a Python 3.14 deprecation warning and reported that optional Graphviz rendering was unavailable. Spark used its built-in Java Hadoop classes for the local file checks. The virtual environment occupied about 788 MiB, Java 136 MiB, and the frontend dependency files 175 MiB. Delta's first run resolved about 85 MiB of jars into the local Ivy cache.

From the activated Ubuntu environment:

```bash
python tools/phase0/check_python.py
python -m pytest -q tools/phase0/check_python.py
airflow db migrate
airflow dags list --local
airflow dags test environment_smoke
python tools/phase0/check_spark.py
python tools/phase0/check_spark.py --delta
```

The Spark fixture uses one local worker and a 512 MiB driver heap. It creates tiny CSV and JSON inputs, casts columns, filters, joins, aggregates, writes CSV and Parquet, and compares both datasets with `exceptAll` in each direction. The `--delta` run also wrote and read a Delta Lake 4.3.0 table successfully.

From Windows PowerShell at the project root:

```powershell
npm.cmd --prefix frontend run lint
npm.cmd --prefix frontend run format:check
npm.cmd --prefix frontend test
npm.cmd --prefix frontend run build
git rev-parse --show-toplevel
```

## Optional Databricks Free Edition

Open the Databricks Free Edition page and choose **Sign up for Free Edition**. Sign in with an email code, Google, or Microsoft, then open the workspace and save its URL for later integration. The Free Edition is serverless and quota-limited. Use an ignored local `.env` or shell environment variables if a later integration needs supported credentials. The sample file contains blank placeholders. [Free Edition signup](https://www.databricks.com/learn/free-edition) · [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
