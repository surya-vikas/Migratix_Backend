# Environment setup

## Requirements

| Component | Environment and version |
| --- | --- |
| Component | Requirement |
| --- | --- |
| Python | 3.10 or newer; the project pins its direct dependencies in [requirements.txt](../requirements.txt) |
| Java | Java 17 for local PySpark verification |
| Local Spark environment | Ubuntu or another POSIX environment; WSL2 Ubuntu is supported |
| Dashboard | Node.js 24 and npm; dependencies are pinned by the frontend lockfile |
| Databricks | A workspace and credentials are needed only when deploying generated jobs |

Docker and an Airflow scheduler are not required for the local demonstration. The parser reads DAG source statically. Local verification runs PySpark; Databricks runtime behavior still needs validation in a Databricks workspace.

## Reproduce the installation

From Ubuntu Bash, in the checkout:

```bash
cd /path/to/Migratix_Backend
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
Set-Location 'C:\path\to\Migratix_Frontend'
npm.cmd ci
```

## Activate and start

From PowerShell, launch `wsl -d Ubuntu`, then run:

```bash
cd /path/to/Migratix_Backend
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
