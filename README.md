# Migratex Backend

FastAPI backend for analyzing Airflow DAGs and PySpark scripts, generating Databricks Jobs packages, and comparing outputs with controlled local Spark inputs.

## Requirements

- Python 3.10 or newer
- Java 17 for local PySpark verification
- WSL2 Ubuntu or another POSIX environment for local Spark verification

## Run locally

Create and activate a virtual environment, install the dependencies, then start the API from this repository root:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

The API defaults to local storage under `data/`. Optional backend settings are documented in `.env.example`. Do not commit actual credentials.

Open `http://127.0.0.1:8000/docs` for the API interface. Local verification requires Java 17 and a POSIX runtime. The packaged Databricks job still needs workspace review and deployment.
