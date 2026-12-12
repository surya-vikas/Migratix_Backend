# Migratex Backend

Migratex analyzes Apache Airflow DAGs and PySpark transformation scripts, converts the workflow into an intermediate representation, and generates a Databricks Workflows package. It can also compare source and generated outputs on controlled local Spark inputs.

## Run the API

Requirements: Python 3.10 or newer. Java 17 and a POSIX environment such as Ubuntu on WSL2 are needed for local PySpark verification.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

The API defaults to local storage under `data/`. Optional settings are listed in `.env.example`; keep real credentials in an ignored `.env` file or environment variables. Open `http://127.0.0.1:8000/docs` for the API and `http://127.0.0.1:8000/health` for its health check.

## Run the dashboard and demonstration

The dashboard is maintained in the [Migratex Frontend repository](https://github.com/surya-vikas/Migratix_Frontend). Clone it beside this repository, then follow [the final demonstration guide](docs/FINAL_DEMONSTRATION.md). The guide covers setup, a successful comparison, a deliberately faulty migration, and the saved evidence.

## Documentation

- [User guide](docs/USER_GUIDE.md)
- [Environment setup](docs/ENVIRONMENT_SETUP.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Databricks migration](docs/DATABRICKS_MIGRATION.md)
- [Semantic verification](docs/SEMANTIC_VERIFICATION.md)
- [API reference](docs/API_REFERENCE.md)
- [Security audit](docs/SECURITY_AUDIT.md)
- [Research evaluation and reproducible benchmark](docs/RESEARCH_EVALUATION.md) · [benchmark instructions](benchmark/README.md)

Generated Databricks packages require review and deployment in the target workspace. Local PySpark results do not replace validation on the Databricks runtime.
