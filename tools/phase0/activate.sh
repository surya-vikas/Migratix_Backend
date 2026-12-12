# Source from Bash in Ubuntu WSL2.
if [[ ! -r "$HOME/.local/share/etl-migration/.venv/bin/activate" ]]; then
    printf 'Create the Phase 0 virtual environment using docs/ENVIRONMENT_SETUP.md.\n' >&2
    return 1
fi

source "$HOME/.local/share/etl-migration/.venv/bin/activate"
export JAVA_HOME="$HOME/.local/share/etl-migration/java17"
export PATH="$JAVA_HOME/bin:$PATH"
export AIRFLOW_HOME="$HOME/.local/share/etl-migration/airflow"
export AIRFLOW__CORE__DAGS_FOLDER
AIRFLOW__CORE__DAGS_FOLDER="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/dags" && pwd)"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
export AIRFLOW__API__HOST=127.0.0.1
