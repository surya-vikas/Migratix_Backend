#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
    printf 'Usage: bash tools/demo/start-api.sh RUNTIME_DIRECTORY DATA_DIRECTORY\n' >&2
    exit 2
fi

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
runtime="$(realpath -- "$1")"
export ETL_DATA_DIR="$(realpath -m -- "$2")"
export JAVA_HOME="$runtime/java17"
export SPARK_LOCAL_IP=127.0.0.1
unset PYTHONPATH PYTHONHOME ETL_EXAMPLES_DIR ETL_CORS_ORIGINS

if [[ ! -x "$runtime/venv/bin/python" || ! -x "$JAVA_HOME/bin/java" ]]; then
    printf 'Install the local demo runtime with tools/demo/bootstrap.sh first.\n' >&2
    exit 2
fi

printf 'API workspace data: %s\n' "$ETL_DATA_DIR"
cd -- "$project_dir"
exec "$runtime/venv/bin/python" -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000 \
    --workers 1 --no-proxy-headers --limit-concurrency 32 --no-access-log
